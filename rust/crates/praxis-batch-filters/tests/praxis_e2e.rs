//! End-to-end tests of the filters inside a praxis-ai server binary linking
//! this crate, over a disposable Postgres container and a filesystem byte
//! store, including the metric families the filters record into the praxis
//! recorder, read from the praxis admin `/metrics`. `tests/praxis-ai.sh test`
//! builds the binary and runs them with `PRAXIS_AI_BIN` set.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test helpers outside #[test] functions fail loudly"
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};

use batch_gateway_core::{
    api::owner::Tenancy,
    files::{
        contracts::FilePurpose,
        service::{
            FileService as _, NewFileContent,
            default::{DefaultFileService, FileServiceConfig},
        },
        store::{FileStore as _, object_store_adapter::ObjectStoreFileStore},
    },
    ids::{OpensslRandom, random_token},
    owner::StateOwner,
    secret::Secret,
};
use batch_gateway_postgres::{
    batches::schema::{DEFAULT_BATCHES_TABLE, batches_table},
    files::{PostgresFileCatalog, schema::files_table},
    migrations::{self, SchemaTables},
    pool::{PostgresSettings, SslMode},
};
use bytes::Bytes;
use reqwest::{Client, Method, Response, StatusCode, multipart};
use serde_json::{Value, json};
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt as _,
    core::{IntoContainerPort as _, WaitFor},
    runners::AsyncRunner as _,
};
use tokio::process::{Child, Command};

const TENANT_HEADER: &str = "x-tenant";
const PROXY_TOKEN: &str = "e2e-proxy-token";
const MAX_JSON_BODY_BYTES: usize = 4096;
const FILES_TABLE: &str = "e2e_files";
const DEFAULT_TENANT: &str = "anonymous";

struct Postgres {
    _container: Option<ContainerAsync<GenericImage>>,
    url: String,
}

impl Postgres {
    /// A container with the filters' tables migrated.
    async fn start() -> Self {
        let postgres = Self::unmigrated().await;
        postgres.migrate().await;
        postgres
    }

    /// A container with no tables.
    async fn unmigrated() -> Self {
        if let Ok(port) = std::env::var("BATCH_GATEWAY_TEST_POSTGRES_PORT") {
            let port: u16 = port.parse().unwrap();
            let root = format!("postgres://postgres:postgres@127.0.0.1:{port}");
            let admin = sqlx::PgPool::connect(&format!("{root}/postgres"))
                .await
                .unwrap();
            let name = format!("test_{}", random_token(&OpensslRandom).unwrap());
            sqlx::raw_sql(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
                .execute(&admin)
                .await
                .unwrap();
            admin.close().await;
            return Self {
                _container: None,
                url: format!("{root}/{name}"),
            };
        }
        let container = GenericImage::new("postgres", "17-alpine")
            .with_exposed_port(5432.tcp())
            .with_wait_for(WaitFor::message_on_stderr(
                "database system is ready to accept connections",
            ))
            .with_env_var("POSTGRES_PASSWORD", "postgres")
            .start()
            .await
            .unwrap();
        let host = container.get_host().await.unwrap();
        let port = container.get_host_port_ipv4(5432).await.unwrap();
        let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
        for _ in 0..60 {
            if sqlx::PgPool::connect(&url).await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        Self {
            _container: Some(container),
            url,
        }
    }

    /// Migrate the tables the filters are configured with, as
    /// `batch-gateway migrate` does.
    async fn migrate(&self) {
        let db = PostgresSettings {
            ssl_mode: SslMode::Disable,
            ..PostgresSettings::new(Secret::new(self.url.clone()))
        }
        .connect()
        .await
        .unwrap();
        let tables = SchemaTables {
            files: files_table(FILES_TABLE).unwrap(),
            batches: batches_table(DEFAULT_BATCHES_TABLE).unwrap(),
        };
        migrations::apply(&db, &tables).await.unwrap();
        db.close().await;
    }
}

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "praxis-batch-filters-e2e-{}",
            random_token(&OpensslRandom).unwrap()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn praxis_ai_bin() -> PathBuf {
    match std::env::var_os("PRAXIS_AI_BIN") {
        Some(path) => PathBuf::from(path),
        None => panic!(
            "PRAXIS_AI_BIN must name a praxis-ai binary built with this crate; run tests/praxis-ai.sh test"
        ),
    }
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn filter_entry(
    filter: &str,
    prefix: &str,
    default_tenant: Option<&str>,
    postgres_url: &str,
    root: &Path,
) -> String {
    let default_tenant = default_tenant
        .map(|tenant| format!("\n          default_tenant: {tenant}"))
        .unwrap_or_default();
    format!(
        r#"      - filter: {filter}
        conditions:
          - when:
              path_prefix: "{prefix}"
        api:
          max_json_body_bytes: {MAX_JSON_BODY_BYTES}
        tenancy:
          header: {TENANT_HEADER}{default_tenant}
        postgres:
          url: "{postgres_url}"
          ssl_mode: disable
          acquire_timeout: 2
        store:
          filesystem:
            root: "{root}"
        files:
          table: {FILES_TABLE}
          max_file_bytes: 1048576
          default_expires_after: 86400
        sealing:
          enabled: false
"#,
        root = root.display(),
    )
}

fn praxis_config(port: u16, admin_port: u16, postgres_url: &str, root: &Path) -> String {
    format!(
        r#"admin:
  metrics_address: "127.0.0.1:{admin_port}"
body_limits:
  max_request_bytes: 2097152
  max_response_bytes: 10485760
listeners:
  - name: api
    address: "127.0.0.1:{port}"
    filter_chains:
      - main
filter_chains:
  - name: main
    filters:
      - filter: request_id
      - filter: trace_context
{files}{batches}      - filter: static_response
        status: 404
        headers:
          - name: Content-Type
            value: application/json
        body: '{{"error": "not found"}}'
"#,
        files = filter_entry("batch_gateway_files", "/v1/files", None, postgres_url, root),
        batches = filter_entry(
            "batch_gateway_batches",
            "/v1/batches",
            Some(DEFAULT_TENANT),
            postgres_url,
            root
        ),
    )
}

struct Praxis {
    _child: Child,
    base: String,
    admin: String,
    log: PathBuf,
    client: Client,
}

impl Praxis {
    async fn start(dir: &Path, postgres_url: &str) -> Self {
        Self::start_with(dir, |port, admin_port, root| {
            praxis_config(port, admin_port, postgres_url, root)
        })
        .await
    }

    async fn start_with(dir: &Path, configure: impl FnOnce(u16, u16, &Path) -> String) -> Self {
        let port = free_port();
        let admin_port = free_port();
        let root = dir.join("store");
        let config = dir.join("praxis.yaml");
        std::fs::write(&config, configure(port, admin_port, &root)).unwrap();
        let log = dir.join("praxis.log");
        let output = std::fs::File::create(&log).unwrap();
        let child = Command::new(praxis_ai_bin())
            .arg("-c")
            .arg(&config)
            .env("BATCH_GATEWAY_PROXY_TOKEN", PROXY_TOKEN)
            .stdout(Stdio::from(output.try_clone().unwrap()))
            .stderr(Stdio::from(output))
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let praxis = Self {
            _child: child,
            base: format!("http://127.0.0.1:{port}"),
            admin: format!("http://127.0.0.1:{admin_port}"),
            log,
            client: Client::new(),
        };
        for _ in 0..120 {
            if praxis
                .client
                .get(format!("{}/ready-probe", praxis.base))
                .send()
                .await
                .is_ok()
            {
                return praxis;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        panic!("praxis-ai did not start:\n{}", praxis.log_text());
    }

    fn log_text(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    async fn scrape(&self) -> Exposition {
        let response = self
            .client
            .get(format!("{}/metrics", self.admin))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        Exposition::parse(&response.text().await.unwrap())
    }

    /// The exposition once no request of the filters is in flight.
    async fn settled_scrape(&self) -> Exposition {
        for _ in 0..40 {
            let exposition = self.scrape().await;
            if exposition
                .series("http_requests_in_flight")
                .values()
                .all(|value| *value == 0.0)
            {
                return exposition;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        panic!("requests stayed in flight:\n{:?}", self.scrape().await);
    }

    fn request(&self, method: Method, path: &str, tenant: Option<&str>) -> reqwest::RequestBuilder {
        let builder = self
            .client
            .request(method, format!("{}{path}", self.base))
            .header("x-gateway-token", PROXY_TOKEN);
        match tenant {
            Some(tenant) => builder.header(TENANT_HEADER, tenant),
            None => builder,
        }
    }
}

type Labels = BTreeMap<String, String>;

/// A Prometheus text exposition: family types and sample values.
#[derive(Debug)]
struct Exposition {
    types: BTreeMap<String, String>,
    samples: Vec<(String, Labels, f64)>,
}

impl Exposition {
    fn parse(text: &str) -> Self {
        let mut types = BTreeMap::new();
        let mut samples = Vec::new();
        for line in text.lines().map(str::trim).filter(|line| !line.is_empty()) {
            if let Some(declaration) = line.strip_prefix("# TYPE ") {
                let (name, kind) = declaration.split_once(' ').unwrap();
                types.insert(name.to_owned(), kind.to_owned());
                continue;
            }
            if line.starts_with('#') {
                continue;
            }
            let (series, value) = line.rsplit_once(' ').unwrap();
            let value: f64 = value.parse().unwrap();
            let (name, labels) = match series.split_once('{') {
                Some((name, rest)) => (name, parse_labels(rest.strip_suffix('}').unwrap())),
                None => (series, Labels::new()),
            };
            samples.push((name.to_owned(), labels, value));
        }
        Self { types, samples }
    }

    fn kind(&self, family: &str) -> Option<&str> {
        self.types.get(family).map(String::as_str)
    }

    fn series(&self, name: &str) -> BTreeMap<Labels, f64> {
        self.samples
            .iter()
            .filter(|(sample, _labels, _value)| sample == name)
            .map(|(_name, labels, value)| (labels.clone(), *value))
            .collect()
    }

    fn names(&self) -> BTreeSet<&str> {
        self.samples
            .iter()
            .map(|(name, _labels, _value)| name.as_str())
            .collect()
    }
}

fn parse_labels(text: &str) -> Labels {
    let mut labels = Labels::new();
    let mut rest = text;
    while !rest.is_empty() {
        let (name, after) = rest.split_once("=\"").unwrap();
        let mut value = String::new();
        let mut chars = after.char_indices();
        let end = loop {
            match chars.next().unwrap() {
                (_, '\\') => value.push(chars.next().unwrap().1),
                (index, '"') => break index,
                (_, other) => value.push(other),
            }
        };
        labels.insert(name.to_owned(), value);
        rest = after
            .get(end + 1..)
            .unwrap()
            .strip_prefix(',')
            .unwrap_or_default();
    }
    labels
}

fn labels(pairs: &[(&str, &str)]) -> Labels {
    pairs
        .iter()
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect()
}

fn request_series(requests: &[(&str, &str, &str, f64)]) -> BTreeMap<Labels, f64> {
    requests
        .iter()
        .map(|(method, path, status, count)| {
            (
                labels(&[("method", method), ("path", path), ("status", status)]),
                *count,
            )
        })
        .collect()
}

/// The HTTP families hold exactly `requests`, as `(method, path, status,
/// count)`, with every request finished. The duration is a summary: the
/// praxis recorder configures no buckets for it.
fn assert_requests(exposition: &Exposition, requests: &[(&str, &str, &str, f64)]) {
    let expected = request_series(requests);
    assert_eq!(exposition.kind("http_requests_total"), Some("counter"));
    assert_eq!(exposition.series("http_requests_total"), expected);
    assert_eq!(
        exposition.kind("http_request_duration_seconds"),
        Some("summary")
    );
    assert_eq!(
        exposition.series("http_request_duration_seconds_count"),
        expected
    );
    assert_eq!(
        exposition
            .series("http_request_duration_seconds_sum")
            .keys()
            .collect::<Vec<_>>(),
        expected.keys().collect::<Vec<_>>()
    );
    assert!(
        !exposition
            .names()
            .contains("http_request_duration_seconds_bucket")
    );
    assert_eq!(exposition.kind("http_requests_in_flight"), Some("gauge"));
    let in_flight: BTreeMap<Labels, f64> = requests
        .iter()
        .map(|(method, path, _status, _count)| (labels(&[("method", method), ("path", path)]), 0.0))
        .collect();
    assert_eq!(exposition.series("http_requests_in_flight"), in_flight);
}

async fn json_of(response: Response) -> (StatusCode, reqwest::header::HeaderMap, Value) {
    let status = response.status();
    let headers = response.headers().clone();
    let body = response.bytes().await.unwrap();
    let value = serde_json::from_slice(&body).unwrap_or_else(|error| {
        panic!(
            "{status}: not JSON ({error}): {}",
            String::from_utf8_lossy(&body)
        )
    });
    (status, headers, value)
}

fn owner(tenant: &str) -> StateOwner {
    Tenancy::new(TENANT_HEADER, Some(tenant), None)
        .unwrap()
        .resolve(&[(TENANT_HEADER, tenant.as_bytes())])
        .unwrap()
}

async fn seed_batch_input(
    postgres_url: &str,
    root: &Path,
    tenant: &str,
    content: &'static [u8],
) -> String {
    let settings = PostgresSettings {
        ssl_mode: SslMode::Disable,
        ..PostgresSettings::new(Secret::new(postgres_url))
    };
    let db = settings.connect().await.unwrap();
    let config = FileServiceConfig::default();
    let store = ObjectStoreFileStore::local(root, config.stale_write_after().unwrap()).unwrap();
    let catalog = PostgresFileCatalog::new(
        db,
        files_table(FILES_TABLE).unwrap(),
        10 * 1024 * 1024 * 1024,
        store.identity(),
    )
    .await
    .unwrap();
    let files = DefaultFileService::new(catalog, store, OpensslRandom, config).unwrap();
    let info = files
        .create_file(
            &owner(tenant),
            NewFileContent {
                filename: "input.jsonl".to_owned(),
                purpose: FilePurpose::Batch,
                expires_after: None,
                size: Some(u64::try_from(content.len()).unwrap()),
            },
            Box::pin(futures::stream::iter([Ok::<_, std::io::Error>(
                Bytes::from_static(content),
            )])),
        )
        .await
        .unwrap();
    info.id.to_string()
}

const INPUT: &[u8] = b"{\"custom_id\":\"r1\",\"method\":\"POST\",\"url\":\"/v1/chat/completions\",\"body\":{\"model\":\"m\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}}\n";

const CLIENT_TRACEPARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

/// The stored `(traceparent, tracestate)` of batch `id`.
async fn stored_trace(postgres: &Postgres, id: &str) -> (Option<String>, Option<String>) {
    let pool = sqlx::PgPool::connect(&postgres.url).await.unwrap();
    let stored =
        sqlx::query_as("SELECT traceparent, tracestate FROM batch_gateway_batches WHERE id = $1")
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap();
    pool.close().await;
    stored
}

#[tokio::test]
async fn files_and_batches_are_served_inside_praxis() {
    let postgres = Postgres::start().await;
    let dir = TempDir::new();
    let praxis = Praxis::start(dir.path(), &postgres.url).await;

    let (status, _headers, body) = json_of(
        praxis
            .request(Method::GET, "/v1/models", Some("acme"))
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(
        body,
        json!({"error": "not found"}),
        "unknown routes continue down the chain"
    );

    let (status, headers, body) = json_of(
        praxis
            .request(Method::PUT, "/v1/files", Some("acme"))
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(headers["allow"], "GET, POST");
    assert_eq!(body["error"]["type"], "invalid_request_error");

    let (status, headers, _body) = json_of(
        praxis
            .request(Method::PATCH, "/v1/batches/batch_x", Some("acme"))
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(headers["allow"], "GET");

    let (status, _headers, body) = json_of(
        praxis
            .request(Method::GET, "/v1/files", None)
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(
        body["error"]["message"],
        "Missing tenant header 'x-tenant'."
    );

    for token in [None, Some("wrong"), Some("")] {
        let url = format!("{}/v1/files", praxis.base);
        let mut request = praxis.client.get(url).header(TENANT_HEADER, "acme");
        if let Some(token) = token {
            request = request.header("x-gateway-token", token);
        }
        let (status, headers, body) = json_of(request.send().await.unwrap()).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{token:?}");
        assert_eq!(
            body["error"],
            json!({
                "message": "Missing or mismatched proxy token",
                "type": "authentication_error",
                "param": null,
                "code": null,
            }),
            "{token:?}"
        );
        assert_eq!(headers["x-content-type-options"], "nosniff");
    }

    let (status, headers, body) = json_of(
        praxis
            .request(Method::GET, "/v1/files", Some("acme"))
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}\n{}", praxis.log_text());
    assert_eq!(body["object"], "list");
    assert_eq!(body["data"], json!([]));
    assert_eq!(headers["content-type"], "application/json");
    assert!(headers.contains_key("x-request-id"), "{headers:?}");
    assert_eq!(headers["x-content-type-options"], "nosniff");
    assert_eq!(headers["x-frame-options"], "DENY");
    assert_eq!(headers["x-xss-protection"], "1; mode=block");

    let response = praxis
        .request(Method::GET, "/v1/batches", Some("acme"))
        .header("x-request-id", "client-chosen-1")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["x-request-id"], "client-chosen-1");

    let (status, _headers, body) = json_of(
        praxis
            .request(Method::GET, "/v1/files?limit=abc", Some("acme"))
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"]["type"], "invalid_request_error");

    let file_id = seed_batch_input(&postgres.url, &dir.path().join("store"), "acme", INPUT).await;

    let (status, _headers, body) = json_of(
        praxis
            .request(Method::GET, "/v1/files", Some("acme"))
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"][0]["id"], file_id.as_str());

    let (status, _headers, body) = json_of(
        praxis
            .request(Method::GET, &format!("/v1/files/{file_id}"), Some("acme"))
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["id"], file_id.as_str());
    assert_eq!(body["bytes"], INPUT.len());
    assert_eq!(body["purpose"], "batch");

    let (status, _headers, body) = json_of(
        praxis
            .request(Method::GET, &format!("/v1/files/{file_id}"), Some("other"))
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "tenants are isolated: {body}"
    );

    let download = praxis
        .request(
            Method::GET,
            &format!("/v1/files/{file_id}/content"),
            Some("acme"),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(download.status(), StatusCode::OK);
    assert_eq!(
        download.headers()["content-type"],
        "application/octet-stream"
    );
    assert!(
        download.headers().get("content-length").is_none(),
        "praxis streams terminal responses chunked: {:?}",
        download.headers()
    );
    assert_eq!(download.headers()["transfer-encoding"], "chunked");
    assert_eq!(
        download.headers()["content-disposition"],
        "attachment; filename=\"input.jsonl\"; filename*=UTF-8''input.jsonl"
    );
    assert_eq!(download.bytes().await.unwrap().as_ref(), INPUT);

    let form = multipart::Form::new().text("purpose", "batch").part(
        "file",
        multipart::Part::bytes(INPUT.to_vec()).file_name("x.jsonl"),
    );
    let (status, _headers, body) = json_of(
        praxis
            .request(Method::POST, "/v1/files", Some("acme"))
            .multipart(form)
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}\n{}", praxis.log_text());
    let uploaded_id = body["id"].as_str().unwrap().to_owned();
    assert!(uploaded_id.starts_with("file-"), "{body}");
    assert_eq!(body["object"], "file");
    assert_eq!(body["filename"], "x.jsonl");
    assert_eq!(body["bytes"], INPUT.len());
    assert_eq!(body["purpose"], "batch");
    assert_eq!(
        body["expires_at"].as_i64().unwrap() - body["created_at"].as_i64().unwrap(),
        86_400,
        "files.default_expires_after applies: {body}"
    );

    let download = praxis
        .request(
            Method::GET,
            &format!("/v1/files/{uploaded_id}/content"),
            Some("acme"),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(download.status(), StatusCode::OK);
    assert_eq!(download.bytes().await.unwrap().as_ref(), INPUT);

    let form = multipart::Form::new()
        .part(
            "file",
            multipart::Part::bytes(INPUT.to_vec()).file_name("late.jsonl"),
        )
        .text("purpose", "batch");
    let (status, _headers, body) = json_of(
        praxis
            .request(Method::POST, "/v1/files", Some("acme"))
            .multipart(form)
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "purpose may follow the file: {body}"
    );

    let form = multipart::Form::new().text("purpose", "nonsense").part(
        "file",
        multipart::Part::bytes(INPUT.to_vec()).file_name("x.jsonl"),
    );
    let (status, _headers, body) = json_of(
        praxis
            .request(Method::POST, "/v1/files", Some("acme"))
            .multipart(form)
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"]["param"], "purpose");

    let (status, _headers, body) = json_of(
        praxis
            .request(Method::POST, "/v1/files", Some("acme"))
            .header("content-type", "application/json")
            .body("{}")
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(
        body["error"]["message"],
        "The multipart form is malformed: Invalid `boundary` for `multipart/form-data` request"
    );

    let (status, _headers, body) = json_of(
        praxis
            .request(Method::POST, "/v1/files", Some("acme"))
            .header("content-type", "multipart/form-data; boundary=XyZ")
            .body(
                "--XyZ\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a\"\r\n\r\nabc",
            )
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "truncated form: {body}");
    assert_eq!(body["error"]["type"], "invalid_request_error");

    let (status, _headers, body) = json_of(
        praxis
            .request(Method::POST, "/v1/files", Some("acme"))
            .header("content-type", "multipart/form-data; boundary=XyZ")
            .body(vec![b'x'; 1_048_576 + 65_536 + 1])
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(body, json!({"error": "request body too large"}));

    let (status, _headers, body) = json_of(
        praxis
            .request(Method::GET, "/v1/files?purpose=batch", Some("acme"))
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"].as_array().unwrap().len(), 3, "{body}");

    let (status, _headers, body) = json_of(
        praxis
            .request(Method::POST, "/v1/batches", Some("acme"))
            .header("content-type", "application/json")
            .body("{")
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"]["type"], "invalid_request_error");

    let (status, _headers, body) = json_of(
        praxis
            .request(Method::POST, "/v1/batches", Some("acme"))
            .header("content-type", "application/json")
            .body(vec![b' '; MAX_JSON_BODY_BYTES + 1])
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        body,
        json!({"error": "request body too large"}),
        "praxis rejects past the declared StreamBuffer limit"
    );

    let create = json!({
        "input_file_id": file_id,
        "endpoint": "/v1/chat/completions",
        "completion_window": "24h",
    });
    let (status, _headers, batch) = json_of(
        praxis
            .request(Method::POST, "/v1/batches", Some("acme"))
            .json(&create)
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{batch}");
    let batch_id = batch["id"].as_str().unwrap().to_owned();
    assert_eq!(batch["input_file_id"], file_id.as_str());
    assert_eq!(batch["status"], "validating");
    let (traceparent, tracestate) = stored_trace(&postgres, &batch_id).await;
    let traceparent = traceparent.expect("praxis starts a trace for a request without one");
    assert_eq!(traceparent.len(), 55, "{traceparent}");
    assert_eq!(tracestate, None);

    let (status, _headers, traced) = json_of(
        praxis
            .request(Method::POST, "/v1/batches", Some("acme"))
            .header("traceparent", CLIENT_TRACEPARENT)
            .header("tracestate", "client=1")
            .json(&create)
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{traced}");
    let (traceparent, tracestate) = stored_trace(&postgres, traced["id"].as_str().unwrap()).await;
    let traceparent = traceparent.unwrap();
    assert!(
        traceparent.starts_with("00-4bf92f3577b34da6a3ce929d0e0e4736-"),
        "the batch joins the client's trace: {traceparent}"
    );
    assert!(
        !traceparent.contains("00f067aa0ba902b7"),
        "the parent is the praxis hop, not the client span: {traceparent}"
    );
    assert_eq!(tracestate.as_deref(), Some("client=1"));

    let (status, _headers, body) = json_of(
        praxis
            .request(
                Method::GET,
                &format!("/v1/batches/{batch_id}"),
                Some("acme"),
            )
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["id"], batch_id.as_str());

    let (status, _headers, body) = json_of(
        praxis
            .request(Method::GET, "/v1/batches?limit=2", Some("acme"))
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let listed: Vec<(i64, &str)> = body["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|batch| {
            (
                batch["created_at"].as_i64().unwrap(),
                batch["id"].as_str().unwrap(),
            )
        })
        .collect();
    let mut newest_first = listed.clone();
    newest_first.sort_by(|a, b| b.cmp(a));
    assert_eq!(listed, newest_first, "newest first, then by id");
    let mut ids: Vec<&str> = listed.iter().map(|(_, id)| *id).collect();
    ids.sort_unstable();
    let mut created = vec![batch_id.as_str(), traced["id"].as_str().unwrap()];
    created.sort_unstable();
    assert_eq!(ids, created);

    let (status, _headers, body) = json_of(
        praxis
            .request(
                Method::GET,
                &format!("/v1/batches/{batch_id}"),
                Some("other"),
            )
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");

    let (status, _headers, body) = json_of(
        praxis
            .request(
                Method::POST,
                &format!("/v1/batches/{batch_id}/cancel"),
                Some("acme"),
            )
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(
        matches!(body["status"].as_str(), Some("cancelling" | "cancelled")),
        "{body}"
    );

    let (status, _headers, body) = json_of(
        praxis
            .request(
                Method::DELETE,
                &format!("/v1/files/{file_id}"),
                Some("acme"),
            )
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        json!({"id": file_id, "object": "file", "deleted": true})
    );

    let (status, _headers, _body) = json_of(
        praxis
            .request(
                Method::GET,
                &format!("/v1/files/{file_id}/content"),
                Some("acme"),
            )
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let (status, _headers, body) = json_of(
        praxis
            .request(Method::GET, "/v1/batches", None)
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "the batches filter serves the default tenant: {body}"
    );
    assert_eq!(body["data"], json!([]));

    let exposition = praxis.settled_scrape().await;
    assert_requests(
        &exposition,
        &[
            ("PUT", "/v1/files", "405", 1.0),
            ("PATCH", "/v1/batches/{batch_id}", "405", 1.0),
            ("GET", "/v1/files", "401", 4.0),
            ("GET", "/v1/files", "200", 3.0),
            ("GET", "/v1/files", "400", 1.0),
            ("GET", "/v1/files/{file_id}", "200", 1.0),
            ("GET", "/v1/files/{file_id}", "404", 1.0),
            ("GET", "/v1/files/{file_id}/content", "200", 2.0),
            ("GET", "/v1/files/{file_id}/content", "404", 1.0),
            ("POST", "/v1/files", "200", 2.0),
            ("POST", "/v1/files", "400", 3.0),
            ("DELETE", "/v1/files/{file_id}", "200", 1.0),
            ("GET", "/v1/batches", "200", 3.0),
            ("POST", "/v1/batches", "400", 1.0),
            ("POST", "/v1/batches", "200", 2.0),
            ("GET", "/v1/batches/{batch_id}", "200", 1.0),
            ("GET", "/v1/batches/{batch_id}", "404", 1.0),
            ("POST", "/v1/batches/{batch_id}/cancel", "200", 1.0),
        ],
    );
    assert_eq!(
        exposition.kind("file_storage_operations_total"),
        Some("counter")
    );
    assert_eq!(
        exposition.series("file_storage_operations_total"),
        BTreeMap::from([
            (
                labels(&[
                    ("operation", "store"),
                    ("component", "apiserver"),
                    ("status", "success")
                ]),
                2.0
            ),
            (
                labels(&[
                    ("operation", "retrieve"),
                    ("component", "apiserver"),
                    ("status", "success")
                ]),
                2.0
            ),
        ]),
        "uploads store, downloads retrieve, and a deleted file's bytes are left to the gc role"
    );
    #[expect(clippy::cast_precision_loss, reason = "a few bytes")]
    let bytes = (2 * INPUT.len()) as f64;
    for (family, value) in [
        ("batch_gateway_file_upload_bytes_total", bytes),
        ("batch_gateway_file_download_bytes_total", bytes),
        ("batch_gateway_default_tenant_requests_total", 1.0),
    ] {
        assert_eq!(exposition.kind(family), Some("counter"), "{family}");
        assert_eq!(
            exposition.series(family),
            BTreeMap::from([(Labels::new(), value)]),
            "{family}"
        );
    }
    assert!(
        exposition.names().contains("praxis_http_requests_total"),
        "the filters record into the praxis recorder"
    );
}

#[tokio::test]
async fn an_unmigrated_database_answers_503_until_migrated() {
    let postgres = Postgres::unmigrated().await;
    let dir = TempDir::new();
    let praxis = Praxis::start(dir.path(), &postgres.url).await;
    let list = || async {
        json_of(
            praxis
                .request(Method::GET, "/v1/files", Some("acme"))
                .send()
                .await
                .unwrap(),
        )
        .await
    };
    let (status, _headers, body) = list().await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["error"]["type"], "server_error");
    assert!(
        praxis.log_text().contains("batch-gateway migrate"),
        "{}",
        praxis.log_text()
    );
    let tables: i64 = {
        let pool = sqlx::PgPool::connect(&postgres.url).await.unwrap();
        let count = sqlx::query_scalar(
            "SELECT count(*) FROM pg_tables WHERE schemaname = current_schema()",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        pool.close().await;
        count
    };
    assert_eq!(tables, 0, "the filters run no DDL");

    postgres.migrate().await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    let (status, _headers, body) = list().await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[tokio::test]
async fn unreachable_postgres_answers_503_without_breaking_other_routes() {
    let dir = TempDir::new();
    let closed = format!(
        "postgres://postgres:postgres@127.0.0.1:{}/postgres",
        free_port()
    );
    let praxis = Praxis::start(dir.path(), &closed).await;

    let (status, _headers, body) = json_of(
        praxis
            .request(Method::GET, "/v1/files", Some("acme"))
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["error"]["type"], "server_error");

    let (status, _headers, body) = json_of(
        praxis
            .request(Method::GET, "/v1/models", Some("acme"))
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body, json!({"error": "not found"}));

    let (status, headers, _body) = json_of(
        praxis
            .request(Method::PUT, "/v1/batches", Some("acme"))
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::METHOD_NOT_ALLOWED,
        "405 needs no services"
    );
    assert_eq!(headers["allow"], "POST, GET");

    let exposition = praxis.settled_scrape().await;
    assert_requests(
        &exposition,
        &[
            ("GET", "/v1/files", "503", 1.0),
            ("PUT", "/v1/batches", "405", 1.0),
        ],
    );
    assert!(
        exposition
            .series("file_storage_operations_total")
            .is_empty()
    );
}

#[tokio::test]
async fn invalid_filter_configuration_fails_validation() {
    let dir = TempDir::new();
    let config = dir.path().join("praxis.yaml");
    let valid = praxis_config(
        free_port(),
        free_port(),
        "postgres://db/x",
        &dir.path().join("store"),
    );
    std::fs::write(&config, &valid).unwrap();
    let output = Command::new(praxis_ai_bin())
        .arg("-t")
        .arg("-c")
        .arg(&config)
        .env("BATCH_GATEWAY_PROXY_TOKEN", PROXY_TOKEN)
        .env_remove("BATCH_GATEWAY_PROXY_TOKEN_FILE")
        .output()
        .await
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let output = Command::new(praxis_ai_bin())
        .arg("-t")
        .arg("-c")
        .arg(&config)
        .env_remove("BATCH_GATEWAY_PROXY_TOKEN")
        .env_remove("BATCH_GATEWAY_PROXY_TOKEN_FILE")
        .output()
        .await
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("a proxy token is required unless a default tenant is set"),
        "{stderr}"
    );

    std::fs::write(
        &config,
        valid.replace("table: e2e_files", "table: 'bad table'"),
    )
    .unwrap();
    let output = Command::new(praxis_ai_bin())
        .arg("-t")
        .arg("-c")
        .arg(&config)
        .env("BATCH_GATEWAY_PROXY_TOKEN", PROXY_TOKEN)
        .output()
        .await
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("batch_gateway_files: invalid files.table"),
        "{stderr}"
    );
}

/// Test-only JWT matching the local policy fixture; no external identity service.
fn quota_token(subject: &str, tenant: Option<&str>) -> String {
    let encode = |bytes: &[u8]| {
        openssl::base64::encode_block(bytes)
            .trim_end_matches('=')
            .replace('+', "-")
            .replace('/', "_")
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let mut claims = json!({"iss":"https://idp.example.com","aud":"batch-api","sub":subject,"iat":now,"exp":now+3600});
    if let Some(tenant) = tenant {
        claims
            .as_object_mut()
            .unwrap()
            .insert("tenant_id".into(), json!(tenant));
    }
    let unsigned = format!(
        "{}.{}",
        encode(br#"{"alg":"HS256","typ":"JWT"}"#),
        encode(&serde_json::to_vec(&claims).unwrap())
    );
    let key = openssl::pkey::PKey::hmac(b"quota-e2e-only-secret-with-at-least-32-bytes").unwrap();
    let mut signer =
        openssl::sign::Signer::new(openssl::hash::MessageDigest::sha256(), &key).unwrap();
    signer.update(unsigned.as_bytes()).unwrap();
    format!("{unsigned}.{}", encode(&signer.sign_to_vec().unwrap()))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn policy_identity_and_durable_batch_quota_work_over_http() {
    use batch_gateway_core::batches::{
        contracts::{BatchInputTokensDetails, BatchOutputTokensDetails, BatchUsage},
        model::{BatchId, RequestCounts},
        ownership::{BatchOwnership as _, BatchResults, TerminalStatus, Transition, WorkerId},
    };
    use batch_gateway_postgres::batches::worker::PostgresWorkerCatalog;
    let pg = Postgres::start().await;
    let dir = TempDir::new();
    // Exercise the shipped policy and budget documents. Replace only the test
    // key material and quota size; production uses the guide's RS256/JWKS flow.
    let mut policy: serde_yaml::Value = serde_yaml::from_str(include_str!(
        "../../../deploy/guides/praxis-quota/policy.yaml"
    ))
    .unwrap();
    policy["plugins"][0]["config"]["trusted_issuers"][0]["algorithms"] =
        serde_yaml::to_value(["HS256"]).unwrap();
    policy["plugins"][0]["config"]["trusted_issuers"][0]["decoding_key"] = serde_yaml::to_value(
        json!({"kind":"secret","secret":"quota-e2e-only-secret-with-at-least-32-bytes"}),
    )
    .unwrap();
    let policy_path = dir.path().join("policy.yaml");
    std::fs::write(&policy_path, serde_yaml::to_string(&policy).unwrap()).unwrap();
    let configure = |port, admin_port, root: &Path| {
        let mut config: serde_yaml::Value =
            serde_yaml::from_str(&praxis_config(port, admin_port, &pg.url, root)).unwrap();
        let filters = config["filter_chains"][0]["filters"]
            .as_sequence_mut()
            .unwrap();
        filters.insert(
            2,
            serde_yaml::to_value(json!({"filter":"policy","config_path":policy_path})).unwrap(),
        );
        let mut budget: Value = serde_json::from_str(include_str!(
            "../../../deploy/guides/praxis-quota/budget.json"
        ))
        .unwrap();
        budget["batch_quota"] = json!({"capacity":100,"reserved_tokens":60,"window_seconds":3600});
        for filter in filters.iter_mut() {
            if filter["filter"]
                .as_str()
                .is_some_and(|name| name.starts_with("batch_gateway_"))
            {
                filter
                    .as_mapping_mut()
                    .unwrap()
                    .remove(serde_yaml::Value::String("tenancy".into()));
                filter["policy_identity"] =
                    serde_yaml::to_value(&budget["policy_identity"]).unwrap();
                filter["batch_quota"] = serde_yaml::to_value(&budget["batch_quota"]).unwrap();
            }
        }
        serde_yaml::to_string(&config).unwrap()
    };
    let mut praxis = Praxis::start_with(dir.path(), configure).await;
    let alice = quota_token("alice", Some("acme"));
    let bob = quota_token("bob", Some("acme"));
    let other = quota_token("alice", Some("other"));
    let request = |praxis: &Praxis, method, path: &str, token: &str| {
        praxis
            .client
            .request(method, format!("{}{path}", praxis.base))
            .bearer_auth(token)
            .header("x-tenant-id", "forged")
    };
    let no_identity = praxis
        .client
        .get(format!("{}/v1/batches", praxis.base))
        .header("x-tenant-id", "acme")
        .header("x-gateway-token", PROXY_TOKEN)
        .send()
        .await
        .unwrap();
    assert!(!no_identity.status().is_success());
    let missing = request(
        &praxis,
        Method::GET,
        "/v1/batches",
        &quota_token("alice", None),
    )
    .send()
    .await
    .unwrap();
    assert_eq!(missing.status(), StatusCode::UNAUTHORIZED);
    let upload = request(&praxis, Method::POST, "/v1/files", &alice)
        .multipart(multipart::Form::new().text("purpose", "batch").part(
            "file",
            multipart::Part::bytes(INPUT).file_name("input.jsonl"),
        ))
        .send()
        .await
        .unwrap();
    let (status, _, file) = json_of(upload).await;
    assert_eq!(status, StatusCode::OK, "{file}");
    assert_eq!(
        request(
            &praxis,
            Method::GET,
            &format!("/v1/files/{}", file["id"].as_str().unwrap()),
            &other
        )
        .send()
        .await
        .unwrap()
        .status(),
        StatusCode::NOT_FOUND
    );
    let body = json!({"input_file_id":file["id"],"endpoint":"/v1/chat/completions","completion_window":"24h"});
    let (status, _, first) = json_of(
        request(&praxis, Method::POST, "/v1/batches", &alice)
            .json(&body)
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(
        request(&praxis, Method::POST, "/v1/batches", &bob)
            .json(&body)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::TOO_MANY_REQUESTS
    );
    let id = first["id"].as_str().unwrap();
    assert_eq!(
        request(&praxis, Method::GET, &format!("/v1/batches/{id}"), &other)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        request(&praxis, Method::GET, &format!("/v1/batches/{id}"), &bob)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    // Stop the API entirely. The real worker catalog finalizes without a client
    // poll or gateway callback, and the database trigger settles the charge.
    praxis._child.kill().await.unwrap();
    praxis._child.wait().await.unwrap();
    let db = PostgresSettings {
        ssl_mode: SslMode::Disable,
        ..PostgresSettings::new(Secret::new(pg.url.clone()))
    }
    .connect()
    .await
    .unwrap();
    let worker = PostgresWorkerCatalog::new(db, batches_table(DEFAULT_BATCHES_TABLE).unwrap());
    let owned = worker
        .claim(
            &WorkerId::generate(&OpensslRandom).unwrap(),
            Duration::from_secs(60),
            1,
        )
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(owned.info.id, id.parse::<BatchId>().unwrap());
    worker
        .transition(&owned.lease, &Transition::Start { total: 1 })
        .await
        .unwrap();
    worker
        .transition(&owned.lease, &Transition::Finalize)
        .await
        .unwrap();
    worker
        .transition(
            &owned.lease,
            &Transition::Finish {
                status: TerminalStatus::Completed,
                results: BatchResults {
                    counts: RequestCounts {
                        total: 1,
                        completed: 1,
                        failed: 0,
                    },
                    usage: Some(BatchUsage {
                        input_tokens: 10,
                        output_tokens: 0,
                        total_tokens: 10,
                        input_tokens_details: BatchInputTokensDetails { cached_tokens: 0 },
                        output_tokens_details: BatchOutputTokensDetails {
                            reasoning_tokens: 0,
                        },
                    }),
                    ..BatchResults::default()
                },
            },
        )
        .await
        .unwrap();
    praxis = Praxis::start_with(dir.path(), configure).await;
    for _ in 0..3 {
        let (status, _, batch) = json_of(
            request(&praxis, Method::GET, &format!("/v1/batches/{id}"), &alice)
                .send()
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(batch["usage"]["total_tokens"], 10);
    }
    assert_eq!(
        request(&praxis, Method::POST, "/v1/batches", &alice)
            .json(&body)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        request(&praxis, Method::POST, "/v1/batches", &bob)
            .json(&body)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::TOO_MANY_REQUESTS
    );
}
