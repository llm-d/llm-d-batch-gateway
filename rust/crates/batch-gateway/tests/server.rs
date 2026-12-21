//! Routing errors, owner resolution, request ids, the observability
//! listener, graceful shutdown and the command line.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    reason = "test helpers outside #[test] functions fail loudly"
)]

mod common;

use std::{process::Command, time::Duration};

use futures::StreamExt as _;
use reqwest::Method;

use crate::common::{
    Gateway, Options, PROXY_TOKEN, PROXY_TOKEN_HEADER, Postgres, TENANT_HEADER, TempDir,
    assert_error, config_text, json,
};

/// Assert the security headers every API response carries, with the Go
/// gateway's values.
fn assert_security_headers(response: &reqwest::Response) {
    for (name, value) in [
        ("x-content-type-options", "nosniff"),
        ("x-frame-options", "DENY"),
        ("x-xss-protection", "1; mode=block"),
    ] {
        assert_eq!(
            response.headers().get_all(name).iter().collect::<Vec<_>>(),
            [value],
            "{name} on {}",
            response.url()
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn routing_and_owner_errors_are_openai_envelopes() {
    let postgres = Postgres::start().await;
    let mut gateway = Gateway::start(&postgres, Options::default()).await;
    let file_id = "file-0123456789abcdef0123456789abcdef";

    for (method, path) in [
        (Method::GET, "/v1/nope"),
        (Method::GET, "/v1/files/a/b/c"),
        (Method::GET, "/"),
        (Method::POST, "/v2/files"),
    ] {
        assert_error(
            gateway
                .request(method.clone(), "t1", path)
                .send()
                .await
                .unwrap(),
            404,
            "invalid_request_error",
            &format!("Invalid URL ({method} {path})"),
            None,
        )
        .await;
    }

    for (method, path, allow) in [
        (Method::PUT, "/v1/files".to_owned(), "GET, POST"),
        (Method::DELETE, "/v1/batches".to_owned(), "POST, GET"),
        (Method::POST, format!("/v1/files/{file_id}"), "GET, DELETE"),
        (
            Method::DELETE,
            format!("/v1/files/{file_id}/content"),
            "GET",
        ),
        (Method::GET, "/v1/batches/batch_1/cancel".to_owned(), "POST"),
        (Method::PATCH, "/v1/batches/batch_1".to_owned(), "GET"),
        (Method::POST, "/health".to_owned(), "GET"),
    ] {
        let response = gateway
            .request(method.clone(), "t1", &path)
            .send()
            .await
            .unwrap();
        assert_eq!(
            response.headers()["allow"].to_str().unwrap(),
            allow,
            "{method} {path}"
        );
        assert_error(
            response,
            405,
            "invalid_request_error",
            &format!("Method {method} is not allowed for {path}."),
            None,
        )
        .await;
    }

    assert_error(
        gateway
            .client
            .get(format!("{}/v1/files", gateway.api))
            .header(PROXY_TOKEN_HEADER, PROXY_TOKEN)
            .send()
            .await
            .unwrap(),
        401,
        "invalid_request_error",
        &format!("Missing tenant header '{TENANT_HEADER}'."),
        None,
    )
    .await;
    for token in [
        None,
        Some("wrong"),
        Some(""),
        Some(&PROXY_TOKEN[..PROXY_TOKEN.len() - 1]),
    ] {
        let mut request = gateway
            .client
            .get(format!("{}/v1/files", gateway.api))
            .header(TENANT_HEADER, "t1");
        if let Some(token) = token {
            request = request.header(PROXY_TOKEN_HEADER, token);
        }
        let response = request.send().await.unwrap();
        assert_security_headers(&response);
        assert_error(
            response,
            401,
            "authentication_error",
            "Missing or mismatched proxy token",
            None,
        )
        .await;
    }
    let last_token_wins = gateway
        .client
        .get(format!("{}/v1/files", gateway.api))
        .header(TENANT_HEADER, "t1")
        .header(PROXY_TOKEN_HEADER, "wrong")
        .header(PROXY_TOKEN_HEADER, PROXY_TOKEN)
        .send()
        .await
        .unwrap();
    json(last_token_wins, 200).await;
    let mismatched_last = gateway
        .client
        .get(format!("{}/v1/files", gateway.api))
        .header(TENANT_HEADER, "t1")
        .header(PROXY_TOKEN_HEADER, PROXY_TOKEN)
        .header(PROXY_TOKEN_HEADER, "wrong")
        .send()
        .await
        .unwrap();
    assert_eq!(mismatched_last.status(), 401);

    let uploaded = gateway.upload("b", "batch", "b.jsonl", b"x".to_vec()).await;
    let repeated = gateway
        .client
        .get(format!("{}/v1/files", gateway.api))
        .header(TENANT_HEADER, "a")
        .header(TENANT_HEADER, "b")
        .header(PROXY_TOKEN_HEADER, PROXY_TOKEN)
        .send()
        .await
        .unwrap();
    assert_security_headers(&repeated);
    let listed = json(repeated, 200).await;
    assert_eq!(
        listed["data"][0]["id"], uploaded["id"],
        "the last value of a repeated tenant header wins"
    );

    for (path, message) in [
        (
            "/v1/files/not-an-id".to_owned(),
            "No such File object: not-an-id",
        ),
        (
            "/v1/batches/batch_nothex".to_owned(),
            "No such Batch object: batch_nothex",
        ),
    ] {
        assert_error(
            gateway.get("t1", &path).send().await.unwrap(),
            404,
            "invalid_request_error",
            message,
            Some("id"),
        )
        .await;
    }
    let undecodable = gateway.get("t1", "/v1/files/%FF").send().await.unwrap();
    assert_security_headers(&undecodable);
    let body = json(undecodable, 400).await;
    assert_eq!(body["error"]["param"], "file_id");

    let health = gateway
        .client
        .get(format!("{}/health", gateway.api))
        .send()
        .await
        .unwrap();
    assert_eq!(json(health, 200).await, serde_json::json!({"status": "ok"}));

    let echoed = gateway
        .get("t1", "/v1/files")
        .header("x-request-id", "req-123")
        .send()
        .await
        .unwrap();
    assert_security_headers(&echoed);
    assert_eq!(echoed.headers()["x-request-id"], "req-123");
    let generated = gateway.get("t1", "/v1/nope").send().await.unwrap();
    assert_security_headers(&generated);
    let id = generated.headers()["x-request-id"].to_str().unwrap();
    assert_eq!(id.len(), 32);
    assert!(id.chars().all(|c| c.is_ascii_hexdigit()), "{id}");
    let longest = "r".repeat(128);
    for (sent, kept) in [
        (vec![longest.clone()], true),
        (vec!["r".repeat(129)], false),
        (vec!["has space".to_owned()], false),
        (vec!["semi;colon".to_owned()], false),
        (vec!["a".to_owned(), "b".to_owned()], false),
    ] {
        let mut request = gateway.get("t1", "/v1/files");
        for value in &sent {
            request = request.header("x-request-id", value);
        }
        let response = request.send().await.unwrap();
        let echoed = response
            .headers()
            .get_all("x-request-id")
            .iter()
            .collect::<Vec<_>>();
        assert_eq!(echoed.len(), 1, "{sent:?}");
        let echoed = echoed[0].to_str().unwrap();
        if kept {
            assert_eq!(echoed, sent[0]);
        } else {
            assert_eq!(echoed.len(), 32, "{sent:?} became {echoed}");
            assert!(echoed.chars().all(|c| c.is_ascii_hexdigit()), "{echoed}");
        }
    }
    gateway.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_default_tenant_admits_requests_without_the_header() {
    let postgres = Postgres::start().await;
    let mut gateway = Gateway::start(
        &postgres,
        Options {
            default_tenant: Some("anonymous"),
            ..Options::default()
        },
    )
    .await;
    let form = reqwest::multipart::Form::new()
        .text("purpose", "batch")
        .part(
            "file",
            reqwest::multipart::Part::bytes(b"x".to_vec()).file_name("a.jsonl"),
        );
    let created = json(
        gateway
            .client
            .post(format!("{}/v1/files", gateway.api))
            .multipart(form)
            .send()
            .await
            .unwrap(),
        200,
    )
    .await;
    let listed = json(
        gateway.get("anonymous", "/v1/files").send().await.unwrap(),
        200,
    )
    .await;
    assert_eq!(listed["data"][0]["id"], created["id"]);
    let other = json(
        gateway.get("someone", "/v1/files").send().await.unwrap(),
        200,
    )
    .await;
    assert_eq!(other["data"], serde_json::json!([]));
    assert!(
        gateway
            .metrics()
            .await
            .contains("batch_gateway_default_tenant_requests_total 1"),
        "only the request without the header counts"
    );
    gateway.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn observability_reports_health_readiness_and_metrics() {
    let postgres = Postgres::start().await;
    let mut gateway = Gateway::start(&postgres, Options::default()).await;
    let get = |path: &str| gateway.client.get(format!("{}{path}", gateway.obs)).send();

    assert_eq!(
        json(get("/health").await.unwrap(), 200).await,
        serde_json::json!({"status": "ok"})
    );
    assert_eq!(
        json(get("/ready").await.unwrap(), 200).await,
        serde_json::json!({"status": "ready"})
    );
    assert_error(
        get("/nope").await.unwrap(),
        404,
        "invalid_request_error",
        "Invalid URL (GET /nope)",
        None,
    )
    .await;

    json(gateway.get("t1", "/v1/files").send().await.unwrap(), 200).await;
    gateway.get("t1", "/v1/nope").send().await.unwrap();
    gateway.delete("t1", "/v1/files").send().await.unwrap();
    let metrics = get("/metrics").await.unwrap();
    assert!(
        metrics.headers()["content-type"]
            .to_str()
            .unwrap()
            .starts_with("text/plain; version=0.0.4")
    );
    let text = metrics.text().await.unwrap();
    for series in [
        "http_requests_total{method=\"GET\",path=\"/v1/files\",status=\"200\"} 1",
        "http_requests_total{method=\"GET\",path=\"/\",status=\"404\"} 1",
        "http_requests_total{method=\"DELETE\",path=\"/v1/files\",status=\"405\"} 1",
        "http_request_duration_seconds_count{method=\"GET\",path=\"/v1/files\",status=\"200\"} 1",
        "http_requests_in_flight{method=\"GET\",path=\"/v1/files\"} 0",
    ] {
        assert!(text.contains(series), "missing {series} in\n{text}");
    }
    assert!(
        !text.contains("path=\"/metrics\"") && !text.contains("path=\"/ready\""),
        "the observability listener is not instrumented:\n{text}"
    );

    postgres.container.stop().await.unwrap();
    let not_ready = json(get("/ready").await.unwrap(), 503).await;
    assert_eq!(not_ready["status"], "not_ready");
    assert!(
        ["postgres is unavailable", "postgres did not answer in time"]
            .contains(&not_ready["reason"].as_str().unwrap()),
        "{not_ready}"
    );
    assert_eq!(
        json(get("/health").await.unwrap(), 200).await,
        serde_json::json!({"status": "ok"})
    );
    gateway.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn api_requests_and_storage_operations_are_measured() {
    const SIZE: usize = 4 * 1024 * 1024;
    let postgres = Postgres::start().await;
    let mut gateway = Gateway::start(
        &postgres,
        Options {
            roles: "[api, gc]",
            max_file_bytes: 8 * 1024 * 1024,
            ..Options::default()
        },
    )
    .await;
    let series = |text: &str, name: &str| -> f64 {
        text.lines()
            .find_map(|line| line.strip_prefix(&format!("{name} ")))
            .map_or(0.0, |value| value.parse().unwrap())
    };
    const CONTENT: &str =
        "http_requests_total{method=\"GET\",path=\"/v1/files/{file_id}/content\",status=\"200\"}";
    const CONTENT_IN_FLIGHT: &str =
        "http_requests_in_flight{method=\"GET\",path=\"/v1/files/{file_id}/content\"}";
    const STORED: &str = "file_storage_operations_total{component=\"apiserver\",operation=\"store\",status=\"success\"}";
    const RETRIEVED: &str = "file_storage_operations_total{component=\"apiserver\",operation=\"retrieve\",status=\"success\"}";
    const DELETED: &str = "file_storage_operations_total{component=\"apiserver\",operation=\"delete\",status=\"success\"}";
    const PURGED: &str = "file_storage_operations_total{component=\"garbage-collector\",operation=\"delete\",status=\"success\"}";

    let content: Vec<u8> = (0..SIZE).map(|i| u8::try_from(i % 251).unwrap()).collect();
    let file = gateway
        .upload("t1", "batch", "big.jsonl", content.clone())
        .await;
    let id = file["id"].as_str().unwrap().to_owned();
    let text = gateway.metrics().await;
    assert_eq!(series(&text, STORED), 1.0, "{text}");
    assert_eq!(series(&text, RETRIEVED), 0.0, "{text}");

    let response = gateway
        .get("t1", &format!("/v1/files/{id}/content"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let mut stream = response.bytes_stream();
    let mut received = stream.next().await.unwrap().unwrap().to_vec();
    let text = gateway.metrics().await;
    assert_eq!(
        series(&text, CONTENT),
        0.0,
        "a download is not finished while its body streams:\n{text}"
    );
    assert_eq!(series(&text, CONTENT_IN_FLIGHT), 1.0, "{text}");
    assert_eq!(series(&text, RETRIEVED), 1.0, "{text}");
    while let Some(chunk) = stream.next().await {
        received.extend_from_slice(&chunk.unwrap());
    }
    assert_eq!(received.len(), SIZE);
    common::eventually("the download to be counted", || async {
        let text = gateway.metrics().await;
        series(&text, CONTENT) == 1.0 && series(&text, CONTENT_IN_FLIGHT) == 0.0
    })
    .await;

    let missing = gateway
        .get("t1", "/v1/files/file-missing/content")
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), 404);
    json(
        gateway
            .delete("t1", &format!("/v1/files/{id}"))
            .send()
            .await
            .unwrap(),
        200,
    )
    .await;
    let text = gateway.metrics().await;
    assert_eq!(
        series(&text, RETRIEVED),
        1.0,
        "a missing file never reaches the store:\n{text}"
    );
    assert_eq!(
        series(&text, DELETED),
        0.0,
        "the API marks a file deleted and leaves its bytes to the reaper:\n{text}"
    );
    common::eventually("the reaper to delete the bytes", || async {
        series(&gateway.metrics().await, PURGED) == 1.0
    })
    .await;
    let text = gateway.metrics().await;
    assert!(
        !text.contains("status=\"exhausted\""),
        "no transient failures:\n{text}"
    );
    assert_eq!(
        series(&text, "batch_gateway_file_download_bytes_total"),
        SIZE as f64
    );
    gateway.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_lets_an_in_flight_download_finish() {
    const SIZE: usize = 16 * 1024 * 1024;
    let postgres = Postgres::start().await;
    let mut gateway = Gateway::start(
        &postgres,
        Options {
            max_file_bytes: 32 * 1024 * 1024,
            ..Options::default()
        },
    )
    .await;
    let content: Vec<u8> = (0..SIZE).map(|i| u8::try_from(i % 251).unwrap()).collect();
    let file = gateway
        .upload("t1", "batch", "big.jsonl", content.clone())
        .await;
    let id = file["id"].as_str().unwrap();
    let response = gateway
        .get("t1", &format!("/v1/files/{id}/content"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let mut stream = response.bytes_stream();
    let mut received = stream.next().await.unwrap().unwrap().to_vec();

    let running = gateway.running.take().unwrap();
    let stopping = tokio::spawn(running.shutdown());
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !stopping.is_finished(),
        "shutdown did not wait for the download"
    );
    assert!(
        reqwest::Client::new()
            .get(format!("{}/health", gateway.api))
            .send()
            .await
            .is_err(),
        "the API listener accepted a connection after shutdown started"
    );
    let ready = gateway
        .client
        .get(format!("{}/ready", gateway.obs))
        .send()
        .await
        .unwrap();
    let ready = json(ready, 503).await;
    assert_eq!(ready["reason"], "shutting down");

    while let Some(chunk) = stream.next().await {
        received.extend_from_slice(&chunk.unwrap());
    }
    assert_eq!(received.len(), SIZE);
    assert!(received == content);
    tokio::time::timeout(Duration::from_secs(10), stopping)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn the_shutdown_delay_keeps_accepting_while_not_ready() {
    let postgres = Postgres::start().await;
    let mut gateway = Gateway::start(
        &postgres,
        Options {
            shutdown_delay: 3,
            ..Options::default()
        },
    )
    .await;
    let running = gateway.running.take().unwrap();
    let stopping = tokio::spawn(running.shutdown());
    tokio::time::sleep(Duration::from_millis(300)).await;
    let ready = gateway
        .client
        .get(format!("{}/ready", gateway.obs))
        .send()
        .await
        .unwrap();
    assert_eq!(json(ready, 503).await["reason"], "shutting down");
    let fresh = reqwest::Client::new();
    json(
        fresh
            .get(format!("{}/v1/files", gateway.api))
            .header(TENANT_HEADER, "t1")
            .header(common::PROXY_TOKEN_HEADER, common::PROXY_TOKEN)
            .send()
            .await
            .unwrap(),
        200,
    )
    .await;
    assert!(
        !stopping.is_finished(),
        "the listeners closed before the delay"
    );
    tokio::time::timeout(Duration::from_secs(10), stopping)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(
        reqwest::Client::new()
            .get(format!("{}/health", gateway.api))
            .send()
            .await
            .is_err(),
        "the API listener is closed after the delay"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_gc_only_process_starts_without_sealing_keys() {
    let postgres = Postgres::start().await;
    let dir = TempDir::new();
    let text = config_text(
        &postgres.url,
        dir.path(),
        &Options {
            roles: "[gc]",
            ..Options::default()
        },
    );
    let text = &text[..text.find("sealing:").unwrap()];
    let config = batch_gateway::config::Config::parse(text, common::env).unwrap();
    let validated = config.validate().unwrap();
    common::migrated(&config).await;
    let running = batch_gateway::app::start(&config, validated).await.unwrap();
    assert!(running.api_address().is_none());
    running.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_waits_for_uploads_whose_client_went_away() {
    let postgres = Postgres::start().await;
    let mut gateway = Gateway::start(&postgres, Options::default()).await;
    let (sender, body) = futures::channel::mpsc::unbounded::<Result<Vec<u8>, std::io::Error>>();
    sender
        .unbounded_send(Ok(b"--b\r\nContent-Disposition: form-data; name=\"purpose\"\r\n\r\nbatch\r\n--b\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a.jsonl\"\r\n\r\n{\"x\": 1}\n"
            .to_vec()))
        .unwrap();
    let upload = tokio::spawn(
        gateway
            .post("t1", "/v1/files")
            .header("content-type", "multipart/form-data; boundary=b")
            .body(reqwest::Body::wrap_stream(body))
            .send(),
    );
    let pool = sqlx::PgPool::connect(&postgres.url).await.unwrap();
    let states = || async {
        sqlx::query_scalar::<_, String>("SELECT state FROM batch_gateway_files")
            .fetch_all(&pool)
            .await
            .unwrap()
    };
    common::eventually("the pending upload", || async {
        states().await == ["pending"]
    })
    .await;
    upload.abort();
    drop(sender);
    gateway.running.take().unwrap().shutdown().await.unwrap();
    assert_eq!(
        states().await,
        ["failed"],
        "the upload task marked the file failed before the database closed"
    );
    pool.close().await;
}

/// Run the binary with `args` and the configuration `text`.
fn run_binary(text: &str, args: &[&str]) -> std::process::Output {
    let dir = TempDir::new();
    let path = dir.path().join("config.yaml");
    std::fs::write(&path, text).unwrap();
    Command::new(env!("CARGO_BIN_EXE_batch-gateway"))
        .args(args)
        .env("BATCH_GATEWAY_CONFIG", &path)
        .env("BATCH_GATEWAY_PROXY_TOKEN", common::PROXY_TOKEN)
        .env_remove("BATCH_GATEWAY_PROXY_TOKEN_FILE")
        .env_remove("BATCH_GATEWAY_POSTGRES_URL")
        .env_remove("BATCH_GATEWAY_POSTGRES_URL_FILE")
        .output()
        .unwrap()
}

#[test]
fn check_validates_the_configuration_and_exits() {
    let dir = TempDir::new();
    let valid = config_text(
        "postgres://u:p@127.0.0.1:1/x",
        dir.path(),
        &Options::default(),
    );
    let output = run_binary(&valid, &["--check"]);
    assert!(output.status.success(), "{output:?}");
    assert!(output.stdout.is_empty());

    let token_file = dir.path().join("proxy-token");
    std::fs::write(&token_file, format!("{}\n", common::PROXY_TOKEN)).unwrap();
    for (variable, value, success) in [
        ("BATCH_GATEWAY_PROXY_TOKEN", None, false),
        (
            "BATCH_GATEWAY_PROXY_TOKEN_FILE",
            Some(token_file.as_os_str()),
            true,
        ),
    ] {
        let config = dir.path().join("config.yaml");
        std::fs::write(&config, &valid).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_batch-gateway"));
        command
            .args(["--check"])
            .env("BATCH_GATEWAY_CONFIG", &config)
            .env_remove("BATCH_GATEWAY_POSTGRES_URL")
            .env_remove("BATCH_GATEWAY_POSTGRES_URL_FILE")
            .env_remove("BATCH_GATEWAY_PROXY_TOKEN")
            .env_remove("BATCH_GATEWAY_PROXY_TOKEN_FILE");
        if let Some(value) = value {
            command.env(variable, value);
        }
        let output = command.output().unwrap();
        assert_eq!(output.status.success(), success, "{variable}: {output:?}");
        if !success {
            let stderr = String::from_utf8(output.stderr).unwrap();
            assert!(
                stderr.contains("a proxy token is required unless a default tenant is set"),
                "{stderr}"
            );
        }
    }

    let without_sealing = valid[..valid.find("sealing:").unwrap()].to_owned();
    let output = run_binary(
        &without_sealing.replace("roles: [api]", "roles: [gc]"),
        &["--check"],
    );
    assert!(
        output.status.success(),
        "a gc-only process needs no keys: {output:?}"
    );

    let output = run_binary(
        &format!("{without_sealing}sealing:\n  enabled: false\n"),
        &["--check"],
    );
    assert!(output.status.success(), "{output:?}");
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("sealing is disabled"), "{stderr}");

    let output = run_binary(
        &valid.replace(
            "pass_through_headers: []",
            "pass_through_headers: [Connection]",
        ),
        &["--check"],
    );
    assert!(output.status.success(), "{output:?}");
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(
        stderr.contains("configured pass-through header is hop-by-hop or framing"),
        "{stderr}"
    );

    let shared_key = TempDir::new();
    let shared = config_text(
        "postgres://u:p@127.0.0.1:1/x",
        shared_key.path(),
        &Options::default(),
    );
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(
            shared_key.path().join("sealing.key"),
            std::fs::Permissions::from_mode(0o644),
        )
        .unwrap();
    }
    let output = run_binary(&shared, &["--check"]);
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(
        stderr.contains("sealing key file is accessible by"),
        "{stderr}"
    );

    for (text, expected) in [
        (
            valid.replace("roles: [api]", "roles: [api, worker]"),
            "roles include worker but the configuration has no `worker` section",
        ),
        (
            format!(
                "{}worker:\n  routing: {{models: {{m: {{queue: q}}}}}}\n  transport: {{kind: redis, url: redis://r, result_queue: \"\"}}\n",
                valid.replace("roles: [api]", "roles: [api, worker]")
            ),
            "invalid worker settings",
        ),
        (
            valid.replace("roles: [api]", "roles: []"),
            "roles must name at least one of api, worker, gc",
        ),
        (
            format!("{valid}surprise: true\n"),
            "unknown field `surprise`",
        ),
        (
            valid.replace("max_file_bytes: 1048576", "max_file_bytes: 0"),
            "invalid files settings",
        ),
        (
            valid.replace("header: x-tenant", "header: \"x tenant\""),
            "invalid tenancy",
        ),
        (
            valid[..valid.find("sealing:").unwrap()].to_owned(),
            "sealing is enabled with scheme symmetric but no symmetric key is configured",
        ),
        (
            valid.replace("sealing.key", "missing.key"),
            "configure sealing",
        ),
    ] {
        let output = run_binary(&text, &["--check"]);
        assert_eq!(output.status.code(), Some(1), "{text}");
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(stderr.contains(expected), "{expected} not in {stderr}");
    }

    let output = Command::new(env!("CARGO_BIN_EXE_batch-gateway"))
        .args(["--check", "--config", "/nonexistent/config.yaml"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(
        String::from_utf8(output.stderr)
            .unwrap()
            .contains("load /nonexistent/config.yaml")
    );
}

#[test]
fn check_logs_the_compat_mode_and_the_resolved_options() {
    let dir = TempDir::new();
    let valid = config_text(
        "postgres://u:p@127.0.0.1:1/x",
        dir.path(),
        &Options::default(),
    )
    .replace("roles: [api]", "roles: [api, worker]")
    .replace("gc:\n  interval: 1\n", "");
    let worker = "worker:\n  routing: {models: {m: {queue: q}}}\n  transport: {kind: redis, url: redis://r, result_queue: r}\n";
    let stderr = |text: &str| {
        let output = run_binary(text, &["--check"]);
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stderr).unwrap()
    };
    let contains_all = |log: &str, fields: &[&str]| {
        for field in fields {
            assert!(log.contains(field), "{field} not in {log}");
        }
    };

    let native = stderr(&format!("{valid}{worker}"));
    contains_all(
        &native,
        &[
            "compat options",
            "compat=native",
            "files.enforce_tenant_quota=true",
            "batches.notifications=true",
            "gc.interval_s=60",
            "worker.max_concurrent_batches=4",
            "worker.claim_interval_ms=1000",
            "worker.lease_ttl_ms=60000",
            "worker.lease_renew_interval_ms=15000",
            "worker.batch_notifications=true",
            "worker.dispatch.trace_context_headers=true",
            "worker.routing.fairness_id_from_tenant=true",
            "worker.ingest.max_recorded_errors=100",
        ],
    );

    let go = stderr(&format!("compat: go\n{valid}{worker}"));
    contains_all(
        &go,
        &[
            "compat=go",
            "files.enforce_tenant_quota=false",
            "batches.notifications=false",
            "gc.interval_s=3600",
            "worker.max_concurrent_batches=5",
            "worker.claim_interval_ms=5000",
            "worker.lease_ttl_ms=300000",
            "worker.lease_renew_interval_ms=120000",
            "worker.batch_notifications=false",
            "worker.dispatch.trace_context_headers=false",
            "worker.routing.fairness_id_from_tenant=false",
            "worker.ingest.max_recorded_errors=1",
        ],
    );

    let overridden = stderr(&format!(
        "compat: go\ngc: {{interval: 7}}\n{}{worker}  max_concurrent_batches: 9\n  batch_notifications: true\n",
        valid
            .replace(
                "  tenant_quota_bytes:",
                "  enforce_tenant_quota: true\n  tenant_quota_bytes:"
            )
            .replace("batches:\n", "batches:\n  notifications: true\n")
    ));
    contains_all(
        &overridden,
        &[
            "compat=go",
            "files.enforce_tenant_quota=true",
            "batches.notifications=true",
            "gc.interval_s=7",
            "worker.max_concurrent_batches=9",
            "worker.batch_notifications=true",
            "worker.lease_ttl_ms=300000",
            "worker.dispatch.trace_context_headers=false",
        ],
    );

    let api_only = stderr(&format!(
        "compat: go\n{}",
        valid.replace("[api, worker]", "[api]")
    ));
    contains_all(
        &api_only,
        &["compat=go", "files.enforce_tenant_quota=false"],
    );
    assert!(
        !api_only.contains("worker compat options"),
        "a process without the worker role logs no worker options: {api_only}"
    );
}

/// Run `batch-gateway migrate` with `flags` against `text` and return the
/// exit code and standard output.
fn migrate(text: &str, flags: &[&str]) -> (Option<i32>, String) {
    let output = run_binary(text, &[&["migrate"][..], flags].concat());
    let stdout = String::from_utf8(output.stdout).unwrap();
    (output.status.code(), stdout)
}

#[tokio::test(flavor = "multi_thread")]
async fn migrate_applies_reports_and_verifies_the_schema() {
    let postgres = Postgres::start().await;
    let dir = TempDir::new();
    let text = config_text(&postgres.url, dir.path(), &Options::default());
    let pool = sqlx::PgPool::connect(&postgres.url).await.unwrap();
    let tables = || async {
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM pg_tables WHERE schemaname = current_schema()",
        )
        .fetch_one(&pool)
        .await
        .unwrap()
    };

    for flag in ["--status", "--dry-run", "--verify"] {
        let (code, stdout) = migrate(&text, &[flag]);
        assert_eq!(code, Some(3), "{flag}: {stdout}");
        assert!(
            stdout.contains("pending 0001 baseline (breaking, transaction)"),
            "{flag}: {stdout}"
        );
        for pending in [
            "pending 0002 ledger_dispatch_order_index (compatible, autocommit)",
            "pending 0003 durable_progress_timestamps (compatible, transaction)",
            "pending 0004 batch_usage (compatible, transaction)",
            "pending 0005 batch_quota (compatible, transaction)",
            "pending 0006 batch_quota_history (breaking, transaction)",
        ] {
            assert!(stdout.contains(pending), "{flag}: {stdout}");
        }
        assert!(
            stdout.contains("schema at none, binary supports 0006: 6 pending"),
            "{flag}: {stdout}"
        );
    }
    assert_eq!(tables().await, 0, "reports change nothing");

    let (code, stdout) = migrate(&text, &[]);
    assert_eq!(code, Some(0), "{stdout}");
    assert_eq!(
        stdout,
        "applied 0001 baseline (breaking, transaction)\n\
         applied 0002 ledger_dispatch_order_index (compatible, autocommit)\n\
         applied 0003 durable_progress_timestamps (compatible, transaction)\n\
         applied 0004 batch_usage (compatible, transaction)\n\
         applied 0005 batch_quota (compatible, transaction)\n\
         applied 0006 batch_quota_history (breaking, transaction)\n\
         schema at 0006, binary supports 0006: current\n"
    );
    let (code, stdout) = migrate(&text, &[]);
    assert_eq!(code, Some(0), "{stdout}");
    assert_eq!(stdout, "schema at 0006, binary supports 0006: current\n");

    let (code, stdout) = migrate(&text, &["--status"]);
    assert_eq!(code, Some(0), "{stdout}");
    assert!(stdout.contains("applied 0001 baseline at "), "{stdout}");
    assert!(stdout.contains("(min compatible 0001)"), "{stdout}");
    let (code, stdout) = migrate(&text, &["--verify"]);
    assert_eq!(code, Some(0), "{stdout}");
    assert!(
        stdout.contains("every table matches its contract"),
        "{stdout}"
    );

    sqlx::raw_sql("ALTER TABLE batch_gateway_batches DROP COLUMN takeovers")
        .execute(&pool)
        .await
        .unwrap();
    let output = run_binary(&text, &["migrate", "--verify"]);
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("missing columns: takeovers"), "{stderr}");
    pool.close().await;
}

#[test]
fn migrate_fails_without_postgres_and_rejects_conflicting_flags() {
    let dir = TempDir::new();
    let text = config_text(
        "postgres://u:secret@127.0.0.1:1/x",
        dir.path(),
        &Options::default(),
    )
    .replace(
        "ssl_mode: disable",
        "ssl_mode: disable\n  acquire_timeout: 1",
    );
    let output = run_binary(&text, &["migrate"]);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("connect to postgres"), "{stderr}");
    assert!(!stderr.contains("secret"), "{stderr}");

    for args in [
        &["migrate", "--dry-run", "--verify"][..],
        &["migrate", "--status", "--verify"],
        &["--check", "migrate"],
    ] {
        let output = run_binary(&text, args);
        assert_eq!(output.status.code(), Some(2), "{args:?}: {output:?}");
    }
}
