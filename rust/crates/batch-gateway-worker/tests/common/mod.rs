//! Containers, a recording HTTP proxy and the gateway services the
//! end-to-end tests run batch workers against.
//!
//! ```text
//!  test ──create──▶ batch service ──▶ postgres ◀──claim── rust worker ──submit──▶ redis / postgres
//!                                                            ▲                        │ poll
//!                                                            └──results───────── go worker ──POST──▶ recorder ──▶ vllm-vcr
//! ```

#![allow(dead_code, reason = "each test binary uses a different subset")]

use std::{
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use batch_gateway_core::{
    batches::{
        completion_window::CompletionWindowBounds,
        contracts::CreateBatchRequest,
        endpoint::EndpointAllowlist,
        headers::{HeaderAllowlist, PassThroughHeaders},
        model::{BatchId, BatchInfo, BatchStatus},
        service::{
            BatchService as _,
            default::{BatchServiceConfig, DefaultBatchService},
        },
        signals::{BatchSignals, SignalSource},
    },
    compat::Compat,
    files::{
        contracts::UploadPurpose,
        model::{FileId, FileUploadMetadata},
        service::{
            FileService as _,
            default::{DefaultFileService, FileServiceConfig},
        },
        store::{FileStore as _, object_store_adapter::ObjectStoreFileStore},
    },
    ids::{OpensslRandom, random_token},
    owner::StateOwner,
    sealing::{SealingSettings, sealer::EnvelopeSealer},
    secret::Secret,
    trace_context::TraceContext,
};
use batch_gateway_postgres::{
    batches::{
        PostgresBatchCatalog, notify::BatchListener, schema::batches_table,
        worker::PostgresWorkerCatalog,
    },
    files::{PostgresFileCatalog, schema::files_table},
    migrations::{self, SchemaTables},
    pool::{Database, PostgresSettings, SslMode},
};
use batch_gateway_worker::{
    config::{TransportConfig, WorkerConfig},
    metrics::WorkerMetrics,
    transport::TransportError,
    worker::{Worker, WorkerDeps, WorkerError},
};
use bytes::Bytes;
use futures::StreamExt as _;
use llm_d_async_producer::sql::OpenError;
use object_store::ObjectStore;
use serde::Deserialize;
use serde_json::value::RawValue;
use sqlx::{AssertSqlSafe, PgPool};
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt as _,
    core::{ContainerPort, Host, WaitFor},
    runners::AsyncRunner as _,
};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::{TcpListener, TcpStream},
    sync::oneshot,
    task::JoinHandle,
};

pub const WORKER_IMAGE: (&str, &str) = ("ghcr.io/llm-d/llm-d-async", "v1.1.0");
pub const VCR_IMAGE: (&str, &str) = ("ghcr.io/neuralmagic/vllm-vcr", "0.2.5");
pub const MODEL: &str = "Qwen/Qwen2.5-0.5B-Instruct";
pub const HOST: &str = "host.docker.internal";
pub const REQUEST_QUEUE: &str = "requests";
pub const OBJECTIVE: &str = "batch-e2e";
/// An extra endpoint every scenario accepts.
pub const TRANSCRIPTIONS: &str = "/v1/audio/transcriptions";
pub const TENANT: &str = "tenant-e2e";
pub const TRACEPARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
pub const TRACESTATE: &str = "vendor=e2e";
pub const POSTGRES_PASSWORD: &str = "postgres";
const KUBECONFIG: &str = "apiVersion: v1
kind: Config
clusters:
- name: none
  cluster:
    server: http://127.0.0.1:1
contexts:
- name: none
  context:
    cluster: none
current-context: none
";

/// One request the recorder relayed, with the response it relayed back.
#[derive(Debug, Clone)]
pub struct Exchange {
    pub request_head: String,
    pub request_body: Vec<u8>,
    pub response_body: Option<Vec<u8>>,
}

impl Exchange {
    /// The value of request header `name`, compared case-insensitively.
    pub fn header(&self, name: &str) -> Option<String> {
        self.request_head.split("\r\n").find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.eq_ignore_ascii_case(name)
                .then(|| value.trim().to_owned())
        })
    }
}

/// Every exchange relayed so far.
#[derive(Debug, Clone, Default)]
pub struct Recorder(Arc<Mutex<Vec<Exchange>>>);

impl Recorder {
    pub fn exchanges(&self) -> Vec<Exchange> {
        self.0.lock().unwrap().clone()
    }

    pub fn for_body(&self, body: &[u8]) -> Vec<Exchange> {
        self.exchanges()
            .into_iter()
            .filter(|exchange| exchange.request_body == body)
            .collect()
    }
}

/// Start the recording proxy on host loopback; returns its port.
pub async fn start_recorder(upstream_port: u16, recorder: Recorder) -> (u16, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let task = tokio::spawn(async move {
        loop {
            let Ok((client, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(relay(client, upstream_port, recorder.clone()));
        }
    });
    (port, task)
}

async fn relay(mut client: TcpStream, upstream_port: u16, recorder: Recorder) {
    let Ok(request) = read_http(&mut client).await else {
        return;
    };
    let index = {
        let mut exchanges = recorder.0.lock().unwrap();
        exchanges.push(Exchange {
            request_head: request.head.clone(),
            request_body: request.body.clone(),
            response_body: None,
        });
        exchanges.len() - 1
    };
    let mut upstream = TcpStream::connect(("127.0.0.1", upstream_port))
        .await
        .unwrap();
    let head: Vec<&str> = request
        .head
        .trim_end()
        .split("\r\n")
        .filter(|line| !line.to_ascii_lowercase().starts_with("connection:"))
        .collect();
    let forwarded = format!("{}\r\nConnection: close\r\n\r\n", head.join("\r\n"));
    upstream.write_all(forwarded.as_bytes()).await.unwrap();
    upstream.write_all(&request.body).await.unwrap();
    let Ok(response) = read_http(&mut upstream).await else {
        return;
    };
    recorder.0.lock().unwrap()[index].response_body = Some(response.body.clone());
    let _ = client.write_all(response.head.as_bytes()).await;
    let _ = client.write_all(&response.wire_body).await;
    let _ = client.shutdown().await;
}

struct HttpMessage {
    head: String,
    wire_body: Vec<u8>,
    body: Vec<u8>,
}

async fn read_http(stream: &mut TcpStream) -> std::io::Result<HttpMessage> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 16 * 1024];
    let head_end = loop {
        if let Some(at) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break at + 4;
        }
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        buf.extend_from_slice(&chunk[..n]);
    };
    let head = String::from_utf8(buf[..head_end].to_vec()).unwrap();
    let mut wire_body = buf.split_off(head_end);
    let header = |name: &str| {
        head.split("\r\n").find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.eq_ignore_ascii_case(name)
                .then(|| value.trim().to_owned())
        })
    };
    if let Some(length) = header("content-length") {
        let length: usize = length.parse().unwrap();
        while wire_body.len() < length {
            let n = stream.read(&mut chunk).await?;
            if n == 0 {
                return Err(std::io::ErrorKind::UnexpectedEof.into());
            }
            wire_body.extend_from_slice(&chunk[..n]);
        }
        wire_body.truncate(length);
        let body = wire_body.clone();
        return Ok(HttpMessage {
            head,
            wire_body,
            body,
        });
    }
    stream.read_to_end(&mut wire_body).await?;
    let body = if header("transfer-encoding").is_some_and(|v| v.eq_ignore_ascii_case("chunked")) {
        dechunk(&wire_body)
    } else {
        wire_body.clone()
    };
    Ok(HttpMessage {
        head,
        wire_body,
        body,
    })
}

fn dechunk(mut wire: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    loop {
        let line_end = wire.windows(2).position(|w| w == b"\r\n").unwrap();
        let size_field = std::str::from_utf8(&wire[..line_end]).unwrap();
        let size = usize::from_str_radix(size_field.split(';').next().unwrap().trim(), 16).unwrap();
        wire = &wire[line_end + 2..];
        if size == 0 {
            return body;
        }
        body.extend_from_slice(&wire[..size]);
        wire = &wire[size + 2..];
    }
}

pub async fn start_vcr() -> (ContainerAsync<GenericImage>, u16) {
    let container = GenericImage::new(VCR_IMAGE.0, VCR_IMAGE.1)
        .with_exposed_port(ContainerPort::Tcp(8000))
        .with_wait_for(WaitFor::message_on_either_std(
            "OpenAI server is ready to accept requests",
        ))
        .with_env_var("MODEL", MODEL)
        .with_env_var(
            "VLLM_EXTRA_ARGS",
            "--reasoning-parser none --tool-call-parser none",
        )
        .with_env_var("MOCK_ITL_MS", "20")
        .with_startup_timeout(Duration::from_secs(180))
        .start()
        .await
        .unwrap();
    let port = container.get_host_port_ipv4(8000).await.unwrap();
    (container, port)
}

pub async fn start_redis() -> (ContainerAsync<GenericImage>, u16) {
    start_redis_on(free_port()).await
}

/// Redis published on host port `port`, so a restarted container keeps it.
pub async fn start_redis_on(port: u16) -> (ContainerAsync<GenericImage>, u16) {
    let container = GenericImage::new("docker.io/library/redis", "7-alpine")
        .with_exposed_port(ContainerPort::Tcp(6379))
        .with_wait_for(WaitFor::message_on_stdout("Ready to accept connections"))
        .with_mapped_port(port, ContainerPort::Tcp(6379))
        .start()
        .await
        .unwrap();
    (container, port)
}

pub async fn start_postgres() -> (ContainerAsync<GenericImage>, u16) {
    start_postgres_on(free_port()).await
}

/// Postgres published on host port `port`, so a restarted container keeps
/// it.
pub async fn start_postgres_on(port: u16) -> (ContainerAsync<GenericImage>, u16) {
    let container = GenericImage::new("docker.io/library/postgres", "17-alpine")
        .with_exposed_port(ContainerPort::Tcp(5432))
        .with_wait_for(WaitFor::message_on_stderr(
            "database system is ready to accept connections",
        ))
        .with_env_var("POSTGRES_PASSWORD", POSTGRES_PASSWORD)
        .with_mapped_port(port, ContainerPort::Tcp(5432))
        .with_cmd(["postgres", "-c", "fsync=off", "-c", "max_connections=300"])
        .start()
        .await
        .unwrap();
    (container, port)
}

/// A host port that was free a moment ago.
pub fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

pub fn postgres_url(port: u16) -> String {
    format!("postgres://postgres:{POSTGRES_PASSWORD}@127.0.0.1:{port}/postgres")
}

/// Start the Go llm-d-async worker for `transport`, posting to the recorder
/// at `recorder_port`.
pub async fn start_go_worker(
    transport: &str,
    mut config: serde_json::Value,
    recorder_port: u16,
) -> ContainerAsync<GenericImage> {
    config["queues"] = serde_json::json!([{
        "queue_name": REQUEST_QUEUE,
        "igw_base_url": format!("http://{HOST}:{recorder_port}"),
        "request_path_url": "/v1/chat/completions",
    }]);
    GenericImage::new(WORKER_IMAGE.0, WORKER_IMAGE.1)
        .with_wait_for(WaitFor::message_on_either_std("Spawning workers"))
        .with_host(HOST, Host::HostGateway)
        .with_copy_to("/tmp/kubeconfig", KUBECONFIG.as_bytes().to_vec())
        .with_env_var("KUBECONFIG", "/tmp/kubeconfig")
        .with_cmd(vec![
            "--transport".to_owned(),
            transport.to_owned(),
            "--metrics-endpoint-auth=false".to_owned(),
            "--concurrency".to_owned(),
            "64".to_owned(),
            "--transport-config".to_owned(),
            config.to_string(),
        ])
        .with_startup_timeout(Duration::from_secs(120))
        .start()
        .await
        .unwrap()
}

/// A directory under the system temp dir, removed on drop.
pub struct TempDir(PathBuf);

impl TempDir {
    pub fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "batch-worker-test-{}",
            random_token(&OpensslRandom).unwrap()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    pub fn path(&self) -> &Path {
        &self.0
    }

    /// Number of regular files below `relative`.
    pub fn count_files(&self, relative: &str) -> usize {
        fn walk(dir: &Path) -> usize {
            let Ok(entries) = std::fs::read_dir(dir) else {
                return 0;
            };
            entries
                .map(|entry| entry.unwrap().path())
                .map(|path| if path.is_dir() { walk(&path) } else { 1 })
                .sum()
        }
        walk(&self.0.join(relative))
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The llm-d-async transport the Rust workers use.
#[derive(Clone, Debug)]
pub enum Transport {
    Redis { port: u16 },
    Sql { port: u16 },
}

impl Transport {
    /// The worker's `transport` section with result route `results`.
    fn config(&self, results: &str) -> serde_json::Value {
        match self {
            Self::Redis { port } => serde_json::json!({
                "kind": "redis",
                "url": format!("redis://127.0.0.1:{port}/0"),
                "result_queue": results,
                "result_lease_ms": 3000,
                "reclaim_interval_ms": 100,
            }),
            Self::Sql { port } => serde_json::json!({
                "kind": "sql",
                "url": postgres_url(*port),
                "result_queue": results,
                "result_lease_ms": 3000,
                "poll_interval_ms": 100,
                "max_connections": 4,
                "result_notifications": true,
            }),
        }
    }
}

/// The Files service over the Postgres catalog and a local directory.
pub type Files = DefaultFileService<PostgresFileCatalog, ObjectStoreFileStore>;

/// The gateway services shared by every scenario: one Postgres database,
/// the Files service over a local directory, a sealer, and the object store
/// of that directory, where the worker keeps spilled bodies and input
/// copies as in production.
pub struct Gateway {
    pub pool: PgPool,
    pub db: Database,
    pub files: Files,
    pub sealer: EnvelopeSealer,
    pub spill: Arc<dyn ObjectStore>,
    pub store_dir: TempDir,
    pub owner: StateOwner,
    tables: AtomicU64,
    _keys: TempDir,
}

impl Gateway {
    pub async fn new(postgres_port: u16) -> Self {
        Self::with_url(postgres_url(postgres_port)).await
    }

    /// Build the gateway against an isolated test database.
    pub async fn with_url(url: String) -> Self {
        let settings = PostgresSettings {
            ssl_mode: SslMode::Disable,
            max_connections: 48,
            ..PostgresSettings::new(Secret::new(url))
        };
        let mut connected = settings.connect().await;
        for _ in 0..100 {
            if connected.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
            connected = settings.connect().await;
        }
        let db = connected.unwrap();
        let store_dir = TempDir::new();
        let store =
            ObjectStoreFileStore::local(store_dir.path(), Duration::from_secs(3_600)).unwrap();
        let spill = store.object_store();
        let tables = SchemaTables {
            files: files_table("files").unwrap(),
            batches: batches_table("batches").unwrap(),
        };
        migrations::apply(&db, &tables).await.unwrap();
        let file_catalog =
            PostgresFileCatalog::new(db.clone(), tables.files, 1 << 34, store.identity())
                .await
                .unwrap();
        let files = DefaultFileService::new(
            file_catalog,
            store,
            OpensslRandom,
            FileServiceConfig::default(),
        )
        .unwrap();
        let keys = TempDir::new();
        let key = keys.path().join("sealing.key");
        std::fs::write(
            &key,
            format!("{}\n", random_token(&OpensslRandom).unwrap().repeat(2)),
        )
        .unwrap();
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        let sealing: SealingSettings = serde_json::from_value(serde_json::json!({
            "symmetric": {"active_key": "k1", "keys": [{"id": "k1", "file": key}]},
        }))
        .unwrap();
        Self {
            pool: db.pool().clone(),
            db,
            files,
            sealer: sealing.build().unwrap(),
            spill,
            store_dir,
            owner: StateOwner::from_trusted_parts(TENANT, "issuer", "alice").unwrap(),
            tables: AtomicU64::new(0),
            _keys: keys,
        }
    }

    /// A scenario with its own batches table and result route. Its tables
    /// are migrated as a pair whose files table it leaves unused: every
    /// scenario keeps its files in the gateway's.
    pub async fn scenario(&self, name: &str, transport: &Transport) -> Scenario<'_> {
        let n = self.tables.fetch_add(1, Ordering::Relaxed);
        let tables = SchemaTables {
            files: files_table(&format!("files_{name}_{n}")).unwrap(),
            batches: batches_table(&format!("batches_{name}_{n}")).unwrap(),
        };
        migrations::apply(&self.db, &tables).await.unwrap();
        let batches = PostgresBatchCatalog::new(self.db.clone(), tables.batches.clone());
        let catalog = PostgresWorkerCatalog::new(self.db.clone(), tables.batches);
        let service = DefaultBatchService::new(
            batches.clone(),
            self.files.clone(),
            OpensslRandom,
            self.sealer.clone(),
            BatchServiceConfig {
                endpoints: EndpointAllowlist::new([TRANSCRIPTIONS]).unwrap(),
                completion_window: CompletionWindowBounds::new(
                    Duration::from_secs(1),
                    Duration::from_secs(86_400),
                )
                .unwrap(),
            },
        );
        let config = serde_json::json!({
            "claim_interval_ms": 200,
            "lease_ttl_ms": 4000,
            "lease_renew_interval_ms": 500,
            "poll_interval_ms": 200,
            "retry_backoff_ms": 200,
            "max_retry_backoff_ms": 1000,
            "results": {"receive_wait_ms": 200, "spill_prefix": format!("spill-{name}")},
            "routing": {"models": {MODEL: {"queue": REQUEST_QUEUE, "inference_objective": OBJECTIVE}}},
            "transport": transport.config(&format!("results-{name}-{n}")),
        });
        Scenario {
            gateway: self,
            name: name.to_owned(),
            batches,
            catalog,
            service,
            config,
            compat: Compat::Native,
        }
    }

    /// The bytes of file `id`.
    pub async fn read_file(&self, id: &FileId) -> Vec<u8> {
        let mut download = self.files.content(&self.owner, id).await.unwrap();
        let mut bytes = Vec::new();
        while let Some(chunk) = download.content.next().await {
            bytes.extend_from_slice(&chunk.unwrap());
        }
        bytes
    }

    /// The parsed lines of output or error file `id`.
    pub async fn read_lines(&self, id: &FileId) -> Vec<OutputLine> {
        let bytes = self.read_file(id).await;
        let text = String::from_utf8(bytes).unwrap();
        assert!(text.ends_with('\n'), "{text}");
        text.lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }
}

/// One line of an output or error file.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutputLine {
    pub id: String,
    pub custom_id: String,
    pub response: Option<OutputResponse>,
    pub error: Option<OutputError>,
}

/// The response of an output line.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutputResponse {
    pub status_code: u16,
    pub request_id: String,
    pub body: Box<RawValue>,
}

/// The error of an error line.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutputError {
    pub code: String,
    pub message: String,
}

/// Batches, workers and a result route isolated from other scenarios.
pub struct Scenario<'a> {
    pub gateway: &'a Gateway,
    pub name: String,
    pub batches: PostgresBatchCatalog,
    pub catalog: PostgresWorkerCatalog,
    pub service: DefaultBatchService<PostgresBatchCatalog, Files>,
    pub config: serde_json::Value,
    /// The compat mode the worker's configuration is resolved for.
    pub compat: Compat,
}

/// A worker running in a task.
pub struct RunningWorker {
    pub registry: prometheus::Registry,
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

impl RunningWorker {
    /// The sum over the series of family `name` whose labels include
    /// `labels`: counter and gauge values, histogram sample counts.
    pub fn value(&self, name: &str, labels: &[(&str, &str)]) -> f64 {
        metric_value(&self.registry, name, labels)
    }

    /// [`Self::value`] of a `batch_gateway_worker_<name>_total` counter.
    pub fn count(&self, name: &str) -> u64 {
        self.value(&format!("batch_gateway_worker_{name}_total"), &[]) as u64
    }

    /// Batches that reached terminal `status` under this worker.
    pub fn terminal(&self, status: &str) -> u64 {
        self.value("batch_job_e2e_latency_seconds", &[("status", status)]) as u64
    }

    /// Shut down and wait for the worker to finish.
    pub async fn stop(self) {
        let _ = self.stop.send(());
        self.task.await.unwrap();
    }

    /// Abort the worker as a crash would: no release, no cleanup.
    pub async fn kill(self) {
        self.task.abort();
        assert!(self.task.await.unwrap_err().is_cancelled());
    }
}

impl Scenario<'_> {
    /// Start a worker with the scenario's configuration.
    pub async fn worker(&self) -> RunningWorker {
        self.worker_with(|_| {}).await
    }

    /// Route every model to a queue no inference worker polls, so the test
    /// answers requests itself; returns the queue name.
    pub fn park(&mut self) -> String {
        let queue = format!("parked-{}", self.result_queue());
        self.config["routing"]["models"][MODEL]["queue"] = queue.clone().into();
        queue
    }

    /// The scenario's result route.
    pub fn result_queue(&self) -> String {
        self.config["transport"]["result_queue"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    /// Start a worker with the scenario's configuration over dependencies
    /// adjusted by `adjust`, which runs again on every start attempt.
    pub async fn worker_with(&self, adjust: impl Fn(&mut WorkerDeps)) -> RunningWorker {
        self.start_worker(
            adjust,
            #[cfg(feature = "failpoints")]
            Default::default(),
        )
        .await
    }

    #[cfg(feature = "failpoints")]
    pub async fn worker_with_failpoints(
        &self,
        failpoints: batch_gateway_core::failpoints::Failpoints,
    ) -> RunningWorker {
        self.start_worker(|_| {}, failpoints).await
    }

    async fn start_worker(
        &self,
        adjust: impl Fn(&mut WorkerDeps),
        #[cfg(feature = "failpoints")] failpoints: batch_gateway_core::failpoints::Failpoints,
    ) -> RunningWorker {
        let config: WorkerConfig = serde_json::from_value(self.config.clone()).unwrap();
        let worker = config.validate(self.compat).unwrap();
        let registry = prometheus::Registry::new();
        let metrics = WorkerMetrics::new(&registry).unwrap();
        let deps = async || {
            let signals = BatchSignals::new();
            let signal_source: Option<Box<dyn SignalSource>> =
                if worker.options().batch_notifications {
                    Some(Box::new(
                        BatchListener::start(&self.gateway.pool.connect_options(), signals.clone())
                            .await,
                    ))
                } else {
                    None
                };
            let mut deps = WorkerDeps {
                ownership: Box::new(self.catalog.clone()),
                ledger: Box::new(self.catalog.clone()),
                files: Box::new(self.gateway.files.clone()),
                sealer: self.gateway.sealer.clone(),
                pass_through_headers: HeaderAllowlist::new(["X-Batch-Pass"]).unwrap(),
                spill_store: Arc::clone(&self.gateway.spill),
                files_bucket: None,
                metrics: metrics.clone(),
                signals,
                signal_source,
            };
            adjust(&mut deps);
            deps
        };
        let mut attempts = 0;
        let worker = loop {
            match Worker::start(&worker, deps().await).await {
                Err(WorkerError::Transport(TransportError::Sql(
                    OpenError::SchemaMissing | OpenError::SchemaBehind { .. },
                ))) if attempts < 100 && matches!(config.transport, TransportConfig::Sql(_)) => {
                    attempts += 1;
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                other => break other.unwrap(),
            }
        };
        let (stop, stopped) = oneshot::channel();
        #[cfg(feature = "failpoints")]
        let worker = worker.with_failpoints(failpoints);
        let task = tokio::spawn(worker.run(async move {
            let _ = stopped.await;
        }));
        RunningWorker {
            registry,
            stop,
            task,
        }
    }

    /// Upload `lines` as an input file.
    pub async fn upload(&self, lines: &str) -> FileId {
        let mut session = self
            .gateway
            .files
            .begin_upload(&self.gateway.owner, "input.jsonl".to_owned(), None)
            .await
            .unwrap();
        session
            .write_chunk(Bytes::copy_from_slice(lines.as_bytes()))
            .await
            .unwrap();
        session
            .finish(FileUploadMetadata {
                purpose: UploadPurpose::Batch,
                expires_after: None,
            })
            .await
            .unwrap()
            .id
    }

    /// Create a batch over an input file of `lines`.
    pub async fn create(
        &self,
        lines: &str,
        window: &str,
        headers: PassThroughHeaders,
    ) -> BatchInfo {
        self.create_traced(lines, window, headers, None).await
    }

    /// Create a batch over an input file of `lines` under trace context
    /// `trace`.
    pub async fn create_traced(
        &self,
        lines: &str,
        window: &str,
        headers: PassThroughHeaders,
        trace: Option<TraceContext>,
    ) -> BatchInfo {
        self.create_on("/v1/chat/completions", lines, window, headers, trace)
            .await
    }

    /// Create a batch for `endpoint` over an input file of `lines`.
    pub async fn create_on(
        &self,
        endpoint: &str,
        lines: &str,
        window: &str,
        headers: PassThroughHeaders,
        trace: Option<TraceContext>,
    ) -> BatchInfo {
        let input = self.upload(lines).await;
        self.service
            .create(
                &self.gateway.owner,
                CreateBatchRequest {
                    input_file_id: Some(input.to_string()),
                    endpoint: Some(endpoint.to_owned()),
                    completion_window: Some(window.to_owned()),
                    metadata: None,
                    output_expires_after: None,
                },
                headers,
                trace,
            )
            .await
            .unwrap()
    }

    pub async fn get(&self, id: &BatchId) -> BatchInfo {
        self.service
            .retrieve(&self.gateway.owner, id)
            .await
            .unwrap()
    }

    /// Wait until batch `id` is terminal; panics after `limit`.
    pub async fn terminal(&self, id: &BatchId, limit: Duration) -> BatchInfo {
        self.until(id, limit, |batch| {
            matches!(
                batch.status,
                BatchStatus::Completed
                    | BatchStatus::Failed
                    | BatchStatus::Expired
                    | BatchStatus::Cancelled
            )
        })
        .await
    }

    /// Wait until batch `id` satisfies `done`; panics after `limit`.
    pub async fn until(
        &self,
        id: &BatchId,
        limit: Duration,
        done: impl Fn(&BatchInfo) -> bool,
    ) -> BatchInfo {
        let deadline = tokio::time::Instant::now() + limit;
        loop {
            let batch = self.get(id).await;
            if done(&batch) {
                return batch;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "{}: batch {id} stuck: {batch:?}",
                self.name
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Ledger lines of batch `id` in `state`.
    pub async fn lines_in(&self, id: &BatchId, state: &str) -> i64 {
        sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT count(*) FROM {}_req WHERE batch_id = $1 AND state = $2",
            self.batches.table()
        )))
        .bind(id.as_str())
        .bind(state)
        .fetch_one(&self.gateway.pool)
        .await
        .unwrap()
    }

    /// `(epoch, worker_id, pass_through_headers IS NULL)` of batch `id`.
    pub async fn ownership(&self, id: &BatchId) -> (i64, Option<String>, bool) {
        sqlx::query_as(AssertSqlSafe(format!(
            "SELECT epoch, worker_id, pass_through_headers IS NULL FROM {} WHERE id = $1",
            self.batches.table()
        )))
        .bind(id.as_str())
        .fetch_one(&self.gateway.pool)
        .await
        .unwrap()
    }

    /// The takeover count of batch `id`.
    pub async fn takeovers(&self, id: &BatchId) -> i64 {
        sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT takeovers FROM {} WHERE id = $1",
            self.batches.table()
        )))
        .bind(id.as_str())
        .fetch_one(&self.gateway.pool)
        .await
        .unwrap()
    }

    /// Set columns of batch `id` directly.
    pub async fn set(&self, id: &BatchId, assignments: &str) {
        sqlx::query(AssertSqlSafe(format!(
            "UPDATE {} SET {assignments} WHERE id = $1",
            self.batches.table()
        )))
        .bind(id.as_str())
        .execute(&self.gateway.pool)
        .await
        .unwrap();
    }
}

/// A chat request body for the served model.
pub fn chat(content: &str, max_tokens: u32) -> String {
    chat_for(MODEL, content, max_tokens)
}

/// A chat request body for `model`, with uneven spacing and escapes the
/// worker must keep byte for byte.
pub fn chat_for(model: &str, content: &str, max_tokens: u32) -> String {
    format!(
        r#"{{ "model": "{model}",  "messages": [{{"role":"user", "content":"{content} é é"}}],
   "max_tokens": {max_tokens}, "min_tokens":{max_tokens}, "ignore_eos": true }}"#
    )
    .replace('\n', " ")
}

/// An input line for `body`.
pub fn line(custom_id: &str, body: &str) -> String {
    format!(
        r#"{{"custom_id": "{custom_id}", "method": "POST", "url": "/v1/chat/completions", "body": {body}}}"#
    )
}

/// The JSON text on one line, as output files carry response bodies.
pub fn one_line(bytes: &[u8]) -> String {
    String::from_utf8(bytes.to_vec())
        .unwrap()
        .trim()
        .replace(['\n', '\r'], " ")
}

/// The sum over the series of family `name` in `registry` whose labels
/// include `labels`: counter and gauge values, histogram sample counts.
pub fn metric_value(registry: &prometheus::Registry, name: &str, labels: &[(&str, &str)]) -> f64 {
    let mut total = 0.0;
    for family in registry
        .gather()
        .iter()
        .filter(|family| family.name() == name)
    {
        let kind = family.get_field_type();
        for metric in family.get_metric() {
            let matches = labels.iter().all(|(key, value)| {
                metric
                    .get_label()
                    .iter()
                    .any(|pair| pair.name() == *key && pair.value() == *value)
            });
            if matches {
                total += match kind {
                    prometheus::proto::MetricType::HISTOGRAM => {
                        metric.get_histogram().get_sample_count() as f64
                    }
                    prometheus::proto::MetricType::GAUGE => metric.get_gauge().get_value(),
                    _ => metric.get_counter().get_value(),
                };
            }
        }
    }
    total
}

/// Poll `check` until it holds; panics after a minute.
pub async fn wait_for(what: &str, mut check: impl AsyncFnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while !check().await {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
