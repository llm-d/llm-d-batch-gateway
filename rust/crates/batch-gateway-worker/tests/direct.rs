//! Direct HTTP over real PostgreSQL, with no Redis or llm-d-async process.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    reason = "test fixtures fail loudly"
)]
mod common;
use axum::{
    Router,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::post,
};
use batch_gateway_core::{
    batches::{
        headers::{HeaderAllowlist, PassThroughHeaders},
        model::BatchStatus,
        service::BatchService as _,
    },
    ids::{OpensslRandom, random_token},
};
use common::{Gateway, Scenario, Transport, chat, line};
use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::AssertSqlSafe;
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::task::JoinHandle;
const WAIT: Duration = Duration::from_secs(30);

#[derive(Clone, Deserialize)]
struct Case {
    name: String,
    statuses: Vec<u16>,
    #[serde(default)]
    dropped: String,
    #[serde(default)]
    retry_after: String,
    calls: usize,
    #[serde(rename = "final")]
    final_status: u16,
    capacity: bool,
}
struct Script {
    case: Case,
    delay: Duration,
    body: String,
    calls: AtomicUsize,
    active: AtomicUsize,
    peak: AtomicUsize,
    headers: Mutex<Vec<HeaderMap>>,
}
struct Mock {
    url: String,
    state: Arc<Script>,
    task: JoinHandle<()>,
}
impl Drop for Mock {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl Mock {
    async fn new(case: Case, delay: Duration, body: String) -> Self {
        let state = Arc::new(Script {
            case,
            delay,
            body,
            calls: AtomicUsize::new(0),
            active: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            headers: Mutex::new(Vec::new()),
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/prefix", listener.local_addr().unwrap());
        let app = Router::new()
            .route("/prefix/v1/chat/completions", post(reply))
            .route("/prefix/other/v1/chat/completions", post(reply))
            .with_state(Arc::clone(&state));
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self { url, state, task }
    }
    fn calls(&self) -> usize {
        self.state.calls.load(Ordering::SeqCst)
    }
}
async fn reply(
    State(s): State<Arc<Script>>,
    headers: HeaderMap,
    _: axum::body::Bytes,
) -> impl IntoResponse {
    let n = s.calls.fetch_add(1, Ordering::SeqCst);
    s.headers.lock().unwrap().push(headers);
    let active = s.active.fetch_add(1, Ordering::SeqCst) + 1;
    s.peak.fetch_max(active, Ordering::SeqCst);
    tokio::time::sleep(s.delay).await;
    s.active.fetch_sub(1, Ordering::SeqCst);
    let status = s.case.statuses[n.min(s.case.statuses.len() - 1)];
    (
        StatusCode::from_u16(status).unwrap(),
        [
            ("x-llm-d-request-dropped-reason", s.case.dropped.clone()),
            ("retry-after", s.case.retry_after.clone()),
        ],
        s.body.clone(),
    )
}
fn success() -> Case {
    Case {
        name: "success".into(),
        statuses: vec![200],
        dropped: String::new(),
        retry_after: String::new(),
        calls: 1,
        final_status: 200,
        capacity: false,
    }
}
fn response() -> String {
    json!({"choices":[{"message":{"content":"done"}}],"usage":{"prompt_tokens":7,"completion_tokens":3,"total_tokens":10}}).to_string()
}
async fn gateway() -> (
    Gateway,
    Option<testcontainers::ContainerAsync<testcontainers::GenericImage>>,
) {
    let (container, port) = match std::env::var("BATCH_GATEWAY_TEST_POSTGRES_PORT") {
        Ok(port) => (None, port.parse::<u16>().unwrap()),
        Err(_) => {
            let (c, p) = common::start_postgres().await;
            (Some(c), p)
        }
    };
    let root = format!("postgres://postgres:postgres@127.0.0.1:{port}");
    let admin = sqlx::PgPool::connect(&format!("{root}/postgres"))
        .await
        .unwrap();
    let name = format!("test_direct_{}", random_token(&OpensslRandom).unwrap());
    sqlx::raw_sql(AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&admin)
        .await
        .unwrap();
    admin.close().await;
    (Gateway::with_url(format!("{root}/{name}")).await, container)
}
async fn scenario<'a>(gateway: &'a Gateway, name: &str, mock: &Mock) -> Scenario<'a> {
    // Port 1 deliberately has no broker: worker startup must never connect to it.
    let mut scenario = gateway.scenario(name, &Transport::Redis { port: 1 }).await;
    scenario.config["routing"] = json!({"default_route":{"destination":"inference"}});
    scenario.config["transport"] = json!({"kind":"direct","endpoints":{"inference":{"url":mock.url,
        "api_key":"test-key","max_retries":2,"initial_backoff_ms":1,"max_backoff_ms":5}}});
    scenario
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shared_go_http_vectors_complete_through_the_durable_worker() {
    let (gateway, _container) = gateway().await;
    let vectors: Value =
        serde_json::from_str(include_str!("../testdata/direct-dispatch.json")).unwrap();
    for vector in vectors["http"].as_array().unwrap() {
        let case: Case = serde_json::from_value(vector.clone()).unwrap();
        let mock = Mock::new(case.clone(), Duration::ZERO, response()).await;
        let mut s = scenario(&gateway, &case.name, &mock).await;
        s.config["results"]["spill_threshold_bytes"] = json!(1);
        let worker = s
            .worker_with(|deps| {
                deps.pass_through_headers = HeaderAllowlist::new(["authorization"]).unwrap();
            })
            .await;
        let mut forwarded = PassThroughHeaders::default();
        forwarded
            .insert("authorization", "Bearer overridden-by-configured-key")
            .unwrap();
        let batch = s
            .create(&line("one", &chat("hello", 1)), "1h", forwarded)
            .await;
        let done = s.terminal(&batch.id, WAIT).await;
        assert_eq!(mock.calls(), case.calls, "{}", case.name);
        let ttl = case.dropped == "rejected-ttl-expired";
        assert_eq!(
            done.status,
            if ttl {
                BatchStatus::Expired
            } else {
                BatchStatus::Completed
            },
            "{}",
            case.name
        );
        let output = done
            .output_file_id
            .as_ref()
            .or(done.error_file_id.as_ref())
            .unwrap();
        let lines = gateway.read_lines(output).await;
        assert_eq!(lines.len(), 1);
        if ttl {
            assert_eq!(lines[0].error.as_ref().unwrap().code, "batch_expired");
        } else {
            assert_eq!(
                lines[0].response.as_ref().unwrap().status_code,
                case.final_status
            );
        }
        if case.final_status == 200 {
            assert_eq!(done.usage.as_ref().unwrap().total_tokens, 10);
        }
        for headers in mock.state.headers.lock().unwrap().iter() {
            assert_eq!(headers["authorization"], "Bearer test-key");
            assert!(headers.contains_key("x-request-id"));
        }
        let expected = if case.capacity { 5.0 } else { 10.0 };
        assert_eq!(
            worker.value(
                "batch_processor_aimd_concurrency_limit",
                &[("endpoint", "inference")]
            ),
            expected,
            "{}",
            case.name
        );
        worker.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn go_limit_scopes_hold_across_batches_and_equivalent_destinations() {
    let (gateway, _container) = gateway().await;
    for (global, batches, expected) in [(1, 1, 1), (1, 2, 2), (3, 2, 2)] {
        let mock = Mock::new(success(), Duration::from_millis(100), response()).await;
        let mut s = scenario(&gateway, &format!("limits_{global}_{batches}"), &mock).await;
        s.config["transport"]["global_concurrency"] = json!(global);
        s.config["transport"]["per_endpoint_concurrency"] = json!(global.min(2));
        s.config["transport"]["aimd"] = json!({"enabled":false});
        s.config["transport"]["endpoints"]["alias"] =
            s.config["transport"]["endpoints"]["inference"].clone();
        if global == 1 && batches == 2 {
            // Independent destinations let the two batch-local global limits run
            // concurrently without exceeding either shared endpoint limit.
            s.config["transport"]["endpoints"]["alias"]["url"] =
                json!(format!("{}/other", mock.url));
        }
        s.config["routing"] = json!({"models":{common::MODEL:{"destination":"inference"},"other":{"destination":"alias"}}});
        let a = (0..8)
            .map(|i| line(&format!("a{i}"), &chat("a", 1)))
            .collect::<Vec<_>>()
            .join("\n");
        let b = (0..8)
            .map(|i| line(&format!("b{i}"), &common::chat_for("other", "b", 1)))
            .collect::<Vec<_>>()
            .join("\n");
        let a = s.create(&a, "1h", PassThroughHeaders::default()).await;
        let b = if batches == 2 {
            Some(s.create(&b, "1h", PassThroughHeaders::default()).await)
        } else {
            None
        };
        let worker = s.worker().await;
        assert_eq!(s.terminal(&a.id, WAIT).await.request_counts.completed, 8);
        if let Some(b) = b {
            assert_eq!(s.terminal(&b.id, WAIT).await.request_counts.completed, 8);
        }
        assert_eq!(mock.state.peak.load(Ordering::SeqCst), expected);
        worker.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancellation_deadline_and_shutdown_interrupt_http() {
    let (gateway, _container) = gateway().await;
    for mode in ["cancel", "deadline", "shutdown"] {
        let mock = Mock::new(success(), Duration::from_secs(60), response()).await;
        let s = scenario(&gateway, mode, &mock).await;
        let worker = s.worker().await;
        let batch = s
            .create(
                &line("blocked", &chat("wait", 1)),
                if mode == "deadline" { "1s" } else { "1h" },
                PassThroughHeaders::default(),
            )
            .await;
        tokio::time::timeout(WAIT, async {
            while mock.calls() == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        if mode == "shutdown" {
            tokio::time::timeout(Duration::from_secs(3), worker.stop())
                .await
                .unwrap();
            assert_eq!(s.lines_in(&batch.id, "assigned").await, 1);
            continue;
        }
        if mode == "cancel" {
            s.service.cancel(&gateway.owner, &batch.id).await.unwrap();
        }
        let done = s.terminal(&batch.id, Duration::from_secs(5)).await;
        assert_eq!(
            done.status,
            if mode == "cancel" {
                BatchStatus::Cancelled
            } else {
                BatchStatus::Expired
            }
        );
        assert_eq!(mock.calls(), 1);
        worker.stop().await;
    }
}

#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn response_checkpoint_faults_recover_without_duplicate_output() {
    use batch_gateway_core::failpoints::Failpoints;
    let (gateway, _container) = gateway().await;
    for (crash, committed) in [(false, false), (true, false), (true, true)] {
        let mock = Mock::new(success(), Duration::ZERO, response()).await;
        let s = scenario(&gateway, &format!("recovery_{crash}_{committed}"), &mock).await;
        let mut points = Failpoints::default();
        let mut gate = points.pause(if committed {
            "worker/direct-after-checkpoint"
        } else {
            "worker/direct-after-response"
        });
        let worker = s.worker_with_failpoints(points).await;
        let batch = s
            .create(
                &line("recover", &chat("hello", 1)),
                "1h",
                PassThroughHeaders::default(),
            )
            .await;
        tokio::time::timeout(WAIT, gate.reached())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            s.lines_in(&batch.id, "assigned").await,
            i64::from(!committed)
        );
        assert_eq!(s.lines_in(&batch.id, "done").await, i64::from(committed));
        assert_eq!(s.lines_in(&batch.id, "enqueued").await, 0);
        let worker = if crash {
            worker.kill().await;
            drop(gate);
            s.worker().await
        } else {
            gate.fail();
            worker
        };
        let done = s.terminal(&batch.id, WAIT).await;
        assert_eq!(done.request_counts.completed, 1);
        assert_eq!(done.usage.unwrap().total_tokens, 10);
        let output = gateway
            .read_lines(done.output_file_id.as_ref().unwrap())
            .await;
        assert_eq!(output.len(), 1);
        assert_eq!(output[0].custom_id, "recover");
        assert_eq!(mock.calls(), if crash && !committed { 2 } else { 1 });
        worker.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn checkpoint_database_retry_does_not_repeat_http() {
    let (gateway, _container) = gateway().await;
    let mock = Mock::new(success(), Duration::ZERO, response()).await;
    let s = scenario(&gateway, "dbretry", &mock).await;
    let table = s.batches.table();
    sqlx::raw_sql(AssertSqlSafe(format!("CREATE SEQUENCE once_only; CREATE FUNCTION fail_once() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.state='done' AND nextval('once_only')=1 THEN RAISE EXCEPTION 'injected retry' USING ERRCODE='40001'; END IF; RETURN NEW; END; $$; CREATE TRIGGER fail_once BEFORE UPDATE ON {table}_req FOR EACH ROW EXECUTE FUNCTION fail_once()"))).execute(&gateway.pool).await.unwrap();
    let worker = s.worker().await;
    let batch = s
        .create(
            &line("dbretry", &chat("hello", 1)),
            "1h",
            PassThroughHeaders::default(),
        )
        .await;
    assert_eq!(
        s.terminal(&batch.id, WAIT).await.request_counts.completed,
        1
    );
    assert_eq!(mock.calls(), 1);
    worker.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invalid_responses_timeouts_and_unrouted_models_are_line_errors() {
    let (gateway, _container) = gateway().await;
    for (name, body, delay, expected_calls, code) in [
        ("malformed", "[]", Duration::ZERO, 1, "PARSE_ERROR"),
        ("oversized", "{} ", Duration::ZERO, 1, "PARSE_ERROR"),
        ("timeout", "{}", Duration::from_secs(5), 3, "SERVER_ERROR"),
        ("unrouted", "{}", Duration::ZERO, 0, "model_not_found"),
    ] {
        let mock = Mock::new(success(), delay, body.into()).await;
        let mut s = scenario(&gateway, name, &mock).await;
        if name == "oversized" {
            s.config["transport"]["endpoints"]["inference"]["max_response_bytes"] = json!(2);
        }
        if name == "timeout" {
            s.config["transport"]["endpoints"]["inference"]["timeout_ms"] = json!(25);
        }
        if name == "unrouted" {
            s.config["routing"] = json!({"models":{"other":{"destination":"inference"}}});
        }
        let worker = s.worker().await;
        let batch = s
            .create(
                &line(name, &chat("hello", 1)),
                "1h",
                PassThroughHeaders::default(),
            )
            .await;
        let done = s.terminal(&batch.id, WAIT).await;
        let lines = gateway
            .read_lines(done.error_file_id.as_ref().unwrap())
            .await;
        assert_eq!(lines.len(), 1, "{name}");
        assert_eq!(lines[0].error.as_ref().unwrap().code, code, "{name}");
        assert_eq!(mock.calls(), expected_calls, "{name}");
        assert_eq!(
            worker.value(
                "batch_processor_aimd_concurrency_limit",
                &[("endpoint", "inference")]
            ),
            10.0,
            "{name}"
        );
        worker.stop().await;
    }
}
