//! Trace context on dispatch: what a batch's stored context becomes on the
//! queued llm-d-async messages, read back from the real Redis sorted set and
//! the real SQL request table, with spans exported and without.
//!
//! Requests go to a parked queue no inference worker polls, so every
//! message stays queued for the test to read.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    reason = "test helpers outside #[test] functions fail loudly"
)]

mod common;

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use batch_gateway_core::{
    batches::{headers::PassThroughHeaders, model::BatchId},
    compat::Compat,
    trace_context::TraceContext,
};
use common::{
    Gateway, OBJECTIVE, Scenario, TENANT, TRACEPARENT, TRACESTATE, Transport, chat, line,
};
use opentelemetry::{
    Context,
    trace::{SpanId, TracerProvider as _},
};
use opentelemetry_sdk::{
    error::OTelSdkResult,
    trace::{Sampler, SdkTracerProvider, Span, SpanData, SpanProcessor},
};
use redis::AsyncCommands as _;
use sqlx::PgPool;
use testcontainers::{ContainerAsync, GenericImage};
use tracing_subscriber::layer::SubscriberExt as _;

const WAIT: Duration = Duration::from_secs(60);
const TRACE_ID: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
const PARENT_ID: &str = "00f067aa0ba902b7";

/// The llm-d-async worker's migrations, as it embeds them.
const MIGRATIONS: [(i32, &str, &str); 2] = [
    (
        1,
        "initial_schema",
        include_str!("../../llm-d-async-producer/tests/fixtures/0001_initial_schema.sql"),
    ),
    (
        2,
        "result_claims",
        include_str!("../../llm-d-async-producer/tests/fixtures/0002_result_claims.sql"),
    ),
];

/// Postgres, Redis and the gateway services over them.
struct Stack {
    _containers: [ContainerAsync<GenericImage>; 2],
    postgres_port: u16,
    redis_port: u16,
    gateway: Gateway,
}

async fn stack() -> Stack {
    let ((postgres, postgres_port), (redis, redis_port)) =
        tokio::join!(common::start_postgres(), common::start_redis());
    let gateway = Gateway::new(postgres_port).await;
    Stack {
        _containers: [postgres, redis],
        postgres_port,
        redis_port,
        gateway,
    }
}

/// Apply the llm-d-async SQL schema the way its worker does.
async fn migrate(pool: &PgPool) {
    let mut tx = pool.begin().await.unwrap();
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS async_schema_migrations (
            version    INTEGER PRIMARY KEY,
            name       TEXT NOT NULL,
            applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )",
    )
    .execute(&mut *tx)
    .await
    .unwrap();
    for (version, name, sql) in MIGRATIONS {
        sqlx::raw_sql(sql).execute(&mut *tx).await.unwrap();
        sqlx::query("INSERT INTO async_schema_migrations (version, name) VALUES ($1, $2)")
            .bind(version)
            .bind(name)
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();
}

/// Three request lines for batch `tag`.
fn input(tag: &str) -> String {
    (0..3)
        .map(|n| line(&format!("{tag}-{n}"), &chat(&format!("{tag} {n}"), 4)) + "\n")
        .collect()
}

/// Pass-through headers with forged trace and routing values, which the
/// worker must replace.
fn forged() -> PassThroughHeaders {
    let mut headers = PassThroughHeaders::default();
    headers.insert("X-Batch-Pass", "kept").unwrap();
    headers
        .insert(
            "traceparent",
            "00-11111111111111111111111111111111-2222222222222222-01",
        )
        .unwrap();
    headers.insert("tracestate", "forged=1").unwrap();
    headers.insert("baggage", "user=forged").unwrap();
    headers
        .insert("x-llm-d-inference-fairness-id", "forged")
        .unwrap();
    headers
}

/// The `data` of every message queued on `queue` in the Redis sorted set,
/// once there are `count`.
async fn redis_messages(port: u16, queue: &str, count: usize) -> Vec<serde_json::Value> {
    let client = redis::Client::open(format!("redis://127.0.0.1:{port}/0")).unwrap();
    let mut conn = client.get_multiplexed_async_connection().await.unwrap();
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let members: Vec<String> = conn.zrange(queue, 0, -1).await.unwrap();
        if members.len() >= count {
            return members
                .iter()
                .map(|member| {
                    let envelope: serde_json::Value = serde_json::from_str(member).unwrap();
                    envelope["data"].clone()
                })
                .collect();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{} of {count} messages queued",
            members.len()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// The `data` of every message queued on `queue` in the SQL request table,
/// once there are `count`.
async fn sql_messages(pool: &PgPool, queue: &str, count: usize) -> Vec<serde_json::Value> {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let envelopes: Vec<String> =
            sqlx::query_scalar("SELECT envelope FROM async_requests WHERE queue = $1 ORDER BY id")
                .bind(queue)
                .fetch_all(pool)
                .await
                .unwrap();
        if envelopes.len() >= count {
            return envelopes
                .iter()
                .map(|envelope| {
                    let envelope: serde_json::Value = serde_json::from_str(envelope).unwrap();
                    envelope["data"].clone()
                })
                .collect();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{} of {count} messages queued",
            envelopes.len()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// The string map at `field` of message `data`, empty when absent.
fn fields(data: &serde_json::Value, field: &str) -> BTreeMap<String, String> {
    match data.get(field) {
        Some(value) => serde_json::from_value(value.clone()).unwrap(),
        None => BTreeMap::new(),
    }
}

/// The messages among `messages` with a request id in `ids`.
fn of_batch<'a>(messages: &'a [serde_json::Value], ids: &[String]) -> Vec<&'a serde_json::Value> {
    messages
        .iter()
        .filter(|data| ids.iter().any(|id| data["id"] == id.as_str()))
        .collect()
}

/// Request ids of batch `id`'s lines.
async fn request_ids(scenario: &Scenario<'_>, id: &BatchId) -> Vec<String> {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT request_id FROM {}_req WHERE batch_id = $1 ORDER BY ordinal",
        scenario.batches.table()
    )))
    .bind(id.as_str())
    .fetch_all(&scenario.gateway.pool)
    .await
    .unwrap()
}

/// The stored `(traceparent, tracestate)` of batch `id`.
async fn stored(scenario: &Scenario<'_>, id: &BatchId) -> (Option<String>, Option<String>) {
    sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT traceparent, tracestate FROM {} WHERE id = $1",
        scenario.batches.table()
    )))
    .bind(id.as_str())
    .fetch_one(&scenario.gateway.pool)
    .await
    .unwrap()
}

/// The `metadata` every message carries: the tenant, for the quota gate.
fn tenant_metadata() -> BTreeMap<String, String> {
    BTreeMap::from([("userid".to_owned(), TENANT.to_owned())])
}

/// Check the messages of a traced and an untraced batch when spans are not
/// exported: the traced batch's lines carry its stored context verbatim in
/// both `metadata` and `headers`, the untraced batch's lines carry none,
/// and no forged trace or routing value survives.
fn assert_export_off(traced: &[&serde_json::Value], untraced: &[&serde_json::Value]) {
    assert_eq!(traced.len(), 3);
    assert_eq!(untraced.len(), 3);
    let trace = BTreeMap::from([
        ("traceparent".to_owned(), TRACEPARENT.to_owned()),
        ("tracestate".to_owned(), TRACESTATE.to_owned()),
    ]);
    let mut metadata = trace.clone();
    metadata.extend(tenant_metadata());
    for data in traced {
        assert_eq!(fields(data, "metadata"), metadata, "{data}");
        let mut expected = trace.clone();
        expected.extend([
            ("x-batch-pass".to_owned(), "kept".to_owned()),
            (
                "x-llm-d-inference-objective".to_owned(),
                OBJECTIVE.to_owned(),
            ),
            (
                "x-llm-d-inference-fairness-id".to_owned(),
                TENANT.to_owned(),
            ),
        ]);
        assert_eq!(fields(data, "headers"), expected, "{data}");
    }
    for data in untraced {
        assert_eq!(fields(data, "metadata"), tenant_metadata(), "{data}");
        assert_eq!(
            fields(data, "headers"),
            BTreeMap::from([
                ("x-batch-pass".to_owned(), "kept".to_owned()),
                (
                    "x-llm-d-inference-objective".to_owned(),
                    OBJECTIVE.to_owned()
                ),
                (
                    "x-llm-d-inference-fairness-id".to_owned(),
                    TENANT.to_owned()
                ),
            ]),
            "{data}"
        );
    }
}

/// Create a traced and an untraced batch with forged headers in
/// `scenario`; returns their ids.
async fn create_pair(scenario: &Scenario<'_>) -> (BatchId, BatchId) {
    let trace = TraceContext::from_stored(TRACEPARENT, Some(TRACESTATE)).unwrap();
    let traced = scenario
        .create_traced(&input("traced"), "24h", forged(), Some(trace))
        .await;
    let untraced = scenario.create(&input("untraced"), "24h", forged()).await;
    assert_eq!(
        stored(scenario, &traced.id).await,
        (Some(TRACEPARENT.to_owned()), Some(TRACESTATE.to_owned()))
    );
    assert_eq!(stored(scenario, &untraced.id).await, (None, None));
    (traced.id, untraced.id)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn redis_messages_carry_the_stored_context_without_export() {
    let stack = stack().await;
    let transport = Transport::Redis {
        port: stack.redis_port,
    };
    let mut scenario = stack.gateway.scenario("trace_redis", &transport).await;
    let queue = scenario.park();
    let (traced, untraced) = create_pair(&scenario).await;
    let worker = scenario.worker().await;
    let messages = redis_messages(stack.redis_port, &queue, 6).await;
    worker.stop().await;
    let traced = of_batch(&messages, &request_ids(&scenario, &traced).await);
    let untraced = of_batch(&messages, &request_ids(&scenario, &untraced).await);
    assert_export_off(&traced, &untraced);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sql_messages_carry_the_stored_context_without_export() {
    let stack = stack().await;
    migrate(&stack.gateway.pool).await;
    let transport = Transport::Sql {
        port: stack.postgres_port,
    };
    let mut scenario = stack.gateway.scenario("trace_sql", &transport).await;
    let queue = scenario.park();
    let (traced, untraced) = create_pair(&scenario).await;
    let worker = scenario.worker().await;
    let messages = sql_messages(&stack.gateway.pool, &queue, 6).await;
    worker.stop().await;
    let traced = of_batch(&messages, &request_ids(&scenario, &traced).await);
    let untraced = of_batch(&messages, &request_ids(&scenario, &untraced).await);
    assert_export_off(&traced, &untraced);
}

/// Under `compat: go` the context stays in `metadata` only and no fairness
/// ID is sent; setting `dispatch.trace_context_headers` and
/// `routing.fairness_id_from_tenant` explicitly brings both back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compat_go_sends_the_context_in_metadata_only_unless_set() {
    let stack = stack().await;
    let transport = Transport::Redis {
        port: stack.redis_port,
    };
    let mut metadata = BTreeMap::from([
        ("traceparent".to_owned(), TRACEPARENT.to_owned()),
        ("tracestate".to_owned(), TRACESTATE.to_owned()),
    ]);
    metadata.extend(tenant_metadata());
    let routing = BTreeMap::from([
        ("x-batch-pass".to_owned(), "kept".to_owned()),
        (
            "x-llm-d-inference-objective".to_owned(),
            OBJECTIVE.to_owned(),
        ),
    ]);
    for explicit in [false, true] {
        let name = if explicit {
            "trace_go_explicit"
        } else {
            "trace_go"
        };
        let mut scenario = stack.gateway.scenario(name, &transport).await;
        scenario.compat = Compat::Go;
        if explicit {
            scenario.config["dispatch"] = serde_json::json!({"trace_context_headers": true});
            scenario.config["routing"]["fairness_id_from_tenant"] = true.into();
        }
        let queue = scenario.park();
        let (traced, untraced) = create_pair(&scenario).await;
        let worker = scenario.worker().await;
        let messages = redis_messages(stack.redis_port, &queue, 6).await;
        worker.stop().await;
        let traced = of_batch(&messages, &request_ids(&scenario, &traced).await);
        let untraced = of_batch(&messages, &request_ids(&scenario, &untraced).await);
        if explicit {
            assert_export_off(&traced, &untraced);
            continue;
        }
        assert_eq!((traced.len(), untraced.len()), (3, 3));
        for data in traced {
            assert_eq!(fields(data, "metadata"), metadata, "{data}");
            assert_eq!(fields(data, "headers"), routing, "{data}");
        }
        for data in untraced {
            assert_eq!(fields(data, "metadata"), tenant_metadata(), "{data}");
            assert_eq!(fields(data, "headers"), routing, "{data}");
        }
    }
}

/// Keeps every ended span.
#[derive(Clone, Debug, Default)]
struct Ended(Arc<Mutex<Vec<SpanData>>>);

impl SpanProcessor for Ended {
    fn on_start(&self, _span: &mut Span, _cx: &Context) {}

    fn on_end(&self, span: SpanData) {
        self.0.lock().unwrap().push(span);
    }

    fn force_flush(&self) -> OTelSdkResult {
        Ok(())
    }

    fn shutdown_with_timeout(&self, _timeout: Duration) -> OTelSdkResult {
        Ok(())
    }
}

impl Ended {
    fn named(&self, name: &str) -> Vec<SpanData> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|span| span.name == name)
            .cloned()
            .collect()
    }
}

fn attribute(span: &SpanData, key: &str) -> Option<String> {
    span.attributes
        .iter()
        .find(|attribute| attribute.key.as_str() == key)
        .map(|attribute| attribute.value.to_string())
}

/// With spans exported, each claimed batch gets a `process-batch` span under
/// its stored context (or a new root without one), each dispatch chunk a
/// `dispatch` child, and every message carries its chunk's span context in
/// the stored trace. The test runs on one thread so the worker's tasks see
/// the test's subscriber.
#[tokio::test]
async fn exported_spans_parent_on_the_stored_context() {
    let ended = Ended::default();
    let provider = SdkTracerProvider::builder()
        .with_sampler(Sampler::AlwaysOn)
        .with_span_processor(ended.clone())
        .build();
    let subscriber = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test")));
    let _guard = tracing::subscriber::set_default(subscriber);

    let stack = stack().await;
    let transport = Transport::Redis {
        port: stack.redis_port,
    };
    let mut scenario = stack.gateway.scenario("trace_spans", &transport).await;
    let queue = scenario.park();
    let (traced, untraced) = create_pair(&scenario).await;
    let worker = scenario.worker().await;
    let messages = redis_messages(stack.redis_port, &queue, 6).await;
    worker.stop().await;

    let batches = ended.named("process-batch");
    assert_eq!(batches.len(), 2, "{batches:#?}");
    let span_of = |id: &BatchId| {
        batches
            .iter()
            .find(|span| attribute(span, "batch_id").as_deref() == Some(id.as_str()))
            .unwrap()
            .clone()
    };
    let traced_span = span_of(&traced);
    assert_eq!(traced_span.span_context.trace_id().to_string(), TRACE_ID);
    assert_eq!(traced_span.parent_span_id.to_string(), PARENT_ID);
    assert!(traced_span.parent_span_is_remote);
    assert_eq!(
        attribute(&traced_span, "tenant.id").as_deref(),
        Some(TENANT)
    );
    let untraced_span = span_of(&untraced);
    assert_eq!(
        untraced_span.parent_span_id,
        SpanId::INVALID,
        "a batch without a stored context starts its own trace"
    );
    assert_ne!(untraced_span.span_context.trace_id().to_string(), TRACE_ID);

    let dispatches = ended.named("dispatch");
    assert!(!dispatches.is_empty());
    for dispatch in &dispatches {
        assert!(
            [&traced_span, &untraced_span].iter().any(|batch| {
                batch.span_context.span_id() == dispatch.parent_span_id
                    && batch.span_context.trace_id() == dispatch.span_context.trace_id()
            }),
            "every dispatch span is a child of a batch span: {dispatch:#?}"
        );
    }

    for (batch, span) in [(&traced, &traced_span), (&untraced, &untraced_span)] {
        let ids = request_ids(&scenario, batch).await;
        let mine = of_batch(&messages, &ids);
        assert_eq!(mine.len(), 3);
        for data in mine {
            let metadata = fields(data, "metadata");
            let headers = fields(data, "headers");
            let sent: TraceContext = TraceContext::from_stored(
                &metadata["traceparent"],
                metadata.get("tracestate").map(String::as_str),
            )
            .unwrap();
            assert_eq!(headers["traceparent"], metadata["traceparent"], "{data}");
            assert_eq!(headers.get("tracestate"), metadata.get("tracestate"));
            assert_eq!(
                sent.traceparent().trace_id_hex(),
                span.span_context.trace_id().to_string()
            );
            assert!(sent.traceparent().sampled());
            assert!(
                dispatches.iter().any(|dispatch| {
                    dispatch.parent_span_id == span.span_context.span_id()
                        && dispatch.span_context.span_id().to_string()
                            == sent.traceparent().parent_id_hex()
                }),
                "the message's parent is a dispatch span of its batch: {data}"
            );
            assert_eq!(headers.get("baggage"), None);
        }
    }
    let traced_ids = request_ids(&scenario, &traced).await;
    for data in of_batch(&messages, &traced_ids) {
        assert_eq!(
            fields(data, "metadata")
                .get("tracestate")
                .map(String::as_str),
            Some(TRACESTATE),
            "the stored tracestate is carried along"
        );
    }
}
