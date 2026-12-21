//! Batch workers under faults: poisoned results, Redis and Postgres
//! outages, takeovers, graceful shutdown, stalled owners, lost bodies and
//! permanent failures.
//!
//! Each test runs its own Postgres and Redis. Requests go to a parked queue
//! no inference worker polls, and the test plays the inference worker: it
//! pops queued envelopes from Redis and pushes result records onto the
//! scenario's result route, which lets it shape every result and time every
//! fault.
//!
//! Some tests stall one worker at an exact point by passing its real
//! catalog or Files service through a gate: a wrapper that waits on a flag
//! and then calls the real implementation, changing nothing else.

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
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use batch_gateway_core::{
    batches::{
        headers::PassThroughHeaders,
        ledger::{
            BatchLedger, BatchRequestId, DispatchCursor, DispatchLine, DispatchToken, Enqueued,
            FinishedKind, FinishedLine, LedgerError, LedgerProgress, LedgerSummary, LineResult,
            NewLine, RecordedLine, TokenAssignment,
        },
        model::{BatchId, BatchInfo, BatchStatus, RequestCounts},
        ownership::{
            BatchLease, BatchOwnership, FinalizeAttempt, LeaseStatus, OwnedBatch, OwnershipError,
            Transition, WorkerId,
        },
        service::BatchService as _,
    },
    files::{
        catalog::{BackendFailure, CatalogBackendError},
        contracts::FilePurpose,
        model::{FileId, FileInfo, FileListQuery, FilePage, tenant_folder},
        service::{FileDownload, FileService, FileServiceError, FileUploadSession, NewFileContent},
    },
    ids::{OpensslRandom, random_token},
    owner::StateOwner,
    pagination::SortOrder,
};
use batch_gateway_postgres::batches::worker::PostgresWorkerCatalog;
use batch_gateway_worker::{gc::WorkerGc, spill::SpillStore, worker::FilesBucket};
use bytes::Bytes;
use common::{
    Files, Gateway, MODEL, Scenario, TENANT, TRANSCRIPTIONS, Transport, chat, line, wait_for,
};
use futures::stream::BoxStream;
use redis::{AsyncCommands as _, aio::MultiplexedConnection};
use sqlx::AssertSqlSafe;
use testcontainers::{ContainerAsync, GenericImage};
use tokio::sync::watch;

const WAIT: Duration = Duration::from_secs(60);

#[cfg(feature = "failpoints")]
async fn reached(gate: &mut batch_gateway_core::failpoints::Pause) {
    tokio::time::timeout(WAIT, gate.reached())
        .await
        .unwrap()
        .unwrap();
}

#[cfg(feature = "failpoints")]
async fn assert_recovered(scenario: &Scenario<'_>, batch: &BatchId, name: &str, count: usize) {
    let finished = scenario.terminal(batch, WAIT).await;
    assert_eq!(finished.status, BatchStatus::Completed, "{finished:?}");
    assert_eq!(finished.request_counts.completed, count as u64);
    assert_eq!(finished.request_counts.failed, 0);
    let output = scenario
        .gateway
        .read_lines(finished.output_file_id.as_ref().unwrap())
        .await;
    assert_eq!(
        output
            .iter()
            .map(|line| line.custom_id.clone())
            .collect::<Vec<_>>(),
        (0..count)
            .map(|i| format!("{name}-{i}"))
            .collect::<Vec<_>>()
    );
    assert!(
        output
            .iter()
            .all(|line| line.error.is_none() && line.response.as_ref().unwrap().status_code == 200)
    );
}

#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failpoint_after_submit_recovers_accepted_work() {
    use batch_gateway_core::failpoints::Failpoints;
    let stack = regression_stack().await;
    for crash in [false, true] {
        let name = format!("fp_s_{}", random_token(&OpensslRandom).unwrap());
        let mut scenario = stack.gateway.scenario(&name, &stack.transport()).await;
        let queue = scenario.park();
        let mut points = Failpoints::default();
        let mut gate = points.pause("worker/after-submit");
        let worker = scenario.worker_with_failpoints(points).await;
        let batch = create(&scenario, &input(&name, 3)).await;
        reached(&mut gate).await;
        let mut upstream = Upstream::new(stack.redis_port, &scenario, &queue).await;
        let original = upstream.queued().await;
        assert_eq!(original.len(), 3);
        assert_eq!(scenario.lines_in(&batch.id, "assigned").await, 3);
        let worker = if crash {
            worker.kill().await;
            drop(gate);
            scenario.worker().await
        } else {
            gate.fail();
            worker
        };
        wait_for("ledger catches up with transport", async || {
            scenario.lines_in(&batch.id, "enqueued").await == 3
        })
        .await;
        let queued = upstream.queued().await;
        if !crash {
            assert_eq!(
                queued, original,
                "same owner retries the same tokens idempotently"
            );
        }
        // On takeover this also returns obsolete generations; they must not
        // add outputs or advance counts when new generations complete.
        upstream.answer_all().await;
        assert_recovered(&scenario, &batch.id, &name, 3).await;
        worker.stop().await;
    }
}

#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failpoint_after_checkpoint_redelivers_without_losing_spills() {
    use batch_gateway_core::failpoints::Failpoints;
    let stack = regression_stack().await;
    for crash in [false, true] {
        let name = format!("fp_c_{}", random_token(&OpensslRandom).unwrap());
        let mut scenario = stack.gateway.scenario(&name, &stack.transport()).await;
        let queue = scenario.park();
        scenario.config["results"]["spill_threshold_bytes"] = 16.into();
        scenario.config["results"]["collectors"] = 1.into();
        let mut points = Failpoints::default();
        let mut gate = points.pause("worker/after-checkpoint");
        let worker = scenario.worker_with_failpoints(points).await;
        let batch = create(&scenario, &input(&name, 3)).await;
        let mut upstream = Upstream::new(stack.redis_port, &scenario, &queue).await;
        wait_for("three queued requests", async || {
            upstream.queued().await.len() == 3
        })
        .await;
        let requests = upstream.take().await;
        let body = serde_json::json!({"text": "x".repeat(128)}).to_string();
        let first = &requests[0];
        upstream.push(vec![serde_json::json!({"id":first.0,"request_token":first.1,"status_code":200,"payload":body}).to_string()]).await;
        reached(&mut gate).await;
        assert_eq!(scenario.lines_in(&batch.id, "done").await, 1);
        let worker = if crash {
            worker.kill().await;
            drop(gate);
            scenario.worker().await
        } else {
            gate.fail();
            worker
        };
        // Do not finish the batch before the unacked delivery is reclaimed:
        // that would miss spill deletion during duplicate processing.
        let before = if crash { 0 } else { 1 };
        wait_for("result is redelivered", async || {
            worker.count("results_received") > before
        })
        .await;
        // A barrier at the next receive proves duplicate processing finished.
        upstream
            .push(
                requests[1..]
                    .iter()
                    .map(|(id, token)| ok(id, token))
                    .collect(),
            )
            .await;
        assert_recovered(&scenario, &batch.id, &name, 3).await;
        let finished = scenario.get(&batch.id).await;
        let output = stack
            .gateway
            .read_lines(finished.output_file_id.as_ref().unwrap())
            .await;
        assert_eq!(output[0].response.as_ref().unwrap().body.get(), body);
        worker.stop().await;
    }
}

#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failpoint_after_claim_fences_the_resumed_owner() {
    use batch_gateway_core::failpoints::Failpoints;
    let stack = regression_stack().await;
    let name = format!("fp_o_{}", random_token(&OpensslRandom).unwrap());
    let mut scenario = stack.gateway.scenario(&name, &stack.transport()).await;
    // Expire only the first lease explicitly; the replacement's lease must
    // remain live while the test holds its gate on a slow CI runner.
    scenario.config["lease_ttl_ms"] = 60_000.into();
    let queue = scenario.park();
    let mut points = Failpoints::default();
    let mut old_gate = points.pause("worker/after-claim");
    let old = scenario.worker_with_failpoints(points).await;
    let batch = create(&scenario, &input(&name, 3)).await;
    reached(&mut old_gate).await;
    exec(&scenario, "UPDATE {b} SET lease_expires_at = 0").await;
    let mut points = Failpoints::default();
    let mut new_gate = points.pause("worker/after-claim");
    let new = scenario.worker_with_failpoints(points).await;
    reached(&mut new_gate).await;
    let current_owner = async || {
        sqlx::query_as::<_, (String, i64)>(AssertSqlSafe(format!(
            "SELECT worker_id, epoch FROM {} WHERE id = $1",
            scenario.batches.table()
        )))
        .bind(batch.id.as_str())
        .fetch_one(&scenario.gateway.pool)
        .await
        .unwrap()
    };
    let replacement = current_owner().await;
    old_gate.resume();
    wait_for("stale owner loses ownership", async || {
        old.value("jobs_processed_total", &[("result", "lost_ownership")]) > 0.0
    })
    .await;
    // Ingest inserts are deliberately idempotent, not epoch-fenced. They
    // may race the first renewal, but no old owner may advance or dispatch.
    let rows = ledger(&scenario, &batch.id).await;
    assert!(rows.iter().all(|row| row.3 == "pending" && row.2.is_none()));
    assert_eq!(
        scenario.get(&batch.id).await.status,
        BatchStatus::Validating
    );
    assert_eq!(
        current_owner().await,
        replacement,
        "stale owner must not release the replacement's lease"
    );
    let mut upstream = Upstream::new(stack.redis_port, &scenario, &queue).await;
    assert!(upstream.queued().await.is_empty());
    new_gate.resume();
    wait_for("new owner dispatches", async || {
        upstream.queued().await.len() == 3
    })
    .await;
    assert_eq!(
        ledger(&scenario, &batch.id).await.len(),
        3,
        "repeated ingest must not duplicate rows"
    );
    upstream.answer_all().await;
    assert_recovered(&scenario, &batch.id, &name, 3).await;
    assert_eq!(old.terminal("completed"), 0);
    old.stop().await;
    new.stop().await;
}

/// Postgres, Redis and the gateway services over them.
struct Stack {
    _containers: Vec<ContainerAsync<GenericImage>>,
    redis_port: u16,
    gateway: Gateway,
}

async fn stack() -> Stack {
    let ((postgres, pg_port), (redis, redis_port)) =
        tokio::join!(common::start_postgres(), common::start_redis());
    let gateway = Gateway::new(pg_port).await;
    Stack {
        _containers: vec![postgres, redis],
        redis_port,
        gateway,
    }
}

/// Disposable external servers can replace Docker for non-disruptive regressions.
async fn regression_stack() -> Stack {
    match (
        std::env::var("BATCH_GATEWAY_TEST_POSTGRES_PORT"),
        std::env::var("BATCH_GATEWAY_TEST_REDIS_PORT"),
    ) {
        (Ok(pg), Ok(redis)) => {
            let port: u16 = pg.parse().unwrap();
            let root = format!("postgres://postgres:postgres@127.0.0.1:{port}");
            let admin = sqlx::PgPool::connect(&format!("{root}/postgres"))
                .await
                .unwrap();
            let name = format!("test_{}", random_token(&OpensslRandom).unwrap());
            sqlx::raw_sql(AssertSqlSafe(format!("CREATE DATABASE {name}")))
                .execute(&admin)
                .await
                .unwrap();
            admin.close().await;
            Stack {
                _containers: Vec::new(),
                redis_port: redis.parse().unwrap(),
                gateway: Gateway::with_url(format!("{root}/{name}")).await,
            }
        }
        _ => stack().await,
    }
}

impl Stack {
    fn transport(&self) -> Transport {
        Transport::Redis {
            port: self.redis_port,
        }
    }

    async fn redis(&self) -> MultiplexedConnection {
        connect_redis(self.redis_port).await
    }
}

async fn connect_redis(port: u16) -> MultiplexedConnection {
    let client = redis::Client::open(format!("redis://127.0.0.1:{port}/0")).unwrap();
    let mut tries = 0;
    loop {
        match client.get_multiplexed_async_connection().await {
            Ok(conn) => return conn,
            Err(error) if tries < 100 => {
                tries += 1;
                tracing::debug!(%error, "redis not accepting connections yet");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(error) => panic!("{error}"),
        }
    }
}

/// The test playing the inference worker on a parked queue.
struct Upstream {
    conn: MultiplexedConnection,
    queue: String,
    results: String,
}

/// `(request id, request token)` of a queued envelope.
fn identity(member: &str) -> (String, String) {
    let envelope: serde_json::Value = serde_json::from_str(member).unwrap();
    (
        envelope["data"]["id"].as_str().unwrap().to_owned(),
        envelope["internal"]["request_token"]
            .as_str()
            .unwrap()
            .to_owned(),
    )
}

/// A successful result record.
fn ok(id: &str, token: &str) -> String {
    serde_json::json!({
        "id": id, "status_code": 200, "payload": "{\"ok\":true}", "request_token": token,
    })
    .to_string()
}

impl Upstream {
    async fn new(port: u16, scenario: &Scenario<'_>, queue: &str) -> Self {
        Self {
            conn: connect_redis(port).await,
            queue: queue.to_owned(),
            results: scenario.result_queue(),
        }
    }

    /// The requests queued now, oldest first.
    async fn queued(&mut self) -> Vec<(String, String)> {
        let members: Vec<String> = self.conn.zrange(&self.queue, 0, -1).await.unwrap();
        members.iter().map(|member| identity(member)).collect()
    }

    /// The envelopes queued now, by `custom_id` of `batch`.
    async fn envelopes(
        &mut self,
        scenario: &Scenario<'_>,
        batch: &BatchId,
    ) -> BTreeMap<String, serde_json::Value> {
        let members: Vec<String> = self.conn.zrange(&self.queue, 0, -1).await.unwrap();
        let ids: BTreeMap<String, String> = ledger(scenario, batch)
            .await
            .into_iter()
            .map(|(custom_id, request_id, ..)| (request_id, custom_id))
            .collect();
        members
            .iter()
            .map(|member| {
                let envelope: serde_json::Value = serde_json::from_str(member).unwrap();
                (ids[&identity(member).0].clone(), envelope["data"].clone())
            })
            .collect()
    }

    /// Dequeue every queued request.
    async fn take(&mut self) -> Vec<(String, String)> {
        let popped: Vec<(String, f64)> = self.conn.zpopmin(&self.queue, 100_000).await.unwrap();
        popped.iter().map(|(member, _)| identity(member)).collect()
    }

    /// Push `records` onto the result route in one command.
    async fn push(&mut self, records: Vec<String>) {
        if !records.is_empty() {
            let _: () = self.conn.lpush(&self.results, records).await.unwrap();
        }
    }

    /// Answer every queued request with a success.
    async fn answer_all(&mut self) -> usize {
        let taken = self.take().await;
        let records = taken.iter().map(|(id, token)| ok(id, token)).collect();
        self.push(records).await;
        taken.len()
    }
}

/// One ledger line: `(custom_id, request_id, token, state, attempts)`.
type LedgerRow = (String, String, Option<String>, String, i64);

async fn ledger(scenario: &Scenario<'_>, batch: &BatchId) -> Vec<LedgerRow> {
    sqlx::query_as(AssertSqlSafe(format!(
        "SELECT custom_id, request_id, token, state, attempts::bigint FROM {}_req \
         WHERE batch_id = $1 ORDER BY ordinal",
        scenario.batches.table()
    )))
    .bind(batch.as_str())
    .fetch_all(&scenario.gateway.pool)
    .await
    .unwrap()
}

async fn exec(scenario: &Scenario<'_>, sql: &str) {
    let table = scenario.batches.table().as_str().to_owned();
    sqlx::raw_sql(AssertSqlSafe(
        sql.replace("{b}", &table)
            .replace("{r}", &format!("{table}_req")),
    ))
    .execute(&scenario.gateway.pool)
    .await
    .unwrap();
}

fn input(prefix: &str, count: usize) -> String {
    (0..count)
        .map(|i| line(&format!("{prefix}-{i}"), &chat(&format!("{prefix} {i}"), 4)) + "\n")
        .collect()
}

async fn create(scenario: &Scenario<'_>, text: &str) -> BatchInfo {
    scenario
        .create(text, "24h", PassThroughHeaders::default())
        .await
}

/// Visible batch output files named after `batch`.
async fn outputs_of(gateway: &Gateway, batch: &BatchId) -> Vec<FileId> {
    let names = [
        format!("batch_output_{batch}.jsonl"),
        format!("batch_error_{batch}.jsonl"),
    ];
    let page = gateway
        .files
        .list(
            &gateway.owner,
            &FileListQuery {
                purpose: Some(FilePurpose::BatchOutput.as_str().to_owned()),
                limit: 1_000,
                order: SortOrder::Asc,
                after: None,
            },
        )
        .await
        .unwrap();
    page.data
        .into_iter()
        .filter(|file| names.contains(&file.filename))
        .map(|file| file.id)
        .collect()
}

/// A flag a stalled call waits on.
#[derive(Clone)]
struct Gate {
    open: Arc<watch::Sender<bool>>,
    entered: Arc<AtomicUsize>,
}

impl Gate {
    fn open() -> Self {
        Self {
            open: Arc::new(watch::Sender::new(true)),
            entered: Arc::default(),
        }
    }

    fn closed() -> Self {
        let gate = Self::open();
        gate.close();
        gate
    }

    fn set_open(&self) {
        self.open.send_replace(true);
    }

    fn close(&self) {
        self.open.send_replace(false);
    }

    fn entered(&self) -> usize {
        self.entered.load(Ordering::SeqCst)
    }

    async fn pass(&self) {
        self.entered.fetch_add(1, Ordering::SeqCst);
        let mut open = self.open.subscribe();
        let _ = open.wait_for(|open| *open).await;
    }
}

/// The real worker catalog, with claims, renewals and the return of
/// terminal transitions passing gates.
struct GatedOwnership {
    inner: PostgresWorkerCatalog,
    claim: Gate,
    renew: Gate,
    terminal_written: Gate,
}

#[async_trait]
impl BatchOwnership for GatedOwnership {
    async fn claim(
        &self,
        worker: &WorkerId,
        ttl: Duration,
        limit: u32,
    ) -> Result<Vec<OwnedBatch>, OwnershipError> {
        self.claim.pass().await;
        self.inner.claim(worker, ttl, limit).await
    }

    async fn renew(
        &self,
        lease: &BatchLease,
        ttl: Duration,
    ) -> Result<LeaseStatus, OwnershipError> {
        self.renew.pass().await;
        self.inner.renew(lease, ttl).await
    }

    async fn release(&self, lease: &BatchLease) -> Result<(), OwnershipError> {
        self.inner.release(lease).await
    }

    async fn transition(
        &self,
        lease: &BatchLease,
        transition: &Transition,
    ) -> Result<BatchInfo, OwnershipError> {
        let written = self.inner.transition(lease, transition).await;
        if written.as_ref().is_ok_and(|info| info.status.is_terminal()) {
            self.terminal_written.pass().await;
        }
        written
    }

    async fn begin_finalize_attempt(&self, lease: &BatchLease) -> Result<(), OwnershipError> {
        self.inner.begin_finalize_attempt(lease).await
    }

    async fn end_finalize_attempt(
        &self,
        batch: &BatchId,
        epoch: u64,
    ) -> Result<(), OwnershipError> {
        self.inner.end_finalize_attempt(batch, epoch).await
    }

    async fn stale_finalize_attempts(
        &self,
        grace: Duration,
        limit: u32,
    ) -> Result<Vec<FinalizeAttempt>, OwnershipError> {
        self.inner.stale_finalize_attempts(grace, limit).await
    }
}

/// The real Files service, with file creation passing a gate before it
/// starts and another after it returns.
struct GatedFiles {
    inner: Files,
    before_create: Gate,
    after_create: Gate,
}

#[async_trait]
impl FileService for GatedFiles {
    async fn begin_upload<'a>(
        &'a self,
        owner: &StateOwner,
        filename: String,
        size_hint: Option<u64>,
    ) -> Result<Box<dyn FileUploadSession + 'a>, FileServiceError> {
        self.inner.begin_upload(owner, filename, size_hint).await
    }

    async fn create_file(
        &self,
        owner: &StateOwner,
        file: NewFileContent,
        content: BoxStream<'_, Result<Bytes, std::io::Error>>,
    ) -> Result<FileInfo, FileServiceError> {
        self.before_create.pass().await;
        let created = self.inner.create_file(owner, file, content).await;
        self.after_create.pass().await;
        created
    }

    async fn retrieve(
        &self,
        owner: &StateOwner,
        id: &FileId,
    ) -> Result<FileInfo, FileServiceError> {
        self.inner.retrieve(owner, id).await
    }

    async fn list(
        &self,
        owner: &StateOwner,
        query: &FileListQuery,
    ) -> Result<FilePage, FileServiceError> {
        self.inner.list(owner, query).await
    }

    async fn content(
        &self,
        owner: &StateOwner,
        id: &FileId,
    ) -> Result<FileDownload, FileServiceError> {
        self.inner.content(owner, id).await
    }

    async fn copy_content(
        &self,
        owner: &StateOwner,
        id: &FileId,
        key: &str,
    ) -> Result<FileInfo, FileServiceError> {
        self.inner.copy_content(owner, id, key).await
    }

    async fn delete(&self, owner: &StateOwner, id: &FileId) -> Result<(), FileServiceError> {
        self.inner.delete(owner, id).await
    }
}

/// Every line of a finished batch: `(custom_id, status or error code)`.
async fn lines_of(gateway: &Gateway, batch: &BatchInfo) -> BTreeMap<String, String> {
    let mut lines = BTreeMap::new();
    for file in [&batch.output_file_id, &batch.error_file_id]
        .into_iter()
        .flatten()
    {
        for line in gateway.read_lines(file).await {
            let outcome = match (&line.response, &line.error) {
                (Some(response), None) => response.status_code.to_string(),
                (None, Some(error)) => error.code.clone(),
                other => panic!("{other:?}"),
            };
            assert!(
                lines.insert(line.custom_id.clone(), outcome).is_none(),
                "{} appears twice",
                line.custom_id
            );
        }
    }
    lines
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn poisoned_results_fail_only_their_own_lines() {
    let stack = stack().await;
    let mut scenario = stack.gateway.scenario("poison", &stack.transport()).await;
    let queue = scenario.park();
    exec(
        &scenario,
        "ALTER TABLE {r} ADD CONSTRAINT no_poison \
         CHECK (error_message IS DISTINCT FROM 'poison')",
    )
    .await;
    let worker = scenario.worker().await;
    let batch = create(&scenario, &input("p", 5)).await;
    let mut upstream = Upstream::new(stack.redis_port, &scenario, &queue).await;
    wait_for("five queued requests", async || {
        upstream.queued().await.len() == 5
    })
    .await;
    let tokens: BTreeMap<String, String> = upstream.take().await.into_iter().collect();
    let key = |custom_id: &str| {
        let id = BatchRequestId::derive(&batch.id, custom_id)
            .as_str()
            .to_owned();
        let token = tokens[&id].clone();
        (id, token)
    };
    let (id0, t0) = key("p-0");
    let (id1, t1) = key("p-1");
    let (id2, t2) = key("p-2");
    let (id3, t3) = key("p-3");
    let (id4, t4) = key("p-4");
    upstream
        .push(vec![
            ok(&id0, &t0),
            serde_json::json!({"id": id1, "status_code": 600, "payload": "{}", "request_token": t1})
                .to_string(),
            serde_json::json!({"id": id2, "status_code": "teapot", "request_token": t2})
                .to_string(),
            serde_json::json!({
                "id": id3, "error_code": "INFERENCE_ERROR", "error_message": "poison",
                "request_token": t3,
            })
            .to_string(),
            serde_json::json!({
                "id": id4, "error_code": "INFERENCE_ERROR", "error_message": "upstream \u{0} said no",
                "request_token": t4,
            })
            .to_string(),
        ])
        .await;
    let batch = scenario.terminal(&batch.id, WAIT).await;
    assert_eq!(batch.status, BatchStatus::Completed, "{batch:?}");
    assert_eq!(
        batch.request_counts,
        RequestCounts {
            total: 5,
            completed: 1,
            failed: 4
        }
    );
    assert_eq!(
        lines_of(&stack.gateway, &batch).await,
        BTreeMap::from(
            [
                ("p-0", "200"),
                ("p-1", "invalid_response"),
                ("p-2", "invalid_response"),
                ("p-3", "invalid_response"),
                ("p-4", "INFERENCE_ERROR"),
            ]
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
        )
    );
    let errors = stack
        .gateway
        .read_lines(batch.error_file_id.as_ref().unwrap())
        .await;
    let message = |custom_id: &str| {
        errors
            .iter()
            .find(|line| line.custom_id == custom_id)
            .unwrap()
            .error
            .as_ref()
            .unwrap()
            .message
            .clone()
    };
    assert!(message("p-1").contains("not an HTTP status"));
    assert!(message("p-2").contains("could not be parsed"));
    assert!(message("p-3").contains("could not be recorded"));
    assert_eq!(message("p-4"), "upstream \u{fffd} said no");
    assert_eq!(worker.count("results_unparsable"), 1);
    worker.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_result_without_a_token_is_counted_and_leaves_its_line_open() {
    let stack = stack().await;
    let mut scenario = stack
        .gateway
        .scenario("tokenless", &stack.transport())
        .await;
    let queue = scenario.park();
    let worker = scenario.worker().await;
    let batch = create(&scenario, &input("t", 1)).await;
    let mut upstream = Upstream::new(stack.redis_port, &scenario, &queue).await;
    wait_for("one enqueued line", async || {
        scenario.lines_in(&batch.id, "enqueued").await == 1
    })
    .await;
    let (id, token) = upstream.take().await.remove(0);

    upstream
        .push(vec![
            serde_json::json!({"id": id, "status_code": 200, "payload": "{\"from\":\"unknown\"}"})
                .to_string(),
        ])
        .await;
    wait_for("the result is counted", async || {
        worker.count("results_without_token") == 1
    })
    .await;
    assert_eq!(worker.count("results_discarded"), 0);
    assert_eq!(scenario.lines_in(&batch.id, "enqueued").await, 1);

    upstream.push(vec![ok(&id, &token)]).await;
    let batch = scenario.terminal(&batch.id, WAIT).await;
    assert_eq!(batch.status, BatchStatus::Completed, "{batch:?}");
    let output = stack
        .gateway
        .read_lines(batch.output_file_id.as_ref().unwrap())
        .await;
    assert_eq!(output.len(), 1);
    assert_eq!(
        output[0].response.as_ref().unwrap().body.get(),
        r#"{"ok":true}"#
    );
    worker.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_only_redis_pauses_dispatch_without_using_up_attempts() {
    let stack = stack().await;
    let mut scenario = stack.gateway.scenario("readonly", &stack.transport()).await;
    let queue = scenario.park();
    let mut admin = stack.redis().await;
    let _: () = redis::cmd("REPLICAOF")
        .arg("127.0.0.1")
        .arg(1)
        .query_async(&mut admin)
        .await
        .unwrap();
    let worker = scenario.worker().await;
    let batch = create(&scenario, &input("ro", 3)).await;
    scenario
        .until(&batch.id, WAIT, |b| b.status == BatchStatus::InProgress)
        .await;
    wait_for("refused submissions", async || {
        worker.count("submits_unknown") >= 6
    })
    .await;
    let rows = ledger(&scenario, &batch.id).await;
    assert!(
        rows.iter()
            .all(|(_, _, token, state, attempts)| state == "assigned"
                && token.is_some()
                && *attempts == 1),
        "a server refusing every request alike keeps the first token: {rows:?}"
    );
    assert_eq!(worker.count("submits_rejected"), 0);

    let _: () = redis::cmd("REPLICAOF")
        .arg("NO")
        .arg("ONE")
        .query_async(&mut admin)
        .await
        .unwrap();
    wait_for("every line enqueued", async || {
        scenario.lines_in(&batch.id, "enqueued").await == 3
    })
    .await;
    let mut upstream = Upstream::new(stack.redis_port, &scenario, &queue).await;
    let queued: BTreeMap<String, String> = upstream.queued().await.into_iter().collect();
    let rows = ledger(&scenario, &batch.id).await;
    assert_eq!(queued.len(), 3, "one queued request per line");
    for (_, request_id, token, _, _) in &rows {
        assert_eq!(Some(&queued[request_id]), token.as_ref());
    }
    upstream.answer_all().await;
    let batch = scenario.terminal(&batch.id, WAIT).await;
    assert_eq!(batch.status, BatchStatus::Completed);
    assert_eq!(batch.request_counts.completed, 3);
    worker.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn redis_and_postgres_restarts_mid_batch_lose_nothing() {
    let (pg_port, redis_port) = (common::free_port(), common::free_port());
    let ((postgres, pg_port), (redis, redis_port)) = tokio::join!(
        common::start_postgres_on(pg_port),
        common::start_redis_on(redis_port)
    );
    let gateway = Gateway::new(pg_port).await;
    let mut scenario = gateway
        .scenario("restart", &Transport::Redis { port: redis_port })
        .await;
    let queue = scenario.park();
    let worker = scenario.worker().await;

    redis.stop_with_timeout(Some(5)).await.unwrap();
    let batch = create(&scenario, &input("rs", 20)).await;
    scenario
        .until(&batch.id, WAIT, |b| b.status == BatchStatus::InProgress)
        .await;
    wait_for("submissions failing while Redis is down", async || {
        worker.count("submits_unknown") > 0
    })
    .await;
    redis.start().await.unwrap();
    let mut upstream = Upstream::new(redis_port, &scenario, &queue).await;
    wait_for("every line enqueued after Redis is back", async || {
        scenario.lines_in(&batch.id, "enqueued").await == 20
    })
    .await;

    let mut queued = upstream.take().await;
    let first: Vec<String> = queued
        .drain(..10)
        .map(|(id, token)| ok(&id, &token))
        .collect();
    upstream.push(first).await;
    wait_for("half the lines done", async || {
        scenario.lines_in(&batch.id, "done").await == 10
    })
    .await;

    postgres.stop_with_timeout(Some(5)).await.unwrap();
    upstream
        .push(queued.iter().map(|(id, token)| ok(id, token)).collect())
        .await;
    tokio::time::sleep(Duration::from_secs(6)).await;
    postgres.start().await.unwrap();

    let deadline = tokio::time::Instant::now() + WAIT;
    let batch = loop {
        let current = scenario.batches.table().as_str().to_owned();
        let status: Result<String, _> = sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT status FROM {current} WHERE id = $1"
        )))
        .bind(batch.id.as_str())
        .fetch_one(&gateway.pool)
        .await;
        if status.is_ok_and(|status| {
            !matches!(
                status.as_str(),
                "validating" | "in_progress" | "finalizing" | "cancelling"
            )
        }) {
            break scenario.get(&batch.id).await;
        }
        upstream.answer_all().await;
        assert!(tokio::time::Instant::now() < deadline, "batch stuck");
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert_eq!(batch.status, BatchStatus::Completed, "{batch:?}");
    assert_eq!(
        batch.request_counts,
        RequestCounts {
            total: 20,
            completed: 20,
            failed: 0
        }
    );
    let lines = lines_of(&gateway, &batch).await;
    assert_eq!(lines.len(), 20, "every line exactly once");
    assert!(lines.values().all(|outcome| outcome == "200"), "{lines:?}");
    worker.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_owner_never_resubmits_a_token_it_did_not_submit() {
    let stack = stack().await;
    let mut scenario = stack.gateway.scenario("retoken", &stack.transport()).await;
    let queue = scenario.park();
    let first = scenario.worker().await;
    let batch = create(&scenario, &input("rt", 3)).await;
    wait_for("every line enqueued", async || {
        scenario.lines_in(&batch.id, "enqueued").await == 3
    })
    .await;
    first.kill().await;
    let before = ledger(&scenario, &batch.id).await;
    exec(&scenario, "UPDATE {r} SET state = 'assigned'").await;
    let mut redis = stack.redis().await;
    let _: () = redis.del(&queue).await.unwrap();
    let guards: Vec<String> = redis.keys("request-enqueued:*").await.unwrap();
    assert_eq!(
        guards.len(),
        3,
        "the enqueue guards of the old tokens are still set, as a refused submission leaves them"
    );

    let second = scenario.worker().await;
    wait_for("every line enqueued again", async || {
        scenario.lines_in(&batch.id, "enqueued").await == 3
    })
    .await;
    let mut upstream = Upstream::new(stack.redis_port, &scenario, &queue).await;
    let queued: BTreeMap<String, String> = upstream.queued().await.into_iter().collect();
    let after = ledger(&scenario, &batch.id).await;
    assert_eq!(
        queued.len(),
        3,
        "every line has a queued request: {queued:?}"
    );
    for ((_, request_id, old, _, _), (_, _, new, _, attempts)) in before.iter().zip(&after) {
        assert_ne!(old, new, "the new owner drew a new token");
        assert_eq!(Some(&queued[request_id]), new.as_ref());
        assert_eq!(*attempts, 2);
    }
    upstream.answer_all().await;
    let batch = scenario.terminal(&batch.id, WAIT).await;
    assert_eq!(batch.status, BatchStatus::Completed);
    assert_eq!(batch.request_counts.completed, 3);
    second.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn graceful_shutdown_mid_batch_hands_over_and_output_is_exactly_once() {
    let stack = stack().await;
    let mut scenario = stack.gateway.scenario("shutdown", &stack.transport()).await;
    let queue = scenario.park();
    let first = scenario.worker().await;
    let batch = create(&scenario, &input("sd", 6)).await;
    wait_for("every line enqueued", async || {
        scenario.lines_in(&batch.id, "enqueued").await == 6
    })
    .await;
    let mut upstream = Upstream::new(stack.redis_port, &scenario, &queue).await;
    let mut queued = upstream.take().await;
    upstream
        .push(
            queued
                .drain(..2)
                .map(|(id, token)| ok(&id, &token))
                .collect(),
        )
        .await;
    wait_for("two lines done", async || {
        scenario.lines_in(&batch.id, "done").await == 2
    })
    .await;
    first.stop().await;
    let (_, owner, _) = scenario.ownership(&batch.id).await;
    assert_eq!(owner, None, "a graceful shutdown releases the batch");

    let second = scenario.worker().await;
    upstream
        .push(queued.iter().map(|(id, token)| ok(id, token)).collect())
        .await;
    let batch = scenario.terminal(&batch.id, WAIT).await;
    assert_eq!(batch.status, BatchStatus::Completed, "{batch:?}");
    assert_eq!(
        batch.request_counts,
        RequestCounts {
            total: 6,
            completed: 6,
            failed: 0
        }
    );
    let lines = lines_of(&stack.gateway, &batch).await;
    assert_eq!(lines.len(), 6);
    assert!(lines.values().all(|outcome| outcome == "200"), "{lines:?}");
    assert_eq!(second.count("results_recorded"), 4);
    second.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn permanent_and_lasting_failures_fail_the_batch() {
    let stack = stack().await;
    let mut scenario = stack.gateway.scenario("abort", &stack.transport()).await;
    scenario.park();
    scenario.config["step_retry_budget_ms"] = 1_500.into();
    exec(
        &scenario,
        "ALTER TABLE {r} ADD CONSTRAINT no_poison CHECK (custom_id <> 'poison'); \
         ALTER TABLE {r} ADD CONSTRAINT no_unrouted \
           CHECK (error_code IS DISTINCT FROM 'model_not_found')",
    )
    .await;
    let worker = scenario.worker().await;

    let refused = create(&scenario, &line("poison", &chat("abort refused", 4))).await;
    let refused = scenario.terminal(&refused.id, WAIT).await;
    assert_eq!(refused.status, BatchStatus::Failed, "{refused:?}");
    assert_eq!(refused.errors.len(), 1);
    assert_eq!(refused.errors[0].code, "processing_failed");
    assert_eq!(
        (refused.output_file_id, refused.error_file_id),
        (None, None)
    );

    let text = [
        line("known", &chat("abort known", 4)),
        line(
            "unknown",
            &common::chat_for("no-such-model", "abort unknown", 4),
        ),
    ]
    .join("\n");
    let started = create(&scenario, &text).await;
    let started = scenario.terminal(&started.id, WAIT).await;
    assert_eq!(started.status, BatchStatus::Failed, "{started:?}");
    assert_eq!(started.errors[0].code, "processing_failed");
    assert!(started.timestamps.finalizing_at.is_some());
    assert_eq!(
        started.request_counts,
        RequestCounts {
            total: 2,
            completed: 0,
            failed: 2
        }
    );
    assert_eq!(
        lines_of(&stack.gateway, &started).await,
        BTreeMap::from(
            [("known", "batch_failed"), ("unknown", "batch_failed")]
                .map(|(k, v)| (k.to_owned(), v.to_owned()))
        ),
        "the lines stopped by the failure are in the error file"
    );

    let mut lock = stack.gateway.pool.begin().await.unwrap();
    sqlx::query(AssertSqlSafe(format!(
        "LOCK TABLE {}_req IN ACCESS EXCLUSIVE MODE",
        scenario.batches.table()
    )))
    .execute(&mut *lock)
    .await
    .unwrap();
    let blocked = create(&scenario, &line("blocked", &chat("abort blocked", 4))).await;
    let blocked = scenario.terminal(&blocked.id, WAIT).await;
    lock.rollback().await.unwrap();
    assert_eq!(blocked.status, BatchStatus::Failed, "{blocked:?}");
    assert_eq!(blocked.errors[0].code, "processing_failed");
    assert_eq!(worker.terminal("failed"), 3);
    worker.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_spilled_body_becomes_an_error_line() {
    let stack = regression_stack().await;
    let mut scenario = stack.gateway.scenario("lostbody", &stack.transport()).await;
    let queue = scenario.park();
    scenario.config["results"]["spill_threshold_bytes"] = 16.into();
    let worker = scenario.worker().await;
    let batch = create(&scenario, &input("lb", 2)).await;
    let mut upstream = Upstream::new(stack.redis_port, &scenario, &queue).await;
    wait_for("two queued requests", async || {
        upstream.queued().await.len() == 2
    })
    .await;
    let tokens: BTreeMap<String, String> = upstream.take().await.into_iter().collect();
    let id = |custom_id: &str| {
        BatchRequestId::derive(&batch.id, custom_id)
            .as_str()
            .to_owned()
    };
    let (big, small) = (id("lb-0"), id("lb-1"));
    upstream
        .push(vec![
            serde_json::json!({
                "id": big, "status_code": 200, "request_token": tokens[&big],
                "payload": format!("{{\"text\":\"{}\"}}", "x".repeat(64)),
            })
            .to_string(),
        ])
        .await;
    wait_for("the large body spilled", async || {
        worker.count("bodies_spilled") == 1 && scenario.lines_in(&batch.id, "done").await == 1
    })
    .await;
    std::fs::remove_dir_all(stack.gateway.store_dir.path().join("spill-lostbody")).unwrap();
    upstream
        .push(vec![
            serde_json::json!({
                "id": small, "request_token": tokens[&small], "status_code": 200,
                "payload": "{\"usage\":{\"prompt_tokens\":7,\"total_tokens\":7}}",
            })
            .to_string(),
        ])
        .await;
    let batch = scenario.terminal(&batch.id, WAIT).await;
    assert_eq!(batch.status, BatchStatus::Completed, "{batch:?}");
    assert_eq!(
        batch.usage, None,
        "a lost response must not yield partial usage"
    );
    assert_eq!(
        batch.request_counts,
        RequestCounts {
            total: 2,
            completed: 1,
            failed: 1
        },
        "a response whose body is gone is counted as failed"
    );
    let output = stack
        .gateway
        .read_lines(batch.output_file_id.as_ref().unwrap())
        .await;
    assert_eq!(output.len(), 2);
    assert_eq!(output[0].custom_id, "lb-0");
    assert!(output[0].response.is_none());
    let error = output[0].error.as_ref().unwrap();
    assert_eq!(error.code, "invalid_response");
    assert_eq!(error.message, "the inference response body was lost");
    assert_eq!(output[1].response.as_ref().unwrap().status_code, 200);
    worker.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stalled_finalizer_deletes_the_file_it_creates_after_losing_the_batch() {
    let stack = stack().await;
    let mut scenario = stack.gateway.scenario("stale", &stack.transport()).await;
    let queue = scenario.park();
    let claim = Gate::open();
    let renew = Gate::open();
    let before_create = Gate::closed();
    let after_create = Gate::open();
    let stalled = scenario
        .worker_with(|deps| {
            deps.ownership = Box::new(GatedOwnership {
                inner: scenario.catalog.clone(),
                claim: claim.clone(),
                renew: renew.clone(),
                terminal_written: Gate::open(),
            });
            deps.files = Box::new(GatedFiles {
                inner: stack.gateway.files.clone(),
                before_create: before_create.clone(),
                after_create: after_create.clone(),
            });
        })
        .await;
    let batch = create(&scenario, &input("st", 2)).await;
    let mut upstream = Upstream::new(stack.redis_port, &scenario, &queue).await;
    wait_for("two queued requests", async || {
        upstream.queued().await.len() == 2
    })
    .await;
    upstream.answer_all().await;
    wait_for("the first owner writing its output", async || {
        before_create.entered() == 1
    })
    .await;
    claim.close();
    renew.close();

    let successor = scenario.worker().await;
    let finished = scenario.terminal(&batch.id, WAIT).await;
    assert_eq!(finished.status, BatchStatus::Completed, "{finished:?}");
    assert_eq!(finished.request_counts.completed, 2);
    let gc = WorkerGc::new(
        Box::new(scenario.catalog.clone()),
        Box::new(scenario.catalog.clone()),
        Box::new(stack.gateway.files.clone()),
        SpillStore::new(Arc::clone(&stack.gateway.spill), "spill-stale").unwrap(),
        Duration::ZERO,
    );
    let swept = gc.sweep_orphaned_outputs(10).await.unwrap();
    assert_eq!(
        (swept.attempts, swept.deleted),
        (1, 0),
        "the stalled owner's attempt is examined before its file exists"
    );

    before_create.set_open();
    wait_for("the stalled owner's file write", async || {
        after_create.entered() == 1
    })
    .await;
    wait_for("only the referenced output to remain", async || {
        outputs_of(&stack.gateway, &finished.id).await == [finished.output_file_id.clone().unwrap()]
    })
    .await;
    claim.set_open();
    renew.set_open();
    stalled.stop().await;
    successor.stop().await;
    assert_eq!(
        outputs_of(&stack.gateway, &finished.id).await,
        [finished.output_file_id.clone().unwrap()]
    );
    let lines = lines_of(&stack.gateway, &finished).await;
    assert_eq!(lines.len(), 2, "exactly once: {lines:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn gc_deletes_the_file_of_a_finalize_interrupted_by_a_crash() {
    let stack = stack().await;
    let mut scenario = stack.gateway.scenario("orphan", &stack.transport()).await;
    let queue = scenario.park();
    let after_create = Gate::closed();
    let crashing = scenario
        .worker_with(|deps| {
            deps.files = Box::new(GatedFiles {
                inner: stack.gateway.files.clone(),
                before_create: Gate::open(),
                after_create: after_create.clone(),
            });
        })
        .await;
    let batch = create(&scenario, &input("or", 2)).await;
    let mut upstream = Upstream::new(stack.redis_port, &scenario, &queue).await;
    wait_for("two queued requests", async || {
        upstream.queued().await.len() == 2
    })
    .await;
    upstream.answer_all().await;
    wait_for("the first owner's output created", async || {
        after_create.entered() == 1
    })
    .await;
    crashing.kill().await;
    let orphans = outputs_of(&stack.gateway, &batch.id).await;
    assert_eq!(orphans.len(), 1, "the crash left a finished file behind");

    let successor = scenario.worker().await;
    let finished = scenario.terminal(&batch.id, WAIT).await;
    assert_eq!(finished.status, BatchStatus::Completed);
    let referenced = finished.output_file_id.clone().unwrap();
    assert_ne!(orphans[0], referenced);
    assert_eq!(outputs_of(&stack.gateway, &batch.id).await.len(), 2);
    let gc = WorkerGc::new(
        Box::new(scenario.catalog.clone()),
        Box::new(scenario.catalog.clone()),
        Box::new(stack.gateway.files.clone()),
        SpillStore::new(Arc::clone(&stack.gateway.spill), "spill-orphan").unwrap(),
        Duration::ZERO,
    );
    let swept = gc.sweep_orphaned_outputs(10).await.unwrap();
    assert_eq!((swept.attempts, swept.deleted), (1, 1));
    assert_eq!(outputs_of(&stack.gateway, &batch.id).await, [referenced]);
    assert!(matches!(
        stack
            .gateway
            .files
            .retrieve(&stack.gateway.owner, &orphans[0])
            .await,
        Err(FileServiceError::NotFound)
    ));
    successor.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn clean_up_runs_when_a_renewal_sees_the_terminal_write_first() {
    let stack = stack().await;
    let mut scenario = stack.gateway.scenario("cleanup", &stack.transport()).await;
    let queue = scenario.park();
    let terminal_written = Gate::closed();
    let worker = scenario
        .worker_with(|deps| {
            deps.ownership = Box::new(GatedOwnership {
                inner: scenario.catalog.clone(),
                claim: Gate::open(),
                renew: Gate::open(),
                terminal_written: terminal_written.clone(),
            });
        })
        .await;
    let batch = create(&scenario, &input("cu", 2)).await;
    let mut upstream = Upstream::new(stack.redis_port, &scenario, &queue).await;
    wait_for("two queued requests", async || {
        upstream.queued().await.len() == 2
    })
    .await;
    upstream.answer_all().await;
    wait_for("the terminal write", async || {
        terminal_written.entered() == 1
    })
    .await;
    let finished = scenario.get(&batch.id).await;
    assert_eq!(finished.status, BatchStatus::Completed);
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!(
        scenario.lines_in(&batch.id, "done").await,
        2,
        "renewals ran into the released lease meanwhile"
    );
    terminal_written.set_open();
    wait_for("the ledger deleted by the owner", async || {
        scenario.lines_in(&batch.id, "done").await == 0
    })
    .await;
    assert_eq!(worker.terminal("completed"), 1);
    assert_eq!(
        (worker.value("jobs_processed_total", &[("result", "lost_ownership")]) as u64),
        0
    );
    worker.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn transport_cancellation_is_repeated_after_it_fails() {
    let stack = stack().await;
    let mut scenario = stack.gateway.scenario("recancel", &stack.transport()).await;
    let queue = scenario.park();
    let worker = scenario.worker().await;
    let batch = create(&scenario, &input("rc", 3)).await;
    let mut upstream = Upstream::new(stack.redis_port, &scenario, &queue).await;
    wait_for("three queued requests", async || {
        upstream.queued().await.len() == 3
    })
    .await;
    let queued = upstream.queued().await;
    let mut admin = stack.redis().await;
    let _: () = redis::cmd("REPLICAOF")
        .arg("127.0.0.1")
        .arg(1)
        .query_async(&mut admin)
        .await
        .unwrap();
    scenario
        .service
        .cancel(&scenario.gateway.owner, &batch.id)
        .await
        .unwrap();
    wait_for("the lines stopped", async || {
        scenario.lines_in(&batch.id, "done").await == 3
    })
    .await;
    tokio::time::sleep(Duration::from_millis(1_000)).await;
    assert_eq!(
        scenario.get(&batch.id).await.status,
        BatchStatus::Cancelling,
        "the batch waits for the transport cancellation"
    );
    let _: () = redis::cmd("REPLICAOF")
        .arg("NO")
        .arg("ONE")
        .query_async(&mut admin)
        .await
        .unwrap();
    let batch = scenario.terminal(&batch.id, WAIT).await;
    assert_eq!(batch.status, BatchStatus::Cancelled);
    for (id, token) in &queued {
        let marker: Option<String> = admin.get(format!("request-cancel:{id}")).await.unwrap();
        assert_eq!(
            marker.as_ref(),
            Some(token),
            "{id} was cancelled at the transport"
        );
    }
    worker.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancellation_stops_dispatch_at_the_next_poll() {
    let stack = stack().await;
    let mut scenario = stack.gateway.scenario("prompt", &stack.transport()).await;
    let queue = scenario.park();
    scenario.config["lease_ttl_ms"] = 60_000.into();
    scenario.config["lease_renew_interval_ms"] = 20_000.into();
    scenario.config["retry_backoff_ms"] = 1_000.into();
    scenario.config["max_retry_backoff_ms"] = 1_000.into();
    let mut admin = stack.redis().await;
    let _: () = redis::cmd("REPLICAOF")
        .arg("127.0.0.1")
        .arg(1)
        .query_async(&mut admin)
        .await
        .unwrap();
    let worker = scenario.worker().await;
    let batch = create(&scenario, &input("pc", 4)).await;
    wait_for("refused submissions", async || {
        worker.count("submits_unknown") > 0
    })
    .await;
    let requested = std::time::Instant::now();
    scenario
        .service
        .cancel(&scenario.gateway.owner, &batch.id)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let _: () = redis::cmd("REPLICAOF")
        .arg("NO")
        .arg("ONE")
        .query_async(&mut admin)
        .await
        .unwrap();
    let batch = scenario.terminal(&batch.id, WAIT).await;
    assert_eq!(batch.status, BatchStatus::Cancelled, "{batch:?}");
    assert!(
        requested.elapsed() < Duration::from_secs(4),
        "seen at a poll, not at a renewal: {:?}",
        requested.elapsed()
    );
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let queued: u64 = admin.zcard(&queue).await.unwrap();
    assert_eq!(queued, 0, "nothing was submitted after the cancellation");
    assert_eq!(
        (worker.value("jobs_processed_total", &[("result", "lost_ownership")]) as u64),
        0
    );
    worker.stop().await;
}

/// Commit to the real database, then lose the response once. In split mode,
/// refuse the initial multi-result write first, exercising the fallback path.
struct LostCheckpointReply {
    inner: PostgresWorkerCatalog,
    calls: Arc<AtomicUsize>,
    split: bool,
}

#[async_trait]
impl BatchLedger for LostCheckpointReply {
    async fn insert_lines(&self, batch: &BatchId, lines: &[NewLine]) -> Result<(), LedgerError> {
        self.inner.insert_lines(batch, lines).await
    }
    async fn dispatchable(
        &self,
        batch: &BatchId,
        after: Option<&DispatchCursor>,
        limit: u32,
    ) -> Result<Vec<DispatchLine>, LedgerError> {
        self.inner.dispatchable(batch, after, limit).await
    }
    async fn assign(
        &self,
        batch: &BatchId,
        assignments: &[TokenAssignment],
    ) -> Result<Vec<u64>, LedgerError> {
        self.inner.assign(batch, assignments).await
    }
    async fn mark_enqueued(&self, batch: &BatchId, lines: &[Enqueued]) -> Result<u64, LedgerError> {
        self.inner.mark_enqueued(batch, lines).await
    }
    async fn fail_lines(
        &self,
        lease: &BatchLease,
        ordinals: &[u64],
        code: &str,
        message: &str,
    ) -> Result<u64, LedgerError> {
        self.inner.fail_lines(lease, ordinals, code, message).await
    }
    async fn fail_unfinished(
        &self,
        lease: &BatchLease,
        code: &str,
        message: &str,
    ) -> Result<u64, LedgerError> {
        self.inner.fail_unfinished(lease, code, message).await
    }
    async fn stopped(
        &self,
        batch: &BatchId,
        after: Option<u64>,
        limit: u32,
    ) -> Result<Vec<(u64, BatchRequestId)>, LedgerError> {
        self.inner.stopped(batch, after, limit).await
    }
    async fn progress(&self, batch: &BatchId) -> Result<LedgerProgress, LedgerError> {
        self.inner.progress(batch).await
    }
    async fn summary(&self, batch: &BatchId) -> Result<LedgerSummary, LedgerError> {
        self.inner.summary(batch).await
    }
    async fn finished(
        &self,
        batch: &BatchId,
        kind: FinishedKind,
        after: Option<u64>,
        limit: u32,
        max_bytes: u64,
    ) -> Result<Vec<FinishedLine>, LedgerError> {
        self.inner
            .finished(batch, kind, after, limit, max_bytes)
            .await
    }
    async fn locate(
        &self,
        keys: &[(BatchRequestId, DispatchToken)],
    ) -> Result<Vec<Option<BatchId>>, LedgerError> {
        self.inner.locate(keys).await
    }
    async fn delete_lines(&self, batch: &BatchId) -> Result<u64, LedgerError> {
        self.inner.delete_lines(batch).await
    }
    async fn stranded(&self, limit: u32) -> Result<Vec<BatchId>, LedgerError> {
        self.inner.stranded(limit).await
    }
    async fn checkpoint(
        &self,
        results: &[LineResult],
    ) -> Result<Vec<Option<RecordedLine>>, LedgerError> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        if self.split && call == 0 {
            assert!(results.len() > 1, "exercise the per-result fallback");
            return Err(LedgerError::Backend(CatalogBackendError::new(
                BackendFailure::NonRetryable,
                "injected refusal before commit",
            )));
        }
        let recorded = self.inner.checkpoint(results).await?;
        if call == usize::from(self.split) {
            assert!(recorded.iter().any(Option::is_some));
            return Err(LedgerError::Backend(CatalogBackendError::new(
                BackendFailure::Retryable,
                "injected lost COMMIT reply",
            )));
        }
        Ok(recorded)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn committed_spills_survive_a_lost_checkpoint_reply() {
    let stack = regression_stack().await;
    for split in [false, true] {
        let name = format!("lost_{}", random_token(&OpensslRandom).unwrap());
        let mut scenario = stack.gateway.scenario(&name, &stack.transport()).await;
        let queue = scenario.park();
        scenario.config["results"]["spill_threshold_bytes"] = 16.into();
        scenario.config["results"]["collectors"] = 1.into();
        let calls = Arc::new(AtomicUsize::new(0));
        let worker = scenario
            .worker_with(|deps| {
                deps.ledger = Box::new(LostCheckpointReply {
                    inner: scenario.catalog.clone(),
                    calls: Arc::clone(&calls),
                    split,
                });
            })
            .await;
        let batch = create(&scenario, &input(&name, 3)).await;
        let mut upstream = Upstream::new(stack.redis_port, &scenario, &queue).await;
        wait_for("three queued requests", async || {
            upstream.queued().await.len() == 3
        })
        .await;
        let tokens: BTreeMap<String, String> = upstream.take().await.into_iter().collect();
        let ids: Vec<_> = (0..3)
            .map(|n| {
                BatchRequestId::derive(&batch.id, &format!("{name}-{n}"))
                    .as_str()
                    .to_owned()
            })
            .collect();
        let body = serde_json::json!({"text": "x".repeat(64)}).to_string();
        upstream
            .push(
                ids[..2]
                    .iter()
                    .map(|id| {
                        serde_json::json!({
                            "id": id, "status_code": 200,
                            "request_token": tokens[id], "payload": body,
                        })
                        .to_string()
                    })
                    .collect(),
            )
            .await;
        wait_for("two committed results after the lost reply", async || {
            calls.load(Ordering::SeqCst) >= if split { 3 } else { 1 }
                && scenario.lines_in(&batch.id, "done").await == 2
        })
        .await;
        // The single collector must finish its error handling before taking
        // this last result, so finalization cannot race ahead of the bug.
        upstream.push(vec![ok(&ids[2], &tokens[&ids[2]])]).await;
        let batch = scenario.terminal(&batch.id, WAIT).await;
        assert_eq!(batch.status, BatchStatus::Completed, "{batch:?}");
        assert_eq!(batch.request_counts.completed, 3, "{batch:?}");
        assert_eq!(batch.request_counts.failed, 0);
        let output = stack
            .gateway
            .read_lines(batch.output_file_id.as_ref().unwrap())
            .await;
        assert_eq!(output.len(), 3);
        for line in &output[..2] {
            assert!(line.error.is_none(), "{line:?}");
            assert_eq!(line.response.as_ref().unwrap().body.get(), body);
        }
        worker.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_requests_carry_the_authenticated_tenant_for_quota_gates() {
    let mut stack = regression_stack().await;
    for tenant in ["tenant-a", "tenant-b"] {
        stack.gateway.owner = StateOwner::from_trusted_parts(tenant, "issuer", "alice").unwrap();
        for (label, configured, expected, trace_headers) in [
            ("default", None, Some("userid"), true),
            (
                "custom",
                Some(serde_json::json!("tenant.id")),
                Some("tenant.id"),
                false,
            ),
            ("disabled", Some(serde_json::Value::Null), None, true),
        ] {
            let name = format!("m_{}", random_token(&OpensslRandom).unwrap());
            let mut scenario = stack.gateway.scenario(&name, &stack.transport()).await;
            let queue = scenario.park();
            if let Some(key) = configured {
                scenario.config["dispatch"]["tenant_metadata_key"] = key;
            }
            scenario.config["dispatch"]["trace_context_headers"] = trace_headers.into();
            let worker = scenario.worker().await;
            let trace = batch_gateway_core::trace_context::TraceContext::from_stored(
                "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
                None,
            )
            .unwrap();
            let batch = scenario
                .create_traced(
                    &input(&name, 2),
                    "24h",
                    PassThroughHeaders::default(),
                    Some(trace),
                )
                .await;
            let mut upstream = Upstream::new(stack.redis_port, &scenario, &queue).await;
            wait_for("two requests with tenant metadata", async || {
                upstream.queued().await.len() == 2
            })
            .await;
            let members: Vec<String> = upstream.conn.zrange(&queue, 0, -1).await.unwrap();
            for member in members {
                let envelope: serde_json::Value = serde_json::from_str(&member).unwrap();
                let metadata = envelope["data"]["metadata"].as_object().unwrap();
                assert!(metadata.contains_key("traceparent"), "{label}: {member}");
                assert_eq!(
                    envelope["data"]["headers"].get("traceparent").is_some(),
                    trace_headers
                );
                for key in ["userid", "tenant.id"] {
                    assert_eq!(
                        metadata.get(key).and_then(serde_json::Value::as_str),
                        expected.filter(|expected| *expected == key).map(|_| tenant),
                        "{label}: {member}"
                    );
                    assert!(
                        envelope["data"]["headers"].get(key).is_none(),
                        "tenant metadata must not become an HTTP header"
                    );
                }
            }
            upstream.answer_all().await;
            assert_eq!(
                scenario.terminal(&batch.id, WAIT).await.status,
                BatchStatus::Completed
            );
            worker.stop().await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn batch_usage_survives_duplicate_results_and_finalization_takeover() {
    let stack = regression_stack().await;
    for threshold in [16, 1_048_576] {
        let name = format!("usage_{}", random_token(&OpensslRandom).unwrap());
        let mut scenario = stack.gateway.scenario(&name, &stack.transport()).await;
        scenario.config["results"]["spill_threshold_bytes"] = threshold.into();
        let queue = scenario.park();
        let after_create = Gate::closed();
        let crashing = scenario
            .worker_with(|deps| {
                deps.files = Box::new(GatedFiles {
                    inner: stack.gateway.files.clone(),
                    before_create: Gate::open(),
                    after_create: after_create.clone(),
                });
            })
            .await;
        let batch = create(&scenario, &input(&name, 2)).await;
        let mut upstream = Upstream::new(stack.redis_port, &scenario, &queue).await;
        wait_for("two queued requests", async || {
            upstream.queued().await.len() == 2
        })
        .await;
        let tokens: BTreeMap<_, _> = upstream.take().await.into_iter().collect();
        let ids: Vec<_> = (0..2)
            .map(|i| BatchRequestId::derive(&batch.id, &format!("{name}-{i}")).to_string())
            .collect();
        let response = |id: &str, body: serde_json::Value| {
            serde_json::json!({
            "id": id, "request_token": tokens[id], "status_code": 200, "payload": body.to_string(),
        }).to_string()
        };
        upstream.push(vec![response(&ids[0], serde_json::json!({"usage": {
            "prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15,
            "prompt_tokens_details": {"cached_tokens": 3}, "completion_tokens_details": {"reasoning_tokens": 2}
        }}))]).await;
        wait_for("first canonical result", async || {
            scenario.lines_in(&batch.id, "done").await == 1
        })
        .await;
        upstream
            .push(vec![
                response(
                    &ids[0],
                    serde_json::json!({"usage": {"input_tokens": 999, "output_tokens": 999}}),
                ),
                response(
                    &ids[1],
                    serde_json::json!({"usage": {"input_tokens": 2, "output_tokens": 3}}),
                ),
            ])
            .await;
        wait_for("output created before terminal commit", async || {
            after_create.entered() == 1
        })
        .await;
        assert_eq!(scenario.get(&batch.id).await.usage, None);
        crashing.kill().await;
        let successor = scenario.worker().await;
        let finished = scenario.terminal(&batch.id, WAIT).await;
        assert_eq!(finished.status, BatchStatus::Completed);
        let usage = finished.usage.unwrap();
        assert_eq!(
            (usage.input_tokens, usage.output_tokens, usage.total_tokens),
            (12, 8, 20)
        );
        assert_eq!(usage.input_tokens_details.cached_tokens, 3);
        assert_eq!(usage.output_tokens_details.reasoning_tokens, 2);
        wait_for("ledger reclaimed", async || {
            scenario.lines_in(&batch.id, "done").await == 0
        })
        .await;
        assert_eq!(scenario.get(&batch.id).await.usage, Some(usage));
        let wire =
            batch_gateway_core::batches::contracts::Batch::from(scenario.get(&batch.id).await);
        assert_eq!(wire.usage, Some(usage));
        successor.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn batch_usage_distinguishes_missing_usage_from_cancelled_work() {
    let stack = regression_stack().await;
    for cancel in [false, true] {
        let name = format!("upart_{}", random_token(&OpensslRandom).unwrap());
        let mut scenario = stack.gateway.scenario(&name, &stack.transport()).await;
        let queue = scenario.park();
        let worker = scenario.worker().await;
        let batch = create(&scenario, &input(&name, 2)).await;
        let mut upstream = Upstream::new(stack.redis_port, &scenario, &queue).await;
        wait_for("two queued requests", async || {
            upstream.queued().await.len() == 2
        })
        .await;
        let requests = upstream.take().await;
        let (id, token) = &requests[0];
        upstream
            .push(vec![
                serde_json::json!({
                    "id": id, "request_token": token, "status_code": 200,
                    "payload": "{\"usage\":{\"prompt_tokens\":7,\"total_tokens\":7}}",
                })
                .to_string(),
            ])
            .await;
        wait_for("first result", async || {
            scenario.lines_in(&batch.id, "done").await == 1
        })
        .await;
        if cancel {
            scenario
                .service
                .cancel(&stack.gateway.owner, &batch.id)
                .await
                .unwrap();
        } else {
            let (id, token) = &requests[1];
            upstream.push(vec![ok(id, token)]).await;
        }
        let finished = scenario.terminal(&batch.id, WAIT).await;
        if cancel {
            assert_eq!(finished.status, BatchStatus::Cancelled);
            assert_eq!(finished.usage.unwrap().total_tokens, 7);
        } else {
            assert_eq!(finished.status, BatchStatus::Completed);
            assert_eq!(
                finished.usage, None,
                "one successful response has unknown usage"
            );
        }
        worker.stop().await;
    }
}

/// A signed GCS URL of `object`, signed now for `lifetime` seconds.
async fn signed_url(gateway: &Gateway, object: &str, lifetime: u64) -> String {
    let date: String =
        sqlx::query_scalar(r#"SELECT to_char(now() AT TIME ZONE 'UTC', 'YYYYMMDD"T"HH24MISS"Z"')"#)
            .fetch_one(&gateway.pool)
            .await
            .unwrap();
    format!(
        "https://storage.googleapis.com/bkt/{object}?X-Goog-Algorithm=GOOG4-RSA-SHA256&X-Goog-Credential=sa%2Fscope&X-Goog-Date={date}&X-Goog-Expires={lifetime}&X-Goog-SignedHeaders=host&X-Goog-Signature={}",
        "ab".repeat(256)
    )
}

/// A transcription request line of `model` for `file`.
fn transcription(custom_id: &str, model: &str, file: &str) -> String {
    serde_json::json!({
        "custom_id": custom_id, "method": "POST", "url": TRANSCRIPTIONS,
        "body": {"model": model, "file": file, "language": "en"},
    })
    .to_string()
        + "\n"
}

async fn create_transcriptions(scenario: &Scenario<'_>, text: &str) -> BatchInfo {
    scenario
        .create_on(
            TRANSCRIPTIONS,
            text,
            "24h",
            PassThroughHeaders::default(),
            None,
        )
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_gcs_urls_are_queued_for_the_provider_and_short_ones_fail_alone() {
    let stack = regression_stack().await;
    let mut scenario = stack.gateway.scenario("gcs", &stack.transport()).await;
    let queue = scenario.park();
    scenario.config["routing"]["models"][MODEL]["provider"] = "whisper".into();
    scenario.config["routing"]["models"]["bare"] = serde_json::json!({"queue": queue});
    let long = signed_url(&stack.gateway, "a.wav", 172_800).await;
    let short = signed_url(&stack.gateway, "b.wav", 3_600).await;
    let text = [
        transcription("long", MODEL, &long),
        transcription("short", MODEL, &short),
        transcription("s3", MODEL, "s3://media/c.wav"),
        transcription("bare", "bare", &long),
        transcription("unknown", "nowhere", &long),
    ]
    .concat();

    let mut admin = stack.redis().await;
    let _: () = redis::cmd("REPLICAOF")
        .arg("127.0.0.1")
        .arg(1)
        .query_async(&mut admin)
        .await
        .unwrap();
    let worker = scenario.worker().await;
    let batch = create_transcriptions(&scenario, &text).await;
    wait_for("refused submissions", async || {
        worker.count("submits_unknown") >= 4
    })
    .await;
    let _: () = redis::cmd("REPLICAOF")
        .arg("NO")
        .arg("ONE")
        .query_async(&mut admin)
        .await
        .unwrap();
    wait_for("both sendable lines enqueued", async || {
        scenario.lines_in(&batch.id, "enqueued").await == 2
    })
    .await;

    let mut upstream = Upstream::new(stack.redis_port, &scenario, &queue).await;
    let queued = upstream.envelopes(&scenario, &batch.id).await;
    assert_eq!(queued.keys().collect::<Vec<_>>(), ["long", "s3"]);
    assert_eq!(
        queued["long"]["payload"],
        serde_json::json!({"model": MODEL, "gcs_uri": long, "language": "en"}),
        "a resubmitted line is still rewritten"
    );
    assert_eq!(queued["long"]["metadata"]["provider"], "whisper");
    assert_eq!(queued["long"]["metadata"]["userid"], TENANT);
    assert_eq!(queued["long"]["endpoint"], TRANSCRIPTIONS);
    assert_eq!(
        queued["s3"]["payload"],
        serde_json::json!({"model": MODEL, "file": "s3://media/c.wav", "language": "en"})
    );
    assert_eq!(queued["s3"]["metadata"].get("provider"), None);

    assert_eq!(upstream.answer_all().await, 2);
    let batch = scenario.terminal(&batch.id, WAIT).await;
    assert_eq!(batch.status, BatchStatus::Completed, "{batch:?}");
    assert_eq!(
        batch.request_counts,
        RequestCounts {
            total: 5,
            completed: 2,
            failed: 3
        }
    );
    let errors: BTreeMap<String, (String, String)> = stack
        .gateway
        .read_lines(batch.error_file_id.as_ref().unwrap())
        .await
        .into_iter()
        .map(|line| {
            let error = line.error.unwrap();
            (line.custom_id, (error.code, error.message))
        })
        .collect();
    assert_eq!(errors["short"].0, "invalid_request_error");
    assert!(
        errors["short"]
            .1
            .contains("expires before the batch deadline")
    );
    assert_eq!(errors["bare"].0, "invalid_request_error");
    assert!(errors["bare"].1.contains("no provider"));
    assert_eq!(errors["unknown"].0, "model_not_found");
    assert!(
        errors
            .values()
            .all(|(_, message)| !message.contains("https://")),
        "{errors:?}"
    );
    worker.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn media_outside_the_tenant_folder_or_the_host_list_fails_the_batch() {
    let stack = regression_stack().await;
    let mut scenario = stack.gateway.scenario("media", &stack.transport()).await;
    let queue = scenario.park();
    scenario.config["routing"]["models"][MODEL]["provider"] = "whisper".into();
    let worker = scenario
        .worker_with(|deps| {
            deps.files_bucket = Some(FilesBucket {
                bucket: "files".to_owned(),
                prefix: Some("pfx".to_owned()),
            });
        })
        .await;
    let own = format!("s3://files/pfx/{}/a.wav", tenant_folder(TENANT));
    let other = format!("s3://files/pfx/{}/a.wav", tenant_folder("other"));
    let evil = signed_url(&stack.gateway, "a.wav", 172_800)
        .await
        .replace("storage.googleapis.com", "evil.example");
    let text = [
        transcription("own", MODEL, &own),
        transcription("other", MODEL, &other),
        transcription("evil", MODEL, &evil),
    ]
    .concat();
    let batch = create_transcriptions(&scenario, &text).await;
    let batch = scenario.terminal(&batch.id, WAIT).await;
    assert_eq!(batch.status, BatchStatus::Failed, "{batch:?}");
    let errors = batch.errors;
    assert_eq!(
        errors
            .iter()
            .map(|error| (error.line, error.code.as_str(), error.param.as_deref()))
            .collect::<Vec<_>>(),
        [
            (Some(2), "invalid_media", Some("body")),
            (Some(3), "invalid_media", Some("body")),
        ]
    );
    assert!(errors[0].message.contains("outside this tenant's files"));
    assert!(errors[1].message.contains("gcs_signed_url_hosts"));
    assert!(!errors[1].message.contains("evil.example"));
    let mut upstream = Upstream::new(stack.redis_port, &scenario, &queue).await;
    assert!(upstream.queued().await.is_empty());

    let batch = create_transcriptions(&scenario, &transcription("own", MODEL, &own)).await;
    wait_for("the tenant's own file queued", async || {
        upstream.queued().await.len() == 1
    })
    .await;
    upstream.answer_all().await;
    assert_eq!(
        scenario.terminal(&batch.id, WAIT).await.status,
        BatchStatus::Completed
    );
    worker.stop().await;
}
