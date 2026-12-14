//! The Postgres worker catalog against a real Postgres: claims, leases,
//! epoch and status fencing, every transition, finalization attempts, every
//! ledger statement, first-wins checkpoints under concurrency, cleanup
//! sweeps, constraints and index use.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    reason = "test helpers outside #[test] functions fail loudly"
)]

mod common;

use std::{collections::BTreeSet, sync::Arc, time::Duration};

use batch_gateway_core::{
    batches::{
        catalog::{BatchCatalog as _, NewBatch},
        contracts::{BatchInputTokensDetails, BatchOutputTokensDetails, BatchUsage},
        ledger::{
            BATCH_CANCELLED, BATCH_EXPIRED, BatchLedger as _, BatchRequestId, DispatchCursor,
            DispatchToken, Enqueued, FinishedKind, LedgerProgress, LedgerSummary, LineOutcome,
            LineResult, LineSpan, NewLine, PrefixHash, RecordedLine, ResponseBody, TokenAssignment,
        },
        model::{
            BatchErrorEntry, BatchId, BatchListLimit, BatchListQuery, BatchStatus, RequestCounts,
        },
        ownership::{
            BatchLease, BatchOwnership as _, BatchResults, OwnedBatch, OwnershipError,
            TerminalStatus, Transition, WorkerId,
        },
    },
    ids::OpensslRandom,
    owner::StateOwner,
    sealing::SealedBytes,
    secret::Secret,
};
use batch_gateway_postgres::{
    batches::{PostgresBatchCatalog, worker::PostgresWorkerCatalog},
    pool::{PostgresSettings, SslMode},
};
use common::{Postgres, fid, owner};
use sqlx::AssertSqlSafe;
use tokio::task::JoinSet;

const TTL: Duration = Duration::from_secs(60);

fn bid(n: u32) -> BatchId {
    format!("batch_{n:032x}").parse().unwrap()
}

fn worker() -> WorkerId {
    WorkerId::generate(&OpensslRandom).unwrap()
}

fn token() -> DispatchToken {
    DispatchToken::generate(&OpensslRandom).unwrap()
}

/// Both catalogs over one fresh batches table.
struct Harness {
    pg: Postgres,
    batches: PostgresBatchCatalog,
    worker: Arc<PostgresWorkerCatalog>,
    alice: StateOwner,
}

impl Harness {
    async fn new() -> Self {
        let pg = Postgres::start().await;
        let table = pg.migrated("worker").await.batches;
        let batches = PostgresBatchCatalog::new(pg.db.clone(), table.clone());
        let worker = Arc::new(PostgresWorkerCatalog::new(pg.db.clone(), table));
        Self {
            pg,
            batches,
            worker,
            alice: owner("t1", "alice"),
        }
    }

    fn table(&self) -> String {
        self.batches.table().as_str().to_owned()
    }

    /// Create batch `n` with window `window`.
    async fn create(&self, n: u32, window: &str) {
        self.batches
            .create(&NewBatch {
                id: bid(n),
                owner: self.alice.clone(),
                endpoint: "/v1/chat/completions".parse().unwrap(),
                input_file_id: fid(n),
                completion_window: window.parse().unwrap(),
                metadata: None,
                output_expires_after: None,
                sealed_headers: SealedBytes::from_stored(format!("sealed-{n}").into_bytes()),
                trace_context: None,
            })
            .await
            .unwrap();
    }

    /// Run SQL; `{b}` is the batches table and `{r}` its ledger.
    async fn exec(&self, sql: &str) {
        let table = self.table();
        sqlx::raw_sql(AssertSqlSafe(
            sql.replace("{b}", &table)
                .replace("{r}", &format!("{table}_req")),
        ))
        .execute(&self.pg.pool)
        .await
        .unwrap();
    }

    /// Run SQL and report whether it succeeded.
    async fn try_exec(&self, sql: &str) -> bool {
        let table = self.table();
        sqlx::raw_sql(AssertSqlSafe(
            sql.replace("{b}", &table)
                .replace("{r}", &format!("{table}_req")),
        ))
        .execute(&self.pg.pool)
        .await
        .is_ok()
    }

    /// `(status, worker_id, epoch, completed, failed, has headers)` of `id`.
    async fn row(&self, id: &BatchId) -> (String, Option<String>, i64, i64, i64, bool) {
        sqlx::query_as(AssertSqlSafe(format!(
            "SELECT status, worker_id, epoch, completed_requests, failed_requests, \
                    pass_through_headers IS NOT NULL FROM {} WHERE id = $1",
            self.table()
        )))
        .bind(id.as_str())
        .fetch_one(&self.pg.pool)
        .await
        .unwrap()
    }

    /// Claim exactly the batches `expected`, in that order.
    async fn claim(&self, worker: &WorkerId, limit: u32) -> Vec<OwnedBatch> {
        self.worker.claim(worker, TTL, limit).await.unwrap()
    }

    /// Create batch `n`, claim it alone and start it with `lines` lines.
    async fn started(&self, n: u32, lines: u64) -> BatchLease {
        self.create(n, "24h").await;
        let w = worker();
        let claimed = self.claim(&w, 100).await;
        let owned = claimed
            .into_iter()
            .find(|owned| owned.info.id == bid(n))
            .unwrap();
        self.worker
            .insert_lines(&bid(n), &new_lines(n, lines))
            .await
            .unwrap();
        self.worker
            .transition(&owned.lease, &Transition::Start { total: lines })
            .await
            .unwrap();
        owned.lease
    }
}

fn new_lines(n: u32, count: u64) -> Vec<NewLine> {
    (0..count)
        .map(|ordinal| NewLine {
            ordinal,
            custom_id: format!("c{ordinal}"),
            request_id: BatchRequestId::derive(&bid(n), &format!("c{ordinal}")),
            model: (ordinal % 2 == 0).then(|| "m".to_owned()),
            prefix_hash: PrefixHash::NONE,
            span: LineSpan {
                offset: ordinal * 10,
                length: 9,
            },
        })
        .collect()
}

/// The position just after line `ordinal`.
fn after(ordinal: u64) -> DispatchCursor {
    DispatchCursor {
        model: ordinal.is_multiple_of(2).then(|| "m".to_owned()),
        prefix_hash: PrefixHash::NONE,
        ordinal,
    }
}

fn ok(body: &str) -> LineOutcome {
    LineOutcome::Response {
        status_code: 200,
        request_id: "up".to_owned(),
        body: ResponseBody::Inline(body.as_bytes().to_vec().into()),
    }
}

fn failed(status_code: u16) -> LineOutcome {
    LineOutcome::Response {
        status_code,
        request_id: "up".to_owned(),
        body: ResponseBody::Inline(b"{\"error\":{}}".to_vec().into()),
    }
}

fn error(code: &str) -> LineOutcome {
    LineOutcome::Error {
        code: code.to_owned(),
        message: format!("{code} happened"),
    }
}

/// Assign a token to every pending line of `batch` and enqueue them,
/// returning their keys in ordinal order.
async fn enqueue_all(h: &Harness, batch: &BatchId) -> Vec<(BatchRequestId, DispatchToken)> {
    let mut lines = h.worker.dispatchable(batch, None, 10_000).await.unwrap();
    lines.sort_by_key(|line| line.ordinal);
    let assignments: Vec<TokenAssignment> = lines
        .iter()
        .map(|line| TokenAssignment {
            ordinal: line.ordinal,
            current: None,
            next: token(),
        })
        .collect();
    let assigned = h.worker.assign(batch, &assignments).await.unwrap();
    assert_eq!(assigned.len(), lines.len());
    let enqueued: Vec<Enqueued> = assignments
        .iter()
        .map(|a| Enqueued {
            ordinal: a.ordinal,
            token: a.next.clone(),
        })
        .collect();
    h.worker.mark_enqueued(batch, &enqueued).await.unwrap();
    lines
        .into_iter()
        .zip(assignments)
        .map(|(line, a)| (line.request_id, a.next))
        .collect()
}

#[tokio::test]
async fn claims_take_unowned_batches_earliest_deadline_first() {
    let h = Harness::new().await;
    h.create(1, "48h").await;
    h.create(2, "1h").await;
    h.create(3, "24h").await;
    h.create(4, "24h").await;
    h.exec("UPDATE {b} SET status = 'completed', completed_at = created_at WHERE id = 'batch_00000000000000000000000000000004'").await;
    let w = worker();
    let claimed = h.claim(&w, 2).await;
    let ids: Vec<BatchId> = claimed.iter().map(|o| o.info.id.clone()).collect();
    assert_eq!(ids, [bid(2), bid(3)]);
    for owned in &claimed {
        assert_eq!(owned.lease.worker, w);
        assert_eq!(owned.lease.epoch, 1);
        assert_eq!(owned.owner, h.alice);
        assert_eq!(
            owned.sealed_headers.as_ref().unwrap().as_bytes(),
            format!(
                "sealed-{}",
                u32::from_str_radix(&owned.info.id.as_str()[6..], 16).unwrap()
            )
            .as_bytes()
        );
        assert!(owned.clock >= owned.info.timestamps.created_at);
        let (_, worker_id, epoch, ..) = h.row(&owned.info.id).await;
        assert_eq!((worker_id.as_deref(), epoch), (Some(w.as_str()), 1));
    }
    let lease: Option<i64> = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT lease_expires_at - floor(extract(epoch FROM now()))::bigint FROM {} WHERE id = $1",
        h.table()
    )))
    .bind(bid(2).as_str())
    .fetch_one(&h.pg.pool)
    .await
    .unwrap();
    assert!((59..=60).contains(&lease.unwrap()), "{lease:?}");
    let rest = h.claim(&worker(), 10).await;
    assert_eq!(
        rest.iter().map(|o| o.info.id.clone()).collect::<Vec<_>>(),
        [bid(1)],
        "owned and terminal batches are not claimed"
    );
    assert!(h.claim(&worker(), 10).await.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_claims_are_disjoint() {
    let h = Harness::new().await;
    for n in 0..60 {
        h.create(n, "24h").await;
    }
    let mut tasks = JoinSet::new();
    for _ in 0..6 {
        let catalog = Arc::clone(&h.worker);
        tasks.spawn(async move {
            let w = worker();
            catalog.claim(&w, TTL, 15).await.unwrap()
        });
    }
    let mut seen = BTreeSet::new();
    let mut total = 0;
    while let Some(claimed) = tasks.join_next().await {
        let claimed = claimed.unwrap();
        assert!(
            claimed.len() <= 15,
            "a claim took {} batches",
            claimed.len()
        );
        for owned in claimed {
            total += 1;
            assert!(
                seen.insert(owned.info.id.clone()),
                "claimed twice: {}",
                owned.info.id
            );
        }
    }
    let rest = h.claim(&worker(), 100).await;
    for owned in rest {
        total += 1;
        assert!(seen.insert(owned.info.id));
    }
    assert!(h.claim(&worker(), 100).await.is_empty());
    assert_eq!(total, 60);
    assert_eq!(seen.len(), 60);
}

#[tokio::test]
async fn an_unreadable_batch_is_failed_and_the_rest_are_claimed() {
    let h = Harness::new().await;
    h.create(1, "1h").await;
    h.create(2, "24h").await;
    let metadata = (0..17)
        .map(|i| format!("\"k{i}\":\"v\""))
        .collect::<Vec<_>>()
        .join(",");
    h.exec(&format!(
        "UPDATE {{b}} SET metadata = '{{{metadata}}}'::jsonb WHERE id = '{}'",
        bid(1)
    ))
    .await;
    let w = worker();
    let claimed = h.claim(&w, 10).await;
    assert_eq!(
        claimed
            .iter()
            .map(|o| o.info.id.clone())
            .collect::<Vec<_>>(),
        [bid(2)],
        "a healthy batch behind an unreadable one is still claimed"
    );
    let (status, worker_id, epoch, ..) = h.row(&bid(1)).await;
    assert_eq!(
        (status.as_str(), worker_id, epoch),
        ("failed", None, 2),
        "the unreadable batch is failed and released"
    );
    let (code, failed): (String, bool) = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT errors->0->>'code', failed_at IS NOT NULL FROM {} WHERE id = $1",
        h.table()
    )))
    .bind(bid(1).as_str())
    .fetch_one(&h.pg.pool)
    .await
    .unwrap();
    assert_eq!((code.as_str(), failed), ("batch_unreadable", true));
    assert!(h.claim(&worker(), 10).await.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn opposite_order_ledger_writes_do_not_deadlock() {
    let h = Harness::new().await;
    h.started(1, 400).await;
    for _ in 0..20 {
        let lines = h.worker.dispatchable(&bid(1), None, 10_000).await.unwrap();
        let forward: Vec<TokenAssignment> = lines
            .iter()
            .map(|line| TokenAssignment {
                ordinal: line.ordinal,
                current: line.token.clone(),
                next: token(),
            })
            .collect();
        let backward: Vec<TokenAssignment> = lines
            .iter()
            .rev()
            .map(|line| TokenAssignment {
                ordinal: line.ordinal,
                current: line.token.clone(),
                next: token(),
            })
            .collect();
        let (a, b) = (Arc::clone(&h.worker), Arc::clone(&h.worker));
        let first = tokio::spawn(async move { a.assign(&bid(1), &forward).await });
        let second = tokio::spawn(async move { b.assign(&bid(1), &backward).await });
        let (first, second) = (first.await.unwrap(), second.await.unwrap());
        let (first, second) = (first.unwrap(), second.unwrap());
        let mut all: Vec<u64> = first.into_iter().chain(second).collect();
        all.sort_unstable();
        assert_eq!(
            all,
            (0..400).collect::<Vec<_>>(),
            "every line takes exactly one of the two tokens"
        );
        let held = h.worker.dispatchable(&bid(1), None, 10_000).await.unwrap();
        let forward: Vec<Enqueued> = held
            .iter()
            .map(|line| Enqueued {
                ordinal: line.ordinal,
                token: line.token.clone().unwrap(),
            })
            .collect();
        let backward: Vec<Enqueued> = forward.iter().rev().cloned().collect();
        let (a, b) = (Arc::clone(&h.worker), Arc::clone(&h.worker));
        let first = tokio::spawn(async move { a.mark_enqueued(&bid(1), &forward).await });
        let second = tokio::spawn(async move { b.mark_enqueued(&bid(1), &backward).await });
        let moved = first.await.unwrap().unwrap() + second.await.unwrap().unwrap();
        assert_eq!(moved, 400);
        h.exec("UPDATE {r} SET state = 'assigned'").await;
    }
}

#[tokio::test]
async fn lapsed_leases_are_taken_over_and_the_old_owner_is_fenced() {
    let h = Harness::new().await;
    h.create(1, "24h").await;
    let (first, second) = (worker(), worker());
    let claimed = h.claim(&first, 1).await.remove(0);
    assert_eq!(claimed.takeovers, 0, "a first claim is no takeover");
    let old = claimed.lease;
    assert!(
        h.claim(&second, 1).await.is_empty(),
        "a live lease is respected"
    );
    h.exec("UPDATE {b} SET lease_expires_at = floor(extract(epoch FROM now()))::bigint - 1")
        .await;
    let taken = h.claim(&second, 1).await.remove(0);
    assert_eq!(taken.takeovers, 1);
    let new = taken.lease;
    assert_eq!(new.epoch, 2);
    assert_eq!(new.worker, second);

    assert!(matches!(
        h.worker.renew(&old, TTL).await,
        Err(OwnershipError::Lost)
    ));
    assert!(matches!(
        h.worker
            .transition(&old, &Transition::Start { total: 1 })
            .await,
        Err(OwnershipError::Lost)
    ));
    assert!(matches!(
        h.worker.release(&old).await,
        Err(OwnershipError::Lost)
    ));
    assert!(matches!(
        h.worker.begin_finalize_attempt(&old).await,
        Err(OwnershipError::Lost)
    ));
    let stale_same_worker = BatchLease {
        worker: second.clone(),
        epoch: 1,
        ..new.clone()
    };
    assert!(matches!(
        h.worker
            .transition(&stale_same_worker, &Transition::Start { total: 1 })
            .await,
        Err(OwnershipError::Lost)
    ));
    assert_eq!(h.row(&bid(1)).await.0, "validating");

    let status = h.worker.renew(&new, TTL).await.unwrap();
    assert_eq!(status.status, BatchStatus::Validating);
    h.worker.release(&new).await.unwrap();
    assert_eq!(h.row(&bid(1)).await.1, None);
    assert_eq!(h.row(&bid(1)).await.2, 3, "release bumps the epoch");
    assert!(matches!(
        h.worker.renew(&new, TTL).await,
        Err(OwnershipError::Lost)
    ));
    let again = h.claim(&first, 1).await.remove(0);
    assert_eq!(again.lease.epoch, 4);
    assert_eq!(again.takeovers, 1, "a released batch is no takeover");
    h.exec("UPDATE {b} SET lease_expires_at = floor(extract(epoch FROM now()))::bigint - 1")
        .await;
    assert_eq!(h.claim(&second, 1).await.remove(0).takeovers, 2);
}

#[tokio::test]
async fn a_release_right_after_the_server_drops_its_sessions_is_retried() {
    let h = Harness::new().await;
    h.create(1, "24h").await;
    let lease = h.claim(&worker(), 1).await.remove(0).lease;
    h.pg.terminate_other_sessions().await;
    h.worker.release(&lease).await.unwrap();
    assert_eq!(h.row(&bid(1)).await.1, None);
    assert_eq!(h.row(&bid(1)).await.2, 2, "release bumps the epoch");
    assert_eq!(
        h.claim(&worker(), 1).await.remove(0).takeovers,
        0,
        "a released batch is no takeover"
    );
}

#[tokio::test]
async fn transitions_are_fenced_on_status() {
    let h = Harness::new().await;
    h.create(1, "24h").await;
    let lease = h.claim(&worker(), 1).await.remove(0).lease;
    assert!(matches!(
        h.worker.transition(&lease, &Transition::Finalize).await,
        Err(OwnershipError::StatusChanged {
            status: BatchStatus::Validating
        })
    ));
    h.batches.request_cancel(&h.alice, &bid(1)).await.unwrap();
    assert!(matches!(
        h.worker
            .transition(&lease, &Transition::Start { total: 3 })
            .await,
        Err(OwnershipError::StatusChanged {
            status: BatchStatus::Cancelling
        })
    ));
    let renewed = h.worker.renew(&lease, TTL).await.unwrap();
    assert_eq!(renewed.status, BatchStatus::Cancelling);
    let cancelled = h
        .worker
        .transition(
            &lease,
            &Transition::Cancel {
                results: BatchResults::default(),
            },
        )
        .await
        .unwrap();
    assert_eq!(cancelled.status, BatchStatus::Cancelled);
    assert!(cancelled.timestamps.cancelled_at >= cancelled.timestamps.cancelling_at);
    let (status, worker_id, epoch, _, _, headers) = h.row(&bid(1)).await;
    assert_eq!(
        (status.as_str(), worker_id, epoch, headers),
        ("cancelled", None, 2, false)
    );
    assert!(matches!(
        h.worker.renew(&lease, TTL).await,
        Err(OwnershipError::Lost)
    ));
    assert!(matches!(
        h.worker.transition(&lease, &Transition::Finalize).await,
        Err(OwnershipError::Lost)
    ));
}

#[tokio::test]
async fn every_transition_writes_its_status_and_timestamps() {
    let h = Harness::new().await;
    let h = &h;
    let run = |n: u32| async move {
        h.create(n, "24h").await;
        h.claim(&worker(), 1).await.remove(0).lease
    };

    let lease = run(1).await;
    let failed = h
        .worker
        .transition(
            &lease,
            &Transition::Fail {
                errors: vec![BatchErrorEntry {
                    code: "invalid_json_line".to_owned(),
                    message: "bad \u{0} line".to_owned(),
                    param: None,
                    line: Some(4),
                }],
            },
        )
        .await
        .unwrap();
    assert_eq!(failed.status, BatchStatus::Failed);
    assert!(failed.timestamps.failed_at.is_some());
    assert_eq!(failed.errors[0].message, "bad \u{fffd} line");
    assert_eq!(failed.errors[0].line, Some(4));
    let (_, worker_id, _, _, _, headers) = h.row(&bid(1)).await;
    assert_eq!((worker_id, headers), (None, false));

    let lease = run(2).await;
    let expired = h
        .worker
        .transition(&lease, &Transition::ExpireUnstarted)
        .await
        .unwrap();
    assert_eq!(expired.status, BatchStatus::Expired);
    assert!(expired.timestamps.expired_at.is_some());
    assert_eq!(expired.timestamps.in_progress_at, None);

    for (n, terminal) in [(3, TerminalStatus::Completed), (4, TerminalStatus::Expired)] {
        let lease = run(n).await;
        let started = h
            .worker
            .transition(&lease, &Transition::Start { total: 5 })
            .await
            .unwrap();
        assert_eq!(started.status, BatchStatus::InProgress);
        assert_eq!(started.request_counts.total, 5);
        assert!(started.timestamps.in_progress_at >= Some(started.timestamps.created_at));
        let finalizing = h
            .worker
            .transition(&lease, &Transition::Finalize)
            .await
            .unwrap();
        assert!(finalizing.timestamps.finalizing_at >= started.timestamps.in_progress_at);
        let results = BatchResults {
            usage: None,
            output_file_id: Some(fid(100 + n)),
            error_file_id: (n == 4).then(|| fid(200 + n)),
            counts: RequestCounts {
                total: 5,
                completed: 4,
                failed: 1,
            },
        };
        let done = h
            .worker
            .transition(
                &lease,
                &Transition::Finish {
                    status: terminal,
                    results: results.clone(),
                },
            )
            .await
            .unwrap();
        assert_eq!(
            done.status,
            match terminal {
                TerminalStatus::Completed => BatchStatus::Completed,
                TerminalStatus::Expired => BatchStatus::Expired,
            }
        );
        assert_eq!(done.output_file_id, results.output_file_id);
        assert_eq!(done.error_file_id, results.error_file_id);
        assert_eq!(done.request_counts, results.counts);
        let (_, worker_id, epoch, ..) = h.row(&bid(n)).await;
        assert_eq!((worker_id, epoch), (None, 2));
    }

    let lease = run(5).await;
    assert!(matches!(
        h.worker
            .transition(
                &lease,
                &Transition::Cancel {
                    results: BatchResults::default()
                }
            )
            .await,
        Err(OwnershipError::StatusChanged {
            status: BatchStatus::Validating
        })
    ));
}

#[tokio::test]
async fn timestamps_never_run_backwards() {
    let h = Harness::new().await;
    h.create(1, "24h").await;
    let lease = h.claim(&worker(), 1).await.remove(0).lease;
    h.exec("UPDATE {b} SET created_at = created_at + 100, expires_at = expires_at + 100")
        .await;
    let started = h
        .worker
        .transition(&lease, &Transition::Start { total: 1 })
        .await
        .unwrap();
    assert_eq!(
        started.timestamps.in_progress_at,
        Some(started.timestamps.created_at),
        "a clock behind the creation time stamps the creation time"
    );
    h.batches.request_cancel(&h.alice, &bid(1)).await.unwrap();
    let cancelled = h
        .worker
        .transition(
            &lease,
            &Transition::Cancel {
                results: BatchResults::default(),
            },
        )
        .await
        .unwrap();
    let at = cancelled.timestamps;
    assert!(at.cancelling_at >= at.in_progress_at);
    assert!(at.cancelled_at >= at.cancelling_at);
}

#[tokio::test]
async fn cancelling_and_expired_batches_without_a_live_owner_are_claimed() {
    let h = Harness::new().await;
    h.create(1, "24h").await;
    h.create(2, "24h").await;
    let w = worker();
    let leases: Vec<BatchLease> = h.claim(&w, 2).await.into_iter().map(|o| o.lease).collect();
    h.batches.request_cancel(&h.alice, &bid(1)).await.unwrap();
    h.exec("UPDATE {b} SET lease_expires_at = 1, created_at = 1, expires_at = 2")
        .await;
    let taken = h.claim(&worker(), 10).await;
    let statuses: Vec<(BatchId, BatchStatus)> = taken
        .iter()
        .map(|o| (o.info.id.clone(), o.info.status))
        .collect();
    assert_eq!(statuses.len(), 2);
    assert!(statuses.contains(&(bid(1), BatchStatus::Cancelling)));
    assert!(statuses.contains(&(bid(2), BatchStatus::Validating)));
    for owned in &taken {
        assert!(owned.clock >= owned.info.timestamps.expires_at);
        assert_eq!(owned.lease.epoch, 2);
    }
    for lease in leases {
        assert!(matches!(
            h.worker.renew(&lease, TTL).await,
            Err(OwnershipError::Lost)
        ));
    }
}

#[tokio::test]
async fn finalization_attempts_are_fenced_and_swept_after_grace() {
    let h = Harness::new().await;
    h.create(1, "24h").await;
    let lease = h.claim(&worker(), 1).await.remove(0).lease;
    assert!(matches!(
        h.worker.begin_finalize_attempt(&lease).await,
        Err(OwnershipError::StatusChanged {
            status: BatchStatus::Validating
        })
    ));
    h.worker
        .transition(&lease, &Transition::Start { total: 1 })
        .await
        .unwrap();
    h.worker
        .transition(&lease, &Transition::Finalize)
        .await
        .unwrap();
    h.worker.begin_finalize_attempt(&lease).await.unwrap();
    h.worker.begin_finalize_attempt(&lease).await.unwrap();
    assert!(
        h.worker
            .stale_finalize_attempts(Duration::ZERO, 10)
            .await
            .unwrap()
            .is_empty(),
        "attempts of running batches are never stale"
    );
    h.worker
        .transition(
            &lease,
            &Transition::Finish {
                status: TerminalStatus::Completed,
                results: BatchResults {
                    usage: None,
                    output_file_id: Some(fid(9)),
                    error_file_id: None,
                    counts: RequestCounts {
                        total: 1,
                        completed: 1,
                        failed: 0,
                    },
                },
            },
        )
        .await
        .unwrap();
    assert!(
        h.worker
            .stale_finalize_attempts(Duration::from_secs(3_600), 10)
            .await
            .unwrap()
            .is_empty(),
        "fresh attempts wait out the grace period"
    );
    h.exec("UPDATE {b}_fin SET started_at = started_at - 10")
        .await;
    let stale = h
        .worker
        .stale_finalize_attempts(Duration::from_secs(5), 10)
        .await
        .unwrap();
    assert_eq!(stale.len(), 1);
    assert_eq!(stale[0].batch, bid(1));
    assert_eq!(stale[0].epoch, lease.epoch);
    assert_eq!(stale[0].owner, h.alice);
    assert_eq!(stale[0].output_file_id, Some(fid(9)));
    assert_eq!(stale[0].error_file_id, None);
    h.worker
        .end_finalize_attempt(&bid(1), lease.epoch)
        .await
        .unwrap();
    assert!(
        h.worker
            .stale_finalize_attempts(Duration::ZERO, 10)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn ingest_is_idempotent_and_dispatch_assigns_tokens_once() {
    let h = Harness::new().await;
    h.create(1, "24h").await;
    let lease = h.claim(&worker(), 1).await.remove(0).lease;
    let lines = new_lines(1, 5);
    h.worker.insert_lines(&bid(1), &lines[..3]).await.unwrap();
    h.worker.insert_lines(&bid(1), &lines).await.unwrap();
    let mut changed = lines.clone();
    changed[0].custom_id = "other".to_owned();
    h.worker.insert_lines(&bid(1), &changed).await.unwrap();
    h.worker.insert_lines(&bid(1), &[]).await.unwrap();
    assert!(
        h.worker
            .dispatchable(&bid(1), None, 10)
            .await
            .unwrap()
            .is_empty(),
        "nothing to dispatch while validating"
    );
    let early = TokenAssignment {
        ordinal: 0,
        current: None,
        next: token(),
    };
    assert!(
        h.worker
            .assign(&bid(1), std::slice::from_ref(&early))
            .await
            .unwrap()
            .is_empty(),
        "no tokens while validating"
    );
    h.worker
        .transition(&lease, &Transition::Start { total: 5 })
        .await
        .unwrap();
    let pending = h.worker.dispatchable(&bid(1), None, 10).await.unwrap();
    assert_eq!(
        pending.iter().map(|l| l.ordinal).collect::<Vec<_>>(),
        [1, 3, 0, 2, 4],
        "lines without a model come first, then each model's in ordinal order"
    );
    assert_eq!(pending[2].request_id, lines[0].request_id);
    assert_eq!(pending[2].model.as_deref(), Some("m"));
    assert_eq!(pending[0].model, None);
    assert_eq!(
        pending[2].span,
        Some(LineSpan {
            offset: 0,
            length: 9
        })
    );
    assert_eq!(pending[2].prefix_hash, PrefixHash::NONE);
    assert!(pending.iter().all(|l| l.token.is_none() && l.attempts == 0));

    let (t0, t1, t2) = (token(), token(), token());
    let assigned = h
        .worker
        .assign(
            &bid(1),
            &[
                TokenAssignment {
                    ordinal: 0,
                    current: None,
                    next: t0.clone(),
                },
                TokenAssignment {
                    ordinal: 1,
                    current: None,
                    next: t1.clone(),
                },
                TokenAssignment {
                    ordinal: 1,
                    current: Some(token()),
                    next: token(),
                },
                TokenAssignment {
                    ordinal: 9,
                    current: None,
                    next: token(),
                },
            ],
        )
        .await
        .unwrap();
    assert_eq!(assigned, [0, 1]);
    assert!(
        h.worker
            .assign(
                &bid(1),
                &[TokenAssignment {
                    ordinal: 0,
                    current: None,
                    next: token()
                }]
            )
            .await
            .unwrap()
            .is_empty(),
        "an assigned line keeps its token"
    );
    let window = h
        .worker
        .dispatchable(&bid(1), Some(&after(3)), 2)
        .await
        .unwrap();
    assert_eq!(
        window.iter().map(|l| l.ordinal).collect::<Vec<_>>(),
        [0, 2],
        "pending and assigned lines interleave in dispatch order"
    );
    assert_eq!(window[0].token.as_ref(), Some(&t0));
    assert_eq!(window[1].token, None);
    let window = h
        .worker
        .dispatchable(&bid(1), Some(&after(0)), 1)
        .await
        .unwrap();
    assert_eq!(window[0].ordinal, 2);
    let first = h.worker.dispatchable(&bid(1), None, 1).await.unwrap();
    assert_eq!(first[0].token.as_ref(), Some(&t1));
    assert_eq!(first[0].attempts, 1);

    assert_eq!(
        h.worker
            .mark_enqueued(
                &bid(1),
                &[
                    Enqueued {
                        ordinal: 0,
                        token: t0.clone()
                    },
                    Enqueued {
                        ordinal: 1,
                        token: token()
                    },
                    Enqueued {
                        ordinal: 2,
                        token: t2.clone()
                    },
                ],
            )
            .await
            .unwrap(),
        1,
        "only a line holding the submitted token moves"
    );
    let retoken = token();
    assert_eq!(
        h.worker
            .assign(
                &bid(1),
                &[TokenAssignment {
                    ordinal: 1,
                    current: Some(t1.clone()),
                    next: retoken.clone(),
                }],
            )
            .await
            .unwrap(),
        [1]
    );
    let line = h.worker.dispatchable(&bid(1), None, 1).await.unwrap();
    assert_eq!(line[0].ordinal, 1);
    assert_eq!(line[0].token.as_ref(), Some(&retoken));
    assert_eq!(line[0].attempts, 2);
    assert_eq!(
        h.worker.progress(&bid(1)).await.unwrap(),
        LedgerProgress {
            pending: 3,
            assigned: 1,
            enqueued: 1,
            status: Some(BatchStatus::InProgress),
        }
    );
    assert_eq!(
        h.worker.progress(&bid(77)).await.unwrap(),
        LedgerProgress::default(),
        "an unknown batch has no status"
    );
    assert!(
        h.worker
            .stopped(&bid(1), None, 10)
            .await
            .unwrap()
            .is_empty()
    );
    h.worker
        .fail_lines(&lease, &[1], "dispatch_failed", "x")
        .await
        .unwrap();
    assert_eq!(
        h.worker
            .fail_unfinished(&lease, BATCH_CANCELLED, "c")
            .await
            .unwrap(),
        4
    );
    assert_eq!(
        h.worker.stopped(&bid(1), None, 10).await.unwrap(),
        [(0, lines[0].request_id.clone())],
        "only stopped lines that hold a token may still be queued"
    );
    assert!(
        h.worker
            .stopped(&bid(1), Some(0), 10)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn text_with_nul_never_fails_a_ledger_write() {
    let h = Harness::new().await;
    h.create(1, "24h").await;
    let lease = h.claim(&worker(), 1).await.remove(0).lease;
    let lines = vec![
        NewLine {
            ordinal: 0,
            custom_id: "a\0b".to_owned(),
            request_id: BatchRequestId::derive(&bid(1), "a\0b"),
            model: Some("m\0".to_owned()),
            prefix_hash: PrefixHash::of("p"),
            span: LineSpan {
                offset: 0,
                length: 1,
            },
        },
        NewLine {
            ordinal: 1,
            custom_id: "c".to_owned(),
            request_id: BatchRequestId::derive(&bid(1), "c"),
            model: None,
            prefix_hash: PrefixHash::NONE,
            span: LineSpan {
                offset: 2,
                length: 1,
            },
        },
        NewLine {
            ordinal: 2,
            custom_id: "d".to_owned(),
            request_id: BatchRequestId::derive(&bid(1), "d"),
            model: None,
            prefix_hash: PrefixHash::NONE,
            span: LineSpan {
                offset: 4,
                length: 1,
            },
        },
    ];
    h.worker.insert_lines(&bid(1), &lines).await.unwrap();
    h.worker
        .transition(&lease, &Transition::Start { total: 3 })
        .await
        .unwrap();
    let pending = h.worker.dispatchable(&bid(1), None, 10).await.unwrap();
    assert_eq!(pending[2].ordinal, 0);
    assert_eq!(pending[2].model.as_deref(), Some("m\u{fffd}"));
    assert_eq!(pending[2].prefix_hash, PrefixHash::of("p"));
    let keys = enqueue_all(&h, &bid(1)).await;
    assert_eq!(
        h.worker
            .fail_lines(&lease, &[0], "model_not_found\0", "model `m\0`")
            .await
            .unwrap(),
        1
    );
    let recorded = h
        .worker
        .checkpoint(&[
            LineResult {
                request_id: keys[1].0.clone(),
                token: keys[1].1.clone(),
                outcome: LineOutcome::Error {
                    code: "INFERENCE_ERROR".to_owned(),
                    message: "upstream said \0".to_owned(),
                },
            },
            LineResult {
                request_id: keys[2].0.clone(),
                token: keys[2].1.clone(),
                outcome: LineOutcome::Response {
                    status_code: 200,
                    request_id: "up\0".to_owned(),
                    body: ResponseBody::Inline(b"{}".to_vec().into()),
                },
            },
        ])
        .await
        .unwrap();
    let line = |model: Option<&str>| {
        Some(RecordedLine {
            batch: bid(1),
            model: model.map(str::to_owned),
        })
    };
    assert_eq!(recorded, [line(None), line(None)]);
    let errors = h
        .worker
        .finished(&bid(1), FinishedKind::Errors, None, 10, u64::MAX)
        .await
        .unwrap();
    assert_eq!(errors[0].custom_id, "a\u{fffd}b");
    assert_eq!(
        errors[0].outcome,
        LineOutcome::Error {
            code: "model_not_found\u{fffd}".to_owned(),
            message: "model `m\u{fffd}`".to_owned(),
        }
    );
    assert_eq!(
        errors[1].outcome,
        LineOutcome::Error {
            code: "INFERENCE_ERROR".to_owned(),
            message: "upstream said \u{fffd}".to_owned(),
        }
    );
    let responses = h
        .worker
        .finished(&bid(1), FinishedKind::Responses, None, 10, u64::MAX)
        .await
        .unwrap();
    assert!(matches!(
        &responses[0].outcome,
        LineOutcome::Response { request_id, .. } if request_id == "up\u{fffd}"
    ));
}

#[tokio::test]
async fn lines_are_only_inserted_while_validating() {
    let h = Harness::new().await;
    h.create(1, "24h").await;
    h.exec("UPDATE {b} SET status = 'cancelled', cancelling_at = created_at, cancelled_at = created_at")
        .await;
    h.worker
        .insert_lines(&bid(1), &new_lines(1, 3))
        .await
        .unwrap();
    assert!(h.worker.stranded(10).await.unwrap().is_empty());
    assert_eq!(
        h.worker.summary(&bid(1)).await.unwrap(),
        LedgerSummary::default(),
        "a terminal batch gets no lines back"
    );
}

#[tokio::test]
async fn checkpoints_record_the_first_result_once() {
    let h = Harness::new().await;
    h.started(1, 6).await;
    let keys = enqueue_all(&h, &bid(1)).await;
    let result = |i: usize, outcome: LineOutcome| LineResult {
        request_id: keys[i].0.clone(),
        token: keys[i].1.clone(),
        outcome,
    };
    let recorded = h
        .worker
        .checkpoint(&[
            result(0, ok("{\"n\":0}")),
            result(1, failed(500)),
            result(0, ok("{\"n\":\"dup\"}")),
            LineResult {
                token: token(),
                ..result(2, ok("{}"))
            },
            LineResult {
                request_id: BatchRequestId::derive(&bid(99), "x"),
                ..result(3, ok("{}"))
            },
            result(3, error("DEADLINE_EXCEEDED")),
        ])
        .await
        .unwrap();
    let line = |model: Option<&str>| {
        Some(RecordedLine {
            batch: bid(1),
            model: model.map(str::to_owned),
        })
    };
    assert_eq!(
        recorded,
        [line(Some("m")), line(None), None, None, None, line(None)],
        "even ordinals carry model m"
    );
    let (_, _, _, completed, failed_count, _) = h.row(&bid(1)).await;
    assert_eq!((completed, failed_count), (1, 2));
    assert_eq!(
        h.worker
            .checkpoint(&[result(0, ok("{\"late\":1}")), result(4, failed(429))])
            .await
            .unwrap(),
        [None, line(Some("m"))]
    );
    assert_eq!(
        h.worker
            .locate(&[
                keys[0].clone(),
                keys[5].clone(),
                (keys[5].0.clone(), token())
            ])
            .await
            .unwrap(),
        [None, Some(bid(1)), None]
    );
    assert_eq!(h.worker.checkpoint(&[]).await.unwrap(), Vec::new());

    let responses = h
        .worker
        .finished(&bid(1), FinishedKind::Responses, None, 10, u64::MAX)
        .await
        .unwrap();
    assert_eq!(
        responses.iter().map(|l| l.ordinal).collect::<Vec<_>>(),
        [0, 1, 4]
    );
    assert_eq!(responses[0].outcome, ok("{\"n\":0}"));
    assert_eq!(responses[0].custom_id, "c0");
    assert_eq!(responses[0].request_id, keys[0].0);
    let errors = h
        .worker
        .finished(&bid(1), FinishedKind::Errors, None, 10, u64::MAX)
        .await
        .unwrap();
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].outcome, error("DEADLINE_EXCEEDED"));
    let page = h
        .worker
        .finished(&bid(1), FinishedKind::Responses, Some(0), 1, u64::MAX)
        .await
        .unwrap();
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].ordinal, 1);
    let ordinals = |page: Vec<batch_gateway_core::batches::ledger::FinishedLine>| {
        page.iter().map(|l| l.ordinal).collect::<Vec<_>>()
    };
    for (after, max_bytes, expected) in [
        (None, 1, vec![0]),
        (None, 7, vec![0]),
        (None, 8, vec![0, 1]),
        (None, 20, vec![0, 1, 4]),
        (Some(0), 1, vec![1]),
        (Some(1), 1, vec![4]),
        (Some(4), 1, vec![]),
    ] {
        assert_eq!(
            ordinals(
                h.worker
                    .finished(&bid(1), FinishedKind::Responses, after, 10, max_bytes)
                    .await
                    .unwrap()
            ),
            expected,
            "after {after:?}, budget {max_bytes}: the line crossing the budget closes the page"
        );
    }
    assert_eq!(
        h.worker.summary(&bid(1)).await.unwrap(),
        LedgerSummary {
            total: 6,
            responses: 3,
            errors: 1,
            completed: 1,
            expired: 0,
        }
    );
}

#[tokio::test]
async fn spilled_bodies_are_recorded_by_key() {
    let h = Harness::new().await;
    h.started(1, 1).await;
    let keys = enqueue_all(&h, &bid(1)).await;
    let spilled = LineOutcome::Response {
        status_code: 200,
        request_id: "up".to_owned(),
        body: ResponseBody::Spilled("spill/batch/key".to_owned()),
    };
    h.worker
        .checkpoint(&[LineResult {
            request_id: keys[0].0.clone(),
            token: keys[0].1.clone(),
            outcome: spilled.clone(),
        }])
        .await
        .unwrap();
    let lines = h
        .worker
        .finished(&bid(1), FinishedKind::Responses, None, 10, u64::MAX)
        .await
        .unwrap();
    assert_eq!(lines[0].outcome, spilled);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_checkpoints_count_every_line_once() {
    let h = Harness::new().await;
    h.started(1, 200).await;
    h.started(2, 200).await;
    let mut keys = enqueue_all(&h, &bid(1)).await;
    keys.extend(enqueue_all(&h, &bid(2)).await);
    let mut tasks = JoinSet::new();
    for task in 0..8 {
        let catalog = Arc::clone(&h.worker);
        let results: Vec<LineResult> = keys
            .iter()
            .enumerate()
            .filter(|(i, _)| i % 4 == task % 4)
            .map(|(i, (request_id, token))| LineResult {
                request_id: request_id.clone(),
                token: token.clone(),
                outcome: if i % 3 == 0 { failed(500) } else { ok("{}") },
            })
            .collect();
        tasks.spawn(async move {
            let mut recorded = 0;
            for chunk in results.chunks(25) {
                recorded += catalog
                    .checkpoint(chunk)
                    .await
                    .unwrap()
                    .into_iter()
                    .filter(Option::is_some)
                    .count();
            }
            recorded
        });
    }
    let mut recorded = 0;
    while let Some(count) = tasks.join_next().await {
        recorded += count.unwrap();
    }
    assert_eq!(recorded, 400, "each line is recorded by exactly one call");
    for n in [1, 2] {
        let summary = h.worker.summary(&bid(n)).await.unwrap();
        let (_, _, _, completed, failed_count, _) = h.row(&bid(n)).await;
        assert_eq!(summary.responses, 200);
        assert_eq!(
            (completed, failed_count),
            (
                i64::try_from(summary.completed).unwrap(),
                i64::try_from(summary.failed()).unwrap()
            )
        );
        assert_eq!(completed + failed_count, 200);
    }
}

/// A worker catalog over its own pool of one connection, whose session runs
/// with `planner`, a list of `-c` settings for libpq `options`.
async fn worker_with_planner(h: &Harness, planner: &str) -> Arc<PostgresWorkerCatalog> {
    let db = PostgresSettings {
        ssl_mode: SslMode::Disable,
        max_connections: 1,
        ..PostgresSettings::new(Secret::new(format!(
            "{}?options={}",
            h.pg.url,
            planner.replace(' ', "%20").replace('=', "%3D")
        )))
    }
    .connect()
    .await
    .unwrap();
    Arc::new(PostgresWorkerCatalog::new(db, h.batches.table().clone()))
}

/// Wait until `count` sessions of the database wait on a lock.
async fn wait_for_lock_waiters(h: &Harness, count: i64) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let waiting: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_stat_activity \
                 WHERE datname = current_database() AND wait_event_type = 'Lock'",
            )
            .fetch_one(&h.pg.pool)
            .await
            .unwrap();
            if waiting >= count {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn overlapping_multi_batch_checkpoints_do_not_deadlock() {
    const BATCHES: u32 = 8;
    const ROUNDS: u64 = 30;
    let h = Harness::new().await;
    let mut keys = Vec::new();
    for n in (1..=BATCHES).rev() {
        h.started(n, 2 * ROUNDS).await;
        keys.push(enqueue_all(&h, &bid(n)).await);
    }
    let nested = worker_with_planner(&h, "-c enable_hashjoin=off -c enable_mergejoin=off").await;
    let hashed = worker_with_planner(
        &h,
        "-c enable_nestloop=off -c enable_mergejoin=off -c enable_indexscan=off \
         -c enable_bitmapscan=off",
    )
    .await;
    let results = |round: u64, side: u64| -> Vec<LineResult> {
        keys.iter()
            .map(|lines| {
                let (request_id, token) = &lines[usize::try_from(2 * round + side).unwrap()];
                LineResult {
                    request_id: request_id.clone(),
                    token: token.clone(),
                    outcome: if side == 0 { ok("{}") } else { error("boom") },
                }
            })
            .collect()
    };
    for round in 0..ROUNDS {
        let mut blocker = h.pg.pool.begin().await.unwrap();
        sqlx::query(AssertSqlSafe(format!(
            "SELECT 1 FROM {} WHERE id = $1 FOR UPDATE",
            h.table()
        )))
        .bind(bid(3 + u32::try_from(round % 4).unwrap()).as_str())
        .execute(&mut *blocker)
        .await
        .unwrap();
        let (first, second) = (results(round, 0), results(round, 1));
        let (a, b) = (Arc::clone(&nested), Arc::clone(&hashed));
        let first = tokio::spawn(async move { a.checkpoint(&first).await });
        let second = tokio::spawn(async move { b.checkpoint(&second).await });
        wait_for_lock_waiters(&h, 2).await;
        blocker.commit().await.unwrap();
        for (side, recorded) in [first.await.unwrap(), second.await.unwrap()]
            .into_iter()
            .enumerate()
        {
            let recorded =
                recorded.unwrap_or_else(|error| panic!("round {round} side {side}: {error:?}"));
            assert!(recorded.iter().all(Option::is_some), "round {round}");
        }
    }
    let rounds = i64::try_from(ROUNDS).unwrap();
    for n in 1..=BATCHES {
        let (_, _, _, completed, failed_count, _) = h.row(&bid(n)).await;
        assert_eq!((completed, failed_count), (rounds, rounds), "batch {n}");
        let summary = h.worker.summary(&bid(n)).await.unwrap();
        assert_eq!(
            (summary.responses, summary.errors, summary.completed),
            (ROUNDS, ROUNDS, ROUNDS),
            "batch {n}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stale_failure_writes_cannot_cross_a_takeover() {
    for bulk in [false, true] {
        let h = Harness::new().await;
        let old = h.started(1, 2).await;
        let keys = enqueue_all(&h, &bid(1)).await;
        // Stall the old owner's query at a line lock, then change ownership.
        // This also catches implementations that only check a stale SQL snapshot.
        let mut blocker = h.pg.pool.begin().await.unwrap();
        sqlx::query(AssertSqlSafe(format!(
            "SELECT ordinal FROM {}_req WHERE batch_id = $1 ORDER BY ordinal FOR UPDATE",
            h.table()
        )))
        .bind(bid(1).as_str())
        .fetch_all(&mut *blocker)
        .await
        .unwrap();
        let catalog = Arc::clone(&h.worker);
        let stale = old.clone();
        let pending = tokio::spawn(async move {
            if bulk {
                catalog.fail_unfinished(&stale, "stale", "old owner").await
            } else {
                catalog.fail_lines(&stale, &[0], "stale", "old owner").await
            }
        });
        wait_for_lock_waiters(&h, 1).await;
        h.exec("UPDATE {b} SET lease_expires_at = 0").await;
        let new = h.claim(&worker(), 1).await.remove(0).lease;
        assert_ne!(old.epoch, new.epoch);
        blocker.commit().await.unwrap();
        assert_eq!(pending.await.unwrap().unwrap(), 0);
        assert_eq!(h.row(&bid(1)).await.4, 0);
        let result = LineResult {
            request_id: keys[0].0.clone(),
            token: keys[0].1.clone(),
            outcome: ok("{}"),
        };
        assert!(h.worker.checkpoint(&[result]).await.unwrap()[0].is_some());
        assert_eq!(
            h.worker
                .fail_unfinished(&new, "current", "new owner")
                .await
                .unwrap(),
            1
        );
        assert_eq!((h.row(&bid(1)).await.3, h.row(&bid(1)).await.4), (1, 1));
    }
}

#[tokio::test]
async fn unfinished_lines_are_failed_in_bulk() {
    let h = Harness::new().await;
    let lease = h.started(1, 5).await;
    let keys = enqueue_all(&h, &bid(1)).await;
    h.worker
        .checkpoint(&[LineResult {
            request_id: keys[0].0.clone(),
            token: keys[0].1.clone(),
            outcome: ok("{}"),
        }])
        .await
        .unwrap();
    assert_eq!(
        h.worker
            .fail_lines(&lease, &[0, 1, 7], "model_not_found", "no route")
            .await
            .unwrap(),
        1
    );
    h.batches.request_cancel(&h.alice, &bid(1)).await.unwrap();
    assert_eq!(
        h.worker
            .fail_unfinished(&lease, BATCH_CANCELLED, "cancelled")
            .await
            .unwrap(),
        3
    );
    assert_eq!(
        h.worker
            .fail_unfinished(&lease, BATCH_CANCELLED, "cancelled")
            .await
            .unwrap(),
        0
    );
    let (_, _, _, completed, failed_count, _) = h.row(&bid(1)).await;
    assert_eq!((completed, failed_count), (1, 4));
    assert_eq!(
        h.worker.progress(&bid(1)).await.unwrap(),
        LedgerProgress {
            status: Some(BatchStatus::Cancelling),
            ..LedgerProgress::default()
        }
    );
    assert_eq!(
        h.worker
            .checkpoint(&[LineResult {
                request_id: keys[2].0.clone(),
                token: keys[2].1.clone(),
                outcome: ok("{}"),
            }])
            .await
            .unwrap(),
        [None],
        "a line failed by its owner ignores later results"
    );
    let errors = h
        .worker
        .finished(&bid(1), FinishedKind::Errors, None, 10, u64::MAX)
        .await
        .unwrap();
    assert_eq!(
        errors
            .iter()
            .map(|l| (l.ordinal, l.outcome.clone()))
            .collect::<Vec<_>>(),
        [
            (
                1,
                LineOutcome::Error {
                    code: "model_not_found".to_owned(),
                    message: "no route".to_owned()
                }
            ),
            (
                2,
                LineOutcome::Error {
                    code: BATCH_CANCELLED.to_owned(),
                    message: "cancelled".to_owned()
                }
            ),
            (
                3,
                LineOutcome::Error {
                    code: BATCH_CANCELLED.to_owned(),
                    message: "cancelled".to_owned()
                }
            ),
            (
                4,
                LineOutcome::Error {
                    code: BATCH_CANCELLED.to_owned(),
                    message: "cancelled".to_owned()
                }
            ),
        ]
    );
    h.worker
        .transition(
            &lease,
            &Transition::Cancel {
                results: BatchResults::default(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        h.worker
            .fail_unfinished(&lease, BATCH_EXPIRED, "late")
            .await
            .unwrap(),
        0
    );

    let other = h.started(2, 2).await;
    h.worker
        .fail_unfinished(&other, BATCH_EXPIRED, "late")
        .await
        .unwrap();
    assert_eq!(h.worker.summary(&bid(2)).await.unwrap().expired, 2);
    drop(other);
}

#[tokio::test]
async fn ledger_writes_stop_once_the_batch_is_terminal() {
    let h = Harness::new().await;
    let lease = h.started(1, 2).await;
    let keys = enqueue_all(&h, &bid(1)).await;
    h.worker
        .transition(&lease, &Transition::Finalize)
        .await
        .unwrap();
    for status in ["finalizing", "completed"] {
        if status == "completed" {
            h.exec("UPDATE {b} SET status = 'completed', completed_at = finalizing_at")
                .await;
        }
        assert_eq!(
            h.worker
                .checkpoint(&[LineResult {
                    request_id: keys[0].0.clone(),
                    token: keys[0].1.clone(),
                    outcome: ok("{}"),
                }])
                .await
                .unwrap(),
            [None],
            "{status}"
        );
        assert_eq!(
            h.worker.fail_lines(&lease, &[0], "x", "y").await.unwrap(),
            0,
            "{status}"
        );
        assert_eq!(
            h.worker.locate(&[keys[1].clone()]).await.unwrap(),
            [None],
            "{status}"
        );
    }
    assert_eq!(h.row(&bid(1)).await.3, 0);
}

#[tokio::test]
async fn stranded_ledgers_of_terminal_batches_are_found_and_deleted() {
    let h = Harness::new().await;
    h.started(1, 3).await;
    h.started(2, 3).await;
    h.started(3, 3).await;
    h.exec(
        "UPDATE {b} SET status = 'failed', failed_at = in_progress_at, worker_id = NULL, \
         lease_expires_at = NULL WHERE id IN ('batch_00000000000000000000000000000001', \
         'batch_00000000000000000000000000000003')",
    )
    .await;
    assert_eq!(h.worker.stranded(10).await.unwrap(), [bid(1), bid(3)]);
    assert_eq!(h.worker.stranded(1).await.unwrap(), [bid(1)]);
    assert_eq!(h.worker.delete_lines(&bid(1)).await.unwrap(), 3);
    assert_eq!(h.worker.delete_lines(&bid(1)).await.unwrap(), 0);
    assert_eq!(h.worker.stranded(10).await.unwrap(), [bid(3)]);
    h.exec("DELETE FROM {b} WHERE id = 'batch_00000000000000000000000000000003'")
        .await;
    let left: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT count(*) FROM {}_req WHERE batch_id = $1",
        h.table()
    )))
    .bind(bid(3).as_str())
    .fetch_one(&h.pg.pool)
    .await
    .unwrap();
    assert_eq!(left, 0, "ledger rows cascade with their batch");
    assert!(h.worker.stranded(10).await.unwrap().is_empty());
}

#[tokio::test]
async fn ledger_rows_are_constrained() {
    let h = Harness::new().await;
    h.started(1, 1).await;
    let id = "'batch_00000000000000000000000000000001'";
    for bad in [
        "UPDATE {r} SET state = 'assigned'",
        "UPDATE {r} SET token = 'x'",
        "UPDATE {r} SET state = 'done'",
        "UPDATE {r} SET state = 'done', token = 't', status_code = 200, response_request_id = 'r'",
        "UPDATE {r} SET state = 'done', token = 't', error_code = 'e'",
        "UPDATE {r} SET state = 'done', token = 't', status_code = 200, response_request_id = 'r', body = 'a', body_key = 'k'",
        "UPDATE {r} SET state = 'done', token = 't', status_code = 99, response_request_id = 'r', body = 'a'",
        "UPDATE {r} SET state = 'done', token = 't', status_code = 200, response_request_id = 'r', body = 'a', error_code = 'e', error_message = 'm'",
        "UPDATE {r} SET state = 'enqueued', token = 't', body = 'a'",
        "UPDATE {r} SET ordinal = -1",
        "UPDATE {r} SET state = 'other'",
    ] {
        assert!(!h.try_exec(bad).await, "{bad}");
    }
    assert!(
        !h.try_exec(
            "INSERT INTO {r} (batch_id, ordinal, custom_id, request_id, state) VALUES ('batch_x', 0, 'c', 'r', 'pending')"
        )
        .await,
        "lines need their batch"
    );
    assert!(
        h.try_exec(&format!(
            "UPDATE {{r}} SET state = 'done', token = 't', status_code = 200, response_request_id = 'r', body = 'a' WHERE batch_id = {id}"
        ))
        .await
    );
}

/// The plan the planner picks for `sql` with `types` and `args`.
async fn explain(h: &Harness, sql: &str, types: &str, args: &str) -> String {
    let mut tx = h.pg.pool.begin().await.unwrap();
    sqlx::raw_sql(AssertSqlSafe(format!(
        "PREPARE statement({types}) AS {sql}"
    )))
    .execute(&mut *tx)
    .await
    .unwrap();
    let plan: Vec<String> =
        sqlx::query_scalar(AssertSqlSafe(format!("EXPLAIN EXECUTE statement({args})")))
            .fetch_all(&mut *tx)
            .await
            .unwrap();
    sqlx::raw_sql("DEALLOCATE statement")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    plan.join("\n")
}

#[tokio::test]
async fn ledger_statements_use_their_indexes() {
    let h = Harness::new().await;
    h.exec(
        "INSERT INTO {b} (id, tenant_id, owner_issuer, owner_subject, endpoint, input_file_id, \
                          completion_window, status, created_at, expires_at, in_progress_at, \
                          completed_at, total_requests) \
         SELECT 'batch_' || lpad(to_hex(n), 32, '0'), 't', 'i', 's', '/v1/chat/completions', \
                'file-' || lpad(to_hex(n), 32, '0'), '24h', \
                CASE WHEN n % 4 = 0 THEN 'completed' ELSE 'in_progress' END, \
                1, 86401, 1, CASE WHEN n % 4 = 0 THEN 2 END, 500 \
         FROM generate_series(1, 200) n; \
         INSERT INTO {r} (batch_id, ordinal, custom_id, request_id, state, token, status_code, \
                          response_request_id, body) \
         SELECT 'batch_' || lpad(to_hex(n), 32, '0'), o, 'c' || o, \
                'batch_req_' || md5(n || '/' || o), \
                CASE WHEN o % 10 = 0 THEN 'pending' WHEN o % 10 = 1 THEN 'enqueued' ELSE 'done' END, \
                CASE WHEN o % 10 = 0 THEN NULL ELSE md5(o || '') END, \
                CASE WHEN o % 10 > 1 THEN 200 END, CASE WHEN o % 10 > 1 THEN 'r' END, \
                CASE WHEN o % 10 > 1 THEN '{}'::bytea END \
         FROM generate_series(1, 200) n, generate_series(0, 499) o; \
         ANALYZE {b}; ANALYZE {r}",
    )
    .await;
    let batch = format!("'batch_{:032x}'", 7);
    let disp = h.batches.table().derived("_req_disp_idx");
    let order = h.batches.table().derived("_req_ord_idx");
    let tok = h.batches.table().derived("_req_tok_idx");
    let pkey = h.batches.table().derived("_req_pkey");

    let cases = [
        (
            h.worker.dispatch_statement(),
            "text, text, bigint, bigint, bigint",
            format!("{batch}, '', -1, -1, 100"),
            &order,
        ),
        (h.worker.progress_statement(), "text", batch.clone(), &disp),
        (
            h.worker.fail_unfinished_statement(),
            "text, text, text",
            format!("{batch}, 'c', 'm'"),
            &disp,
        ),
        (
            h.worker.result_lock_statement(),
            "text[], text[]",
            "ARRAY['batch_req_' || md5('7/1')], ARRAY[md5('1')]".to_owned(),
            &tok,
        ),
        (
            h.worker.finished_statement(FinishedKind::Responses),
            "text, bigint, bigint, bigint",
            format!("{batch}, -1, 100, 1048576"),
            &pkey,
        ),
        (
            h.worker.finished_statement(FinishedKind::Errors),
            "text, bigint, bigint, bigint",
            format!("{batch}, 100, 100, 1048576"),
            &pkey,
        ),
        (
            h.worker.stranded_statement(),
            "bigint",
            "10".to_owned(),
            &pkey,
        ),
    ];
    for (sql, types, args, index) in cases {
        let plan = explain(&h, &sql, types, &args).await;
        assert!(plan.contains(index.as_str()), "{sql}\n{plan}");
        assert!(
            !plan.contains(&format!("Seq Scan on {}_req", h.table())),
            "{sql}\n{plan}"
        );
    }
}

#[tokio::test]
async fn the_baseline_constrains_trace_takeover_and_dispatch_columns() {
    let h = Harness::new().await;
    h.create(1, "24h").await;
    for (sql, accepted) in [
        (
            "UPDATE {b} SET traceparent = NULL, tracestate = 'a=1'",
            false,
        ),
        ("UPDATE {b} SET traceparent = 'p', tracestate = 'a=1'", true),
        ("UPDATE {b} SET takeovers = -1", false),
    ] {
        assert_eq!(h.try_exec(sql).await, accepted, "{sql}");
    }
    for (ordinal, (values, accepted)) in (10_u32..).zip([
        ("0, 0, 0", true),
        ("4294967295, NULL, NULL", true),
        ("4294967296, 0, 1", false),
        ("-1, 0, 1", false),
        ("1, 0, NULL", false),
        ("1, NULL, 3", false),
        ("1, -1, 3", false),
        ("1, 0, -3", false),
    ]) {
        let sql = format!(
            "INSERT INTO {{r}} (batch_id, ordinal, custom_id, request_id, state, \
                               prefix_hash, line_offset, line_length) \
             VALUES ('{one}', {ordinal}, 'z', 'z', 'pending', {values})",
            one = bid(1)
        );
        assert_eq!(h.try_exec(&sql).await, accepted, "{values}");
    }
}

#[tokio::test]
async fn a_malformed_trace_context_is_dropped_on_claim() {
    let h = Harness::new().await;
    h.create(1, "24h").await;
    h.create(2, "24h").await;
    h.exec(&format!(
        "UPDATE {{b}} SET traceparent = 'garbage' WHERE id = '{}'; \
         UPDATE {{b}} SET traceparent = \
           '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01' WHERE id = '{}'",
        bid(1),
        bid(2)
    ))
    .await;
    let mut claimed = h.claim(&worker(), 10).await;
    claimed.sort_by(|a, b| a.info.id.cmp(&b.info.id));
    let found: Vec<(BatchId, BatchStatus)> = claimed
        .iter()
        .map(|owned| (owned.info.id.clone(), owned.info.status))
        .collect();
    assert_eq!(
        found,
        [
            (bid(1), BatchStatus::Validating),
            (bid(2), BatchStatus::Validating)
        ]
    );
    assert!(claimed[0].trace_context.is_none(), "never fails the batch");
    assert!(claimed[1].trace_context.is_some());
}

#[tokio::test]
async fn terminal_usage_is_atomic_persistent_and_fenced() {
    let mut h = Harness::new().await;
    h.batches = h
        .batches
        .with_quota(batch_gateway_postgres::batches::quota::BatchQuota::new(100, 20, 60).unwrap());
    let usage = BatchUsage {
        input_tokens: 10,
        input_tokens_details: BatchInputTokensDetails { cached_tokens: 3 },
        output_tokens: 5,
        output_tokens_details: BatchOutputTokensDetails {
            reasoning_tokens: 2,
        },
        total_tokens: 15,
    };
    for (n, status) in [
        (1, BatchStatus::Completed),
        (2, BatchStatus::Expired),
        (3, BatchStatus::Cancelled),
        (4, BatchStatus::Failed),
    ] {
        let lease = h.started(n, 1).await;
        assert_eq!(
            h.batches
                .get(&h.alice, &bid(n))
                .await
                .unwrap()
                .unwrap()
                .usage,
            None
        );
        let results = BatchResults {
            counts: RequestCounts {
                total: 1,
                completed: 1,
                failed: 0,
            },
            usage: Some(usage),
            ..BatchResults::default()
        };
        let transition = match status {
            BatchStatus::Cancelled => {
                h.batches.request_cancel(&h.alice, &bid(n)).await.unwrap();
                Transition::Cancel { results }
            }
            BatchStatus::Failed => Transition::Abort {
                from: BatchStatus::InProgress,
                errors: vec![],
                results: Some(results),
            },
            _ => {
                h.worker
                    .transition(&lease, &Transition::Finalize)
                    .await
                    .unwrap();
                Transition::Finish {
                    status: if status == BatchStatus::Completed {
                        TerminalStatus::Completed
                    } else {
                        TerminalStatus::Expired
                    },
                    results,
                }
            }
        };
        if n == 1 {
            // A failed ledger write must roll back terminal status and usage too.
            h.exec(
                "ALTER TABLE {b}_quota ADD CONSTRAINT reject_settlement CHECK (settled_at IS NULL)",
            )
            .await;
            assert!(h.worker.transition(&lease, &transition).await.is_err());
            let pending = h.batches.get(&h.alice, &bid(n)).await.unwrap().unwrap();
            assert_eq!(
                (pending.status, pending.usage),
                (BatchStatus::Finalizing, None)
            );
            let charge: (String, bool) = sqlx::query_as(AssertSqlSafe(format!(
                "SELECT charged_tokens::text, settled_at IS NULL FROM {}_quota WHERE batch_id = $1",
                h.table()
            )))
            .bind(bid(n).as_str())
            .fetch_one(&h.pg.pool)
            .await
            .unwrap();
            assert_eq!(charge, ("20".into(), true));
            h.exec("ALTER TABLE {b}_quota DROP CONSTRAINT reject_settlement")
                .await;
        }
        let done = h.worker.transition(&lease, &transition).await.unwrap();
        assert_eq!((done.status, done.usage), (status, Some(usage)));
        assert!(matches!(
            h.worker
                .transition(
                    &lease,
                    &Transition::Abort {
                        from: BatchStatus::InProgress,
                        errors: vec![],
                        results: Some(BatchResults::default()),
                    }
                )
                .await,
            Err(OwnershipError::Lost)
        ));
        let charge: (String, bool) = sqlx::query_as(AssertSqlSafe(format!(
            "SELECT charged_tokens::text, settled_at IS NOT NULL FROM {}_quota WHERE batch_id = $1",
            h.table()
        )))
        .bind(bid(n).as_str())
        .fetch_one(&h.pg.pool)
        .await
        .unwrap();
        assert_eq!(
            charge,
            ("15".into(), true),
            "terminal usage settles exactly once"
        );
        let stored = h.batches.get(&h.alice, &bid(n)).await.unwrap().unwrap();
        assert_eq!((stored.status, stored.usage), (status, Some(usage)));
        let page = h
            .batches
            .list(
                &h.alice,
                &BatchListQuery {
                    limit: BatchListLimit::new(100).unwrap(),
                    after: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(
            page.data.iter().find(|b| b.id == bid(n)).unwrap().usage,
            Some(usage)
        );
    }
}

#[tokio::test]
async fn quota_unknown_usage_overage_and_window_expiry() {
    use batch_gateway_postgres::batches::quota::BatchQuota;
    for actual in [None, Some(150)] {
        let mut h = Harness::new().await;
        h.batches = h.batches.with_quota(BatchQuota::new(100, 60, 60).unwrap());
        let lease = h.started(1, 1).await;
        h.worker
            .transition(&lease, &Transition::Finalize)
            .await
            .unwrap();
        h.worker
            .transition(
                &lease,
                &Transition::Finish {
                    status: TerminalStatus::Completed,
                    results: BatchResults {
                        counts: RequestCounts {
                            total: 1,
                            completed: 1,
                            failed: 0,
                        },
                        usage: actual.map(|total| BatchUsage {
                            input_tokens: total,
                            output_tokens: 0,
                            total_tokens: total,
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
        let charged: String = sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT charged_tokens::text FROM {}_quota",
            h.table()
        )))
        .fetch_one(&h.pg.pool)
        .await
        .unwrap();
        assert_eq!(charged, actual.unwrap_or(60).to_string());
        let before: i64 =
            sqlx::query_scalar(AssertSqlSafe(format!("SELECT count(*) FROM {}", h.table())))
                .fetch_one(&h.pg.pool)
                .await
                .unwrap();
        // Exercise the normal service/catalog error instead of forcing another
        // batch through the database. No usage is ever interpreted as free.
        let mut next = NewBatch {
            id: bid(2),
            owner: h.alice.clone(),
            endpoint: "/v1/chat/completions".parse().unwrap(),
            input_file_id: fid(2),
            completion_window: "24h".parse().unwrap(),
            metadata: None,
            output_expires_after: None,
            sealed_headers: SealedBytes::from_stored(vec![]),
            trace_context: None,
        };
        assert!(matches!(
            h.batches.create(&next).await,
            Err(batch_gateway_core::batches::catalog::BatchCatalogError::QuotaExceeded)
        ));
        let after: i64 =
            sqlx::query_scalar(AssertSqlSafe(format!("SELECT count(*) FROM {}", h.table())))
                .fetch_one(&h.pg.pool)
                .await
                .unwrap();
        assert_eq!(before, after);
        h.exec("UPDATE {b}_quota SET settled_at = settled_at - 61")
            .await;
        next.id = bid(3);
        h.batches.create(&next).await.unwrap();
    }
}
