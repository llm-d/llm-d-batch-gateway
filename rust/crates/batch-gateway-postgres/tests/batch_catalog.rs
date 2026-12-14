//! The Postgres batch catalog against a real Postgres: create and get round
//! trips, opaque sealed headers, idempotent create, tenant isolation, keyset
//! listing, every cancel branch, cancel races, lifecycle constraints, schema
//! initialization and validation, failure classification and index use.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test helpers outside #[test] functions fail loudly"
)]

mod common;

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use batch_gateway_core::{
    batches::{
        catalog::{BatchCatalog as _, BatchCatalogError, NewBatch},
        metadata::Metadata,
        model::{
            BatchErrorEntry, BatchId, BatchInfo, BatchListLimit, BatchListQuery, BatchPage,
            BatchStatus, BatchTimestamps, RequestCounts,
        },
    },
    files::{catalog::BackendFailure, model::FileExpiration},
    owner::StateOwner,
    sealing::SealedBytes,
    trace_context::TraceContext,
};
use batch_gateway_postgres::batches::{PostgresBatchCatalog, schema::claim_statement};
use common::{Postgres, fid, owner};
use sqlx::{AssertSqlSafe, PgPool};
use tokio::task::JoinSet;

fn bid(n: u32) -> BatchId {
    format!("batch_{n:032x}").parse().unwrap()
}

async fn catalog(pg: &Postgres) -> PostgresBatchCatalog {
    let table = pg.migrated("batch").await.batches;
    PostgresBatchCatalog::new(pg.db.clone(), table)
}

/// Run SQL against `c`'s table; `{b}` is replaced by its name.
async fn exec(pg: &Postgres, c: &PostgresBatchCatalog, sql: &str) {
    sqlx::raw_sql(AssertSqlSafe(sql.replace("{b}", c.table().as_str())))
        .execute(&pg.pool)
        .await
        .unwrap();
}

/// The database clock in Unix seconds.
async fn db_now(pg: &Postgres) -> i64 {
    sqlx::query_scalar("SELECT floor(extract(epoch FROM now()))::bigint")
        .fetch_one(&pg.pool)
        .await
        .unwrap()
}

/// `(worker_id, epoch, lease_expires_at)` of a row.
async fn ownership(
    pg: &Postgres,
    c: &PostgresBatchCatalog,
    id: &BatchId,
) -> (Option<String>, i64, Option<i64>) {
    sqlx::query_as(AssertSqlSafe(format!(
        "SELECT worker_id, epoch, lease_expires_at FROM {} WHERE id = $1",
        c.table()
    )))
    .bind(id.as_str())
    .fetch_one(&pg.pool)
    .await
    .unwrap()
}

/// The stored `pass_through_headers` column of a row.
async fn stored_headers(pg: &Postgres, c: &PostgresBatchCatalog, id: &BatchId) -> Option<Vec<u8>> {
    sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT pass_through_headers FROM {} WHERE id = $1",
        c.table()
    )))
    .bind(id.as_str())
    .fetch_one(&pg.pool)
    .await
    .unwrap()
}

fn sealed(bytes: &[u8]) -> SealedBytes {
    SealedBytes::from_stored(bytes.to_vec())
}

fn new_batch(n: u32, owner: &StateOwner) -> NewBatch {
    NewBatch {
        id: bid(n),
        owner: owner.clone(),
        endpoint: "/v1/chat/completions".parse().unwrap(),
        input_file_id: fid(n),
        completion_window: "24h".parse().unwrap(),
        metadata: None,
        output_expires_after: None,
        sealed_headers: sealed(format!("sealed-{n}").as_bytes()),
        trace_context: None,
    }
}

fn ids(page: &BatchPage) -> Vec<BatchId> {
    page.data.iter().map(|batch| batch.id.clone()).collect()
}

fn query(limit: u32, after: Option<BatchId>) -> BatchListQuery {
    BatchListQuery {
        limit: BatchListLimit::new(limit).unwrap(),
        after,
    }
}

fn failure(error: &BatchCatalogError) -> BackendFailure {
    match error {
        BatchCatalogError::Backend(backend) => backend.failure,
        other => panic!("expected a backend error, got {other:?}"),
    }
}

#[tokio::test]
async fn create_and_get_round_trip_every_field() {
    let pg = Postgres::start().await;
    let c = catalog(&pg).await;
    let a = owner("t1", "alice");
    let metadata = Metadata::try_from(BTreeMap::from([
        ("customer".to_owned(), "c\u{e9}".to_owned()),
        ("empty".to_owned(), String::new()),
    ]))
    .unwrap();
    let new = NewBatch {
        endpoint: "/v1/classify".parse().unwrap(),
        completion_window: "1h30m".parse().unwrap(),
        metadata: Some(metadata.clone()),
        output_expires_after: Some(FileExpiration::try_from(7_200).unwrap()),
        sealed_headers: sealed(b"\x01\x00\xffopaque"),
        ..new_batch(1, &a)
    };
    let before = db_now(&pg).await;
    let created = c.create(&new).await.unwrap();
    let after = db_now(&pg).await;
    let created_at = created.timestamps.created_at;
    assert!((before..=after).contains(&created_at), "{created_at}");
    assert_eq!(
        created,
        BatchInfo {
            id: bid(1),
            endpoint: "/v1/classify".parse().unwrap(),
            input_file_id: fid(1),
            completion_window: "1h30m".parse().unwrap(),
            status: BatchStatus::Validating,
            output_file_id: None,
            error_file_id: None,
            errors: Vec::new(),
            request_counts: RequestCounts::default(),
            usage: None,
            timestamps: BatchTimestamps {
                created_at,
                expires_at: created_at + 5_400,
                in_progress_at: None,
                finalizing_at: None,
                completed_at: None,
                failed_at: None,
                expired_at: None,
                cancelling_at: None,
                cancelled_at: None,
            },
            metadata: Some(metadata),
            output_expires_after: Some(FileExpiration::try_from(7_200).unwrap()),
        }
    );
    assert_eq!(c.get(&a, &bid(1)).await.unwrap().unwrap(), created);
    assert_eq!(
        stored_headers(&pg, &c, &bid(1)).await.as_deref(),
        Some(&b"\x01\x00\xffopaque"[..]),
        "the sealed bytes are stored as given"
    );
    assert_eq!(ownership(&pg, &c, &bid(1)).await, (None, 0, None));
    let (tenant, issuer, subject): (String, String, String) =
        sqlx::query_as(AssertSqlSafe(format!(
            "SELECT tenant_id, owner_issuer, owner_subject FROM {} WHERE id = $1",
            c.table()
        )))
        .bind(bid(1).as_str())
        .fetch_one(&pg.pool)
        .await
        .unwrap();
    assert_eq!(
        (tenant.as_str(), issuer.as_str(), subject.as_str()),
        ("t1", "issuer", "alice")
    );

    exec(
        &pg,
        &c,
        &format!(
            "UPDATE {{b}} SET status = 'completed', output_file_id = '{}', error_file_id = '{}', \
             errors = '[{{\"code\": \"invalid_json\", \"message\": \"bad line\", \"param\": \"body\", \"line\": 3}}, \
                        {{\"code\": \"too_many\", \"message\": \"too many\"}}]', \
             total_requests = 10, completed_requests = 7, failed_requests = 3, \
             in_progress_at = 11, finalizing_at = 12, completed_at = 13, failed_at = 14, \
             expired_at = 15, cancelling_at = 16, cancelled_at = 17 WHERE id = '{}'",
            fid(2),
            fid(3),
            bid(1)
        ),
    )
    .await;
    let finished = c.get(&a, &bid(1)).await.unwrap().unwrap();
    assert_eq!(finished.status, BatchStatus::Completed);
    assert_eq!(finished.output_file_id, Some(fid(2)));
    assert_eq!(finished.error_file_id, Some(fid(3)));
    assert_eq!(
        finished.errors,
        [
            BatchErrorEntry {
                code: "invalid_json".to_owned(),
                message: "bad line".to_owned(),
                param: Some("body".to_owned()),
                line: Some(3),
            },
            BatchErrorEntry {
                code: "too_many".to_owned(),
                message: "too many".to_owned(),
                param: None,
                line: None,
            }
        ]
    );
    assert_eq!(
        finished.request_counts,
        RequestCounts {
            total: 10,
            completed: 7,
            failed: 3
        }
    );
    assert_eq!(
        finished.timestamps,
        BatchTimestamps {
            created_at,
            expires_at: created_at + 5_400,
            in_progress_at: Some(11),
            finalizing_at: Some(12),
            completed_at: Some(13),
            failed_at: Some(14),
            expired_at: Some(15),
            cancelling_at: Some(16),
            cancelled_at: Some(17),
        }
    );
}

#[tokio::test]
async fn absent_and_empty_metadata_stay_distinct() {
    let pg = Postgres::start().await;
    let c = catalog(&pg).await;
    let a = owner("t1", "alice");
    let none = c.create(&new_batch(1, &a)).await.unwrap();
    assert_eq!(none.metadata, None);
    assert_eq!(none.output_expires_after, None);
    let empty = c
        .create(&NewBatch {
            metadata: Some(Metadata::default()),
            ..new_batch(2, &a)
        })
        .await
        .unwrap();
    assert_eq!(empty.metadata, Some(Metadata::default()));
    assert_eq!(c.get(&a, &bid(1)).await.unwrap().unwrap().metadata, None);
    assert_eq!(
        c.get(&a, &bid(2)).await.unwrap().unwrap().metadata,
        Some(Metadata::default())
    );
}

#[tokio::test]
async fn create_is_idempotent_and_conflicts() {
    let pg = Postgres::start().await;
    let c = catalog(&pg).await;
    let a = owner("t1", "alice");
    let new = NewBatch {
        metadata: Some(
            Metadata::try_from(BTreeMap::from([("k".to_owned(), "v".to_owned())])).unwrap(),
        ),
        output_expires_after: Some(FileExpiration::MAX),
        sealed_headers: sealed(b"first"),
        trace_context: Some(
            TraceContext::from_stored(
                "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
                Some("a=1"),
            )
            .unwrap(),
        ),
        ..new_batch(1, &a)
    };
    let first = c.create(&new).await.unwrap();
    assert_eq!(c.create(&new).await.unwrap(), first, "an identical retry");
    let resealed = NewBatch {
        sealed_headers: sealed(b"second"),
        ..new.clone()
    };
    assert_eq!(
        c.create(&resealed).await.unwrap(),
        first,
        "a retry that sealed the headers again is the same batch"
    );
    assert_eq!(
        stored_headers(&pg, &c, &bid(1)).await.as_deref(),
        Some(&b"first"[..]),
        "the first ciphertext is kept"
    );
    c.request_cancel(&a, &bid(1)).await.unwrap();
    assert_eq!(
        c.create(&new).await.unwrap().status,
        BatchStatus::Cancelled,
        "a retry returns the stored record"
    );
    assert_eq!(
        stored_headers(&pg, &c, &bid(1)).await,
        None,
        "a cancelled batch keeps no headers"
    );

    let variants = [
        NewBatch {
            owner: owner("t2", "alice"),
            ..new.clone()
        },
        NewBatch {
            owner: owner("t1", "bob"),
            ..new.clone()
        },
        NewBatch {
            endpoint: "/v1/embeddings".parse().unwrap(),
            ..new.clone()
        },
        NewBatch {
            input_file_id: fid(9),
            ..new.clone()
        },
        NewBatch {
            completion_window: "86400s".parse().unwrap(),
            ..new.clone()
        },
        NewBatch {
            metadata: None,
            ..new.clone()
        },
        NewBatch {
            metadata: Some(Metadata::default()),
            ..new.clone()
        },
        NewBatch {
            output_expires_after: None,
            ..new.clone()
        },
        NewBatch {
            trace_context: None,
            ..new.clone()
        },
        NewBatch {
            trace_context: Some(
                TraceContext::from_stored(
                    "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
                    None,
                )
                .unwrap(),
            ),
            ..new.clone()
        },
    ];
    for variant in variants {
        assert!(
            matches!(c.create(&variant).await, Err(BatchCatalogError::Conflict)),
            "{variant:?}"
        );
    }
    let count: i64 =
        sqlx::query_scalar(AssertSqlSafe(format!("SELECT count(*) FROM {}", c.table())))
            .fetch_one(&pg.pool)
            .await
            .unwrap();
    assert_eq!(count, 1);
}

#[tokio::test]
async fn tenant_isolation_and_same_tenant_visibility() {
    let pg = Postgres::start().await;
    let c = catalog(&pg).await;
    let (alice, bob, other) = (
        owner("t1", "alice"),
        owner("t1", "bob"),
        owner("t2", "alice"),
    );
    let created = c.create(&new_batch(1, &alice)).await.unwrap();

    assert_eq!(c.get(&bob, &bid(1)).await.unwrap().unwrap(), created);
    assert_eq!(
        ids(&c.list(&bob, &query(10, None)).await.unwrap()),
        [bid(1)]
    );

    assert!(c.get(&other, &bid(1)).await.unwrap().is_none());
    assert_eq!(
        c.list(&other, &query(10, None)).await.unwrap(),
        BatchPage {
            data: Vec::new(),
            has_more: false
        }
    );
    assert!(c.request_cancel(&other, &bid(1)).await.unwrap().is_none());
    assert_eq!(
        c.get(&alice, &bid(1)).await.unwrap().unwrap().status,
        BatchStatus::Validating,
        "a foreign cancel changes nothing"
    );
    assert!(matches!(
        c.list(&other, &query(10, Some(bid(1)))).await,
        Err(BatchCatalogError::InvalidCursor)
    ));
    assert_eq!(
        c.request_cancel(&bob, &bid(1))
            .await
            .unwrap()
            .unwrap()
            .status,
        BatchStatus::Cancelled
    );
    assert!(c.get(&alice, &bid(2)).await.unwrap().is_none());
}

#[tokio::test]
async fn list_pages_newest_first_across_equal_timestamps() {
    let pg = Postgres::start().await;
    let c = catalog(&pg).await;
    let (a, other) = (owner("t1", "alice"), owner("t2", "alice"));
    for n in 0..40 {
        let who = if n % 4 == 3 { &other } else { &a };
        c.create(&new_batch(n, who)).await.unwrap();
    }
    exec(
        &pg,
        &c,
        "UPDATE {b} SET created_at = 1000 + (('x' || right(id, 8))::bit(32)::int / 5)",
    )
    .await;
    let mut expected: Vec<(i64, BatchId)> = (0..40)
        .filter(|n| n % 4 != 3)
        .map(|n| (1_000 + i64::from(n / 5), bid(n)))
        .collect();
    expected.sort_by(|x, y| y.cmp(x));
    let expected: Vec<BatchId> = expected.into_iter().map(|(_, id)| id).collect();
    assert_eq!(expected.len(), 30);
    assert_eq!(expected.first(), Some(&bid(38)));

    let everything = c.list(&a, &query(100, None)).await.unwrap();
    assert_eq!(ids(&everything), expected);
    assert!(!everything.has_more);
    let exact = c.list(&a, &query(30, None)).await.unwrap();
    assert!(
        !exact.has_more,
        "a page that drains the list has no successor"
    );

    for limit in [1, 4, 7] {
        let mut collected = Vec::new();
        let mut after = None;
        loop {
            let page = c.list(&a, &query(limit, after.clone())).await.unwrap();
            assert!(page.data.len() <= usize::try_from(limit).unwrap());
            collected.extend(ids(&page));
            if !page.has_more {
                break;
            }
            after = collected.last().cloned();
        }
        assert_eq!(collected, expected, "limit {limit}");
    }

    let tail = c.list(&a, &query(100, Some(bid(5)))).await.unwrap();
    let position = expected.iter().position(|id| id == &bid(5)).unwrap();
    assert_eq!(ids(&tail), expected[position + 1..]);
    let last = expected.last().cloned();
    assert_eq!(
        c.list(&a, &query(10, last)).await.unwrap(),
        BatchPage {
            data: Vec::new(),
            has_more: false
        }
    );
}

#[tokio::test]
async fn list_honours_the_limit_bounds() {
    let pg = Postgres::start().await;
    let c = catalog(&pg).await;
    let a = owner("t1", "alice");
    for n in 0..101 {
        c.create(&new_batch(n, &a)).await.unwrap();
    }
    let largest = c.list(&a, &query(100, None)).await.unwrap();
    assert_eq!(largest.data.len(), 100);
    assert!(largest.has_more);
    let smallest = c.list(&a, &query(1, None)).await.unwrap();
    assert_eq!(smallest.data.len(), 1);
    assert!(smallest.has_more);
    assert!(BatchListLimit::new(0).is_err());
    assert!(BatchListLimit::new(101).is_err());
}

#[tokio::test]
async fn unknown_cursors_are_rejected() {
    let pg = Postgres::start().await;
    let c = catalog(&pg).await;
    let (a, other) = (owner("t1", "alice"), owner("t2", "alice"));
    c.create(&new_batch(1, &a)).await.unwrap();
    c.create(&new_batch(2, &other)).await.unwrap();
    for cursor in [bid(99), bid(2)] {
        assert!(
            matches!(
                c.list(&a, &query(10, Some(cursor.clone()))).await,
                Err(BatchCatalogError::InvalidCursor)
            ),
            "{cursor}"
        );
    }
    assert!(
        c.list(&a, &query(10, Some(bid(1))))
            .await
            .unwrap()
            .data
            .is_empty()
    );
}

#[tokio::test]
async fn cancel_moves_each_status_as_specified() {
    let pg = Postgres::start().await;
    let c = catalog(&pg).await;
    let a = owner("t1", "alice");
    let claim = "worker_id = 'w1', epoch = epoch + 1, lease_expires_at = floor(extract(epoch FROM now()))::bigint + 60";
    let lapsed = "worker_id = 'w1', epoch = epoch + 1, lease_expires_at = 1";
    let released = "epoch = epoch + 2";
    let setups = [
        (1, "validating", ""),
        (2, "validating", claim),
        (3, "in_progress", ""),
        (4, "in_progress", claim),
        (5, "cancelling", claim),
        (6, "cancelled", ""),
        (7, "finalizing", claim),
        (8, "completed", ""),
        (9, "failed", ""),
        (10, "expired", ""),
        (11, "validating", lapsed),
        (12, "validating", released),
    ];
    for (n, status, ownership_sql) in setups {
        c.create(&new_batch(n, &a)).await.unwrap();
        let ownership_sql = if ownership_sql.is_empty() {
            String::new()
        } else {
            format!(", {ownership_sql}")
        };
        exec(
            &pg,
            &c,
            &format!(
                "UPDATE {{b}} SET status = '{status}', \
                 in_progress_at = CASE WHEN '{status}' NOT IN ('validating', 'cancelled') THEN 1 END, \
                 finalizing_at = CASE WHEN '{status}' = 'finalizing' THEN 2 END, \
                 completed_at = CASE WHEN '{status}' = 'completed' THEN 3 END, \
                 failed_at = CASE WHEN '{status}' = 'failed' THEN 3 END, \
                 expired_at = CASE WHEN '{status}' = 'expired' THEN 3 END, \
                 cancelling_at = CASE WHEN '{status}' IN ('cancelling', 'cancelled') THEN 5 END, \
                 cancelled_at = CASE WHEN '{status}' = 'cancelled' THEN 6 END{ownership_sql} WHERE id = '{}'",
                bid(n)
            ),
        )
        .await;
    }
    let now = db_now(&pg).await;

    let cancelled = c.request_cancel(&a, &bid(1)).await.unwrap().unwrap();
    assert_eq!(cancelled.status, BatchStatus::Cancelled);
    let at = cancelled.timestamps;
    assert!(at.cancelling_at.is_some_and(|t| t >= now), "{at:?}");
    assert_eq!(at.cancelled_at, at.cancelling_at);
    assert_eq!(ownership(&pg, &c, &bid(1)).await, (None, 0, None));
    assert_eq!(stored_headers(&pg, &c, &bid(1)).await, None);

    for n in [2, 3, 4, 11, 12] {
        let cancelling = c.request_cancel(&a, &bid(n)).await.unwrap().unwrap();
        assert_eq!(cancelling.status, BatchStatus::Cancelling, "batch {n}");
        assert!(
            cancelling
                .timestamps
                .cancelling_at
                .is_some_and(|t| t >= now)
        );
        assert_eq!(cancelling.timestamps.cancelled_at, None, "batch {n}");
        assert_eq!(
            c.get(&a, &bid(n)).await.unwrap().unwrap(),
            cancelling,
            "batch {n} is stored as returned"
        );
        assert!(
            stored_headers(&pg, &c, &bid(n)).await.is_some(),
            "batch {n} keeps its headers for the worker that finishes it"
        );
    }
    let (worker, epoch, lease) = ownership(&pg, &c, &bid(11)).await;
    assert_eq!(
        (worker.as_deref(), epoch, lease),
        (Some("w1"), 1, Some(1)),
        "a lapsed claim is left for the next claim to finish"
    );
    assert_eq!(
        ownership(&pg, &c, &bid(12)).await,
        (None, 2, None),
        "a released batch was claimed before, so a worker may hold ledger lines"
    );
    let (worker, epoch, lease) = ownership(&pg, &c, &bid(2)).await;
    assert_eq!(
        (worker.as_deref(), epoch),
        (Some("w1"), 1),
        "cancel never changes ownership"
    );
    assert!(lease.is_some());
    assert_eq!(ownership(&pg, &c, &bid(3)).await, (None, 0, None));

    let unchanged = c.request_cancel(&a, &bid(5)).await.unwrap().unwrap();
    assert_eq!(unchanged.status, BatchStatus::Cancelling);
    assert_eq!(unchanged.timestamps.cancelling_at, Some(5));
    let unchanged = c.request_cancel(&a, &bid(6)).await.unwrap().unwrap();
    assert_eq!(unchanged.status, BatchStatus::Cancelled);
    assert_eq!(
        (
            unchanged.timestamps.cancelling_at,
            unchanged.timestamps.cancelled_at
        ),
        (Some(5), Some(6))
    );
    for n in [1, 2] {
        let again = c.request_cancel(&a, &bid(n)).await.unwrap().unwrap();
        assert_eq!(
            again,
            c.get(&a, &bid(n)).await.unwrap().unwrap(),
            "repeat on {n}"
        );
    }

    for (n, status) in [
        (7, BatchStatus::Finalizing),
        (8, BatchStatus::Completed),
        (9, BatchStatus::Failed),
        (10, BatchStatus::Expired),
    ] {
        let before = c.get(&a, &bid(n)).await.unwrap().unwrap();
        assert!(
            matches!(
                c.request_cancel(&a, &bid(n)).await,
                Err(BatchCatalogError::NotCancellable { status: current }) if current == status
            ),
            "batch {n}"
        );
        assert_eq!(c.get(&a, &bid(n)).await.unwrap().unwrap(), before);
    }
    assert!(c.request_cancel(&a, &bid(99)).await.unwrap().is_none());
}

/// Wait until `count` cancel statements wait on a row lock.
async fn wait_for_lock_waiters(pool: &PgPool, count: i64) {
    for _ in 0..200 {
        let waiting: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' \
             AND query LIKE '%cancelling%'",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        if waiting >= count {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{count} sessions never waited on a lock");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_cancels_agree_on_one_transition() {
    let pg = Postgres::start().await;
    let c = Arc::new(catalog(&pg).await);
    let a = owner("t1", "alice");
    c.create(&new_batch(1, &a)).await.unwrap();
    let mut held = pg.pool.begin().await.unwrap();
    sqlx::query(AssertSqlSafe(format!(
        "SELECT 1 FROM {} WHERE id = $1 FOR UPDATE",
        c.table()
    )))
    .bind(bid(1).as_str())
    .execute(&mut *held)
    .await
    .unwrap();
    let mut tasks = JoinSet::new();
    for _ in 0..2 {
        let (c, a) = (Arc::clone(&c), a.clone());
        tasks.spawn(async move { c.request_cancel(&a, &bid(1)).await });
    }
    wait_for_lock_waiters(&pg.pool, 2).await;
    assert!(
        tasks.try_join_next().is_none(),
        "both cancels are blocked behind the held row lock"
    );
    held.commit().await.unwrap();
    let mut results = Vec::new();
    while let Some(result) = tasks.join_next().await {
        results.push(result.unwrap().unwrap().unwrap());
    }
    let stored = c.get(&a, &bid(1)).await.unwrap().unwrap();
    assert_eq!(stored.status, BatchStatus::Cancelled);
    assert_eq!(
        results,
        [stored.clone(), stored],
        "both callers see the one cancellation"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancel_racing_a_claim_sees_the_claim() {
    let pg = Postgres::start().await;
    let c = Arc::new(catalog(&pg).await);
    let a = owner("t1", "alice");
    c.create(&new_batch(1, &a)).await.unwrap();
    let mut claim = pg.pool.begin().await.unwrap();
    sqlx::query(AssertSqlSafe(format!(
        "UPDATE {} SET worker_id = 'w1', epoch = epoch + 1, \
         lease_expires_at = floor(extract(epoch FROM now()))::bigint + 60 \
         WHERE id = $1 AND worker_id IS NULL",
        c.table()
    )))
    .bind(bid(1).as_str())
    .execute(&mut *claim)
    .await
    .unwrap();
    let cancel = {
        let (c, a) = (Arc::clone(&c), a.clone());
        tokio::spawn(async move { c.request_cancel(&a, &bid(1)).await })
    };
    wait_for_lock_waiters(&pg.pool, 1).await;
    assert!(!cancel.is_finished(), "the cancel waits for the claim");
    claim.commit().await.unwrap();
    let cancelled = cancel.await.unwrap().unwrap().unwrap();
    assert_eq!(
        cancelled.status,
        BatchStatus::Cancelling,
        "the claimed batch is left to its worker"
    );
    assert_eq!(cancelled.timestamps.cancelled_at, None);
    assert_eq!(ownership(&pg, &c, &bid(1)).await.1, 1);

    c.create(&new_batch(2, &a)).await.unwrap();
    let mut finalize = pg.pool.begin().await.unwrap();
    sqlx::query(AssertSqlSafe(format!(
        "UPDATE {} SET status = 'finalizing', in_progress_at = 1, finalizing_at = 2 WHERE id = $1",
        c.table()
    )))
    .bind(bid(2).as_str())
    .execute(&mut *finalize)
    .await
    .unwrap();
    let cancel = {
        let (c, a) = (Arc::clone(&c), a.clone());
        tokio::spawn(async move { c.request_cancel(&a, &bid(2)).await })
    };
    wait_for_lock_waiters(&pg.pool, 1).await;
    assert!(!cancel.is_finished(), "the cancel waits for the transition");
    finalize.commit().await.unwrap();
    assert!(matches!(
        cancel.await.unwrap(),
        Err(BatchCatalogError::NotCancellable {
            status: BatchStatus::Finalizing
        })
    ));
}

#[tokio::test]
async fn ownership_columns_are_constrained() {
    let pg = Postgres::start().await;
    let c = catalog(&pg).await;
    c.create(&new_batch(1, &owner("t1", "a"))).await.unwrap();
    for bad in [
        "UPDATE {b} SET worker_id = 'w1'",
        "UPDATE {b} SET lease_expires_at = 1",
        "UPDATE {b} SET epoch = -1",
        "UPDATE {b} SET status = 'done'",
        "UPDATE {b} SET total_requests = -1",
        "UPDATE {b} SET status = 'in_progress'",
        "UPDATE {b} SET status = 'finalizing', in_progress_at = 1",
        "UPDATE {b} SET status = 'cancelling'",
        "UPDATE {b} SET status = 'cancelled', cancelling_at = 1",
        "UPDATE {b} SET status = 'cancelled', cancelled_at = 1",
        "UPDATE {b} SET status = 'completed'",
        "UPDATE {b} SET status = 'failed'",
        "UPDATE {b} SET status = 'expired'",
        "UPDATE {b} SET total_requests = 2, completed_requests = 2, failed_requests = 1",
        "UPDATE {b} SET expires_at = created_at - 1",
    ] {
        let result = sqlx::raw_sql(AssertSqlSafe(bad.replace("{b}", c.table().as_str())))
            .execute(&pg.pool)
            .await;
        assert!(result.is_err(), "{bad}");
    }
    exec(
        &pg,
        &c,
        "UPDATE {b} SET worker_id = 'w1', lease_expires_at = 1, epoch = 1",
    )
    .await;
    exec(
        &pg,
        &c,
        "UPDATE {b} SET status = 'cancelled', cancelling_at = 1, cancelled_at = 2, \
         total_requests = 3, completed_requests = 2, failed_requests = 1, expires_at = created_at",
    )
    .await;
}

#[tokio::test]
async fn closed_pool_fails_fast_as_unavailable() {
    let pg = Postgres::start().await;
    let c = catalog(&pg).await;
    let a = owner("t1", "a");
    pg.pool.close().await;
    let error = c.create(&new_batch(1, &a)).await.unwrap_err();
    assert_eq!(failure(&error), BackendFailure::Unavailable);
    let error = c.get(&a, &bid(1)).await.unwrap_err();
    assert_eq!(failure(&error), BackendFailure::Unavailable);
    let error = c.list(&a, &query(1, None)).await.unwrap_err();
    assert_eq!(failure(&error), BackendFailure::Unavailable);
    let error = c.request_cancel(&a, &bid(1)).await.unwrap_err();
    assert_eq!(failure(&error), BackendFailure::Unavailable);
}

#[tokio::test]
async fn corrupt_rows_are_reported_not_returned() {
    let pg = Postgres::start().await;
    let c = catalog(&pg).await;
    let a = owner("t1", "a");
    for n in 1..=6 {
        c.create(&new_batch(n, &a)).await.unwrap();
    }
    let corruptions = [
        (1, "endpoint = 'not-a-path'"),
        (2, "completion_window = '1d'"),
        (3, "metadata = '{\"k\": 1}'"),
        (4, "errors = '[{\"message\": \"no code\"}]'"),
        (5, "output_expires_after = 60"),
        (6, "errors = '\"text\"'"),
    ];
    for (n, set) in corruptions {
        exec(
            &pg,
            &c,
            &format!("UPDATE {{b}} SET {set} WHERE id = '{}'", bid(n)),
        )
        .await;
        let error = c.get(&a, &bid(n)).await.unwrap_err();
        assert_eq!(failure(&error), BackendFailure::NonRetryable, "{set}");
    }
    let error = c.list(&a, &query(10, None)).await.unwrap_err();
    assert_eq!(failure(&error), BackendFailure::NonRetryable);
    exec(&pg, &c, "DROP TABLE {b} CASCADE").await;
    let error = c.create(&new_batch(7, &a)).await.unwrap_err();
    assert_eq!(failure(&error), BackendFailure::NonRetryable);
}

/// Seed a mixed-status, multi-tenant table large enough for the planner to
/// prefer indexes.
async fn seed_indexed_table(pg: &Postgres, c: &PostgresBatchCatalog) {
    exec(
        pg,
        c,
        "INSERT INTO {b} (id, tenant_id, owner_issuer, owner_subject, endpoint, input_file_id, \
                          completion_window, status, created_at, expires_at, worker_id, epoch, \
                          lease_expires_at, in_progress_at, cancelling_at, finalizing_at, \
                          failed_at, completed_at) \
         SELECT 'batch_' || lpad(to_hex(n), 32, '0'), 'tenant' || (n % 100), 'i', 's', \
                '/v1/chat/completions', 'file-' || lpad(to_hex(n), 32, '0'), '24h', \
                s, n / 3, n / 3 + 86400, \
                CASE WHEN n % 40 = 1 THEN 'w' END, n % 7 + 1, \
                CASE WHEN n % 40 = 1 THEN floor(extract(epoch FROM now()))::bigint + 3600 END, \
                CASE WHEN s <> 'validating' THEN n / 3 END, \
                CASE WHEN s = 'cancelling' THEN n / 3 END, \
                CASE WHEN s = 'finalizing' THEN n / 3 END, \
                CASE WHEN s = 'failed' THEN n / 3 END, \
                CASE WHEN s = 'completed' THEN n / 3 END \
         FROM (SELECT n, CASE WHEN n % 20 = 0 THEN 'validating' WHEN n % 20 = 1 THEN 'in_progress' \
                              WHEN n % 20 = 2 THEN 'cancelling' WHEN n % 20 = 3 THEN 'finalizing' \
                              WHEN n % 20 = 4 THEN 'failed' ELSE 'completed' END AS s \
               FROM generate_series(1, 20000) n) g; \
         ANALYZE {b}",
    )
    .await;
}

/// The plan the planner picks on its own for `sql`, prepared with
/// parameter `types` and executed with `args`.
async fn explain_prepared(pg: &Postgres, sql: &str, types: &str, args: &str) -> String {
    let mut tx = pg.pool.begin().await.unwrap();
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

/// The plan of the production paging statement, prepared with the parameter
/// types `list` binds. `generic` forces the generic plan.
async fn explain_page(
    pg: &Postgres,
    c: &PostgresBatchCatalog,
    paged: bool,
    generic: bool,
) -> String {
    let sql = c.list_statement(paged);
    let (types, args) = if paged {
        (
            "text, bigint, text, bigint",
            format!("'tenant7', 4000, '{}', 11", bid(12_007)),
        )
    } else {
        ("text, bigint", "'tenant7', 11".to_owned())
    };
    let mode = if generic {
        "force_generic_plan"
    } else {
        "force_custom_plan"
    };
    let mut tx = pg.pool.begin().await.unwrap();
    sqlx::raw_sql(AssertSqlSafe(format!(
        "SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off; SET LOCAL enable_sort = off; \
         SET LOCAL plan_cache_mode = {mode}; PREPARE page({types}) AS {sql}"
    )))
    .execute(&mut *tx)
    .await
    .unwrap();
    let plan: Vec<String> =
        sqlx::query_scalar(AssertSqlSafe(format!("EXPLAIN EXECUTE page({args})")))
            .fetch_all(&mut *tx)
            .await
            .unwrap();
    sqlx::raw_sql("DEALLOCATE page")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    plan.join("\n")
}

/// Assert the plan scans the index with `suffix` and needs no sort.
fn assert_uses(plan: &str, c: &PostgresBatchCatalog, suffix: &str) {
    assert!(plan.contains(&c.table().derived(suffix)), "plan:\n{plan}");
    assert!(!plan.contains("Seq Scan"), "plan:\n{plan}");
    assert!(!plan.contains("Sort"), "plan:\n{plan}");
}

#[tokio::test]
async fn statements_use_their_indexes() {
    let pg = Postgres::start().await;
    let c = catalog(&pg).await;
    seed_indexed_table(&pg, &c).await;

    for (paged, generic) in [(false, false), (false, true), (true, false), (true, true)] {
        let plan = explain_page(&pg, &c, paged, generic).await;
        assert_uses(&plan, &c, "_list_idx");
        if paged {
            let index_cond = plan
                .lines()
                .find(|line| line.contains("Index Cond"))
                .unwrap_or_default();
            assert!(
                index_cond.contains("ROW(created_at, id) < ROW("),
                "the cursor must bound the index scan:\n{plan}"
            );
        }
    }

    let plan = explain_prepared(
        &pg,
        &claim_statement(c.table()),
        "text, bigint, bigint",
        "'w2', 60, 10",
    )
    .await;
    assert!(
        plan.contains(&c.table().derived("_claim_idx")),
        "plan:\n{plan}"
    );
    assert!(!plan.contains("Seq Scan"), "plan:\n{plan}");
    let claim_scan = plan
        .lines()
        .skip_while(|line| !line.contains("_claim_idx"))
        .take(3)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        claim_scan.contains("COALESCE(lease_expires_at"),
        "the lease bound must be an index condition:\n{plan}"
    );
}

#[tokio::test]
async fn quota_admission_is_atomic_across_replicas_and_idempotent_on_retry() {
    use batch_gateway_postgres::batches::quota::BatchQuota;
    let pg = Postgres::start().await;
    let c = catalog(&pg)
        .await
        .with_quota(BatchQuota::new(100, 40, 60).unwrap());
    let alice = owner("quota-tenant", "alice");
    let bob = owner("quota-tenant", "bob");
    let mut tasks = JoinSet::new();
    for n in 1..=16 {
        let replica = PostgresBatchCatalog::new(pg.db.clone(), c.table().clone())
            .with_quota(BatchQuota::new(100, 40, 60).unwrap());
        let batch = new_batch(n, if n % 2 == 0 { &alice } else { &bob });
        tasks.spawn(async move {
            let result = replica.create(&batch).await;
            (batch, result)
        });
    }
    let mut accepted = Vec::new();
    while let Some(result) = tasks.join_next().await {
        let (batch, result) = result.unwrap();
        match result {
            Ok(_) => accepted.push(batch),
            Err(BatchCatalogError::QuotaExceeded) => {
                assert!(
                    c.get(&alice, &batch.id).await.unwrap().is_none(),
                    "denial rolls back batch insertion"
                );
            }
            other => panic!("unexpected admission: {other:?}"),
        }
    }
    assert_eq!(
        accepted.len(),
        2,
        "replicas and subjects share the tenant budget"
    );
    for batch in &accepted {
        c.create(batch).await.unwrap(); // simulate a lost commit reply
    }
    let counts: (i64, String) = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT count(*), sum(charged_tokens)::text FROM {}_quota",
        c.table()
    )))
    .fetch_one(&pg.pool)
    .await
    .unwrap();
    assert_eq!(counts, (2, "80".into()));
    c.create(&new_batch(30, &owner("other-tenant", "alice")))
        .await
        .unwrap();

    // Even an old reservation remains charged after the token window passes.
    exec(&pg, &c, "UPDATE {b} SET created_at = created_at - 3600").await;
    assert!(matches!(
        c.create(&new_batch(31, &alice)).await,
        Err(BatchCatalogError::QuotaExceeded)
    ));
    // Cancellation before execution returns the full reservation atomically.
    c.request_cancel(&alice, &accepted.first().unwrap().id)
        .await
        .unwrap();
    let restarted = PostgresBatchCatalog::new(pg.db.clone(), c.table().clone())
        .with_quota(BatchQuota::new(100, 40, 60).unwrap());
    restarted.create(&new_batch(32, &alice)).await.unwrap();
}

#[tokio::test]
async fn archived_quota_charges_survive_deleted_batch_metadata() {
    use batch_gateway_postgres::batches::quota::BatchQuota;
    let pg = Postgres::start().await;
    let c = catalog(&pg)
        .await
        .with_quota(BatchQuota::new(100, 60, 60).unwrap());
    let alice = owner("quota-tenant", "alice");
    exec(&pg, &c, "INSERT INTO {b}_quota_history VALUES ('deleted-go-batch','quota-tenant',60,60,floor(extract(epoch FROM now()))::bigint)").await;
    assert!(matches!(
        c.create(&new_batch(1, &alice)).await,
        Err(BatchCatalogError::QuotaExceeded)
    ));
    assert!(c.get(&alice, &bid(1)).await.unwrap().is_none());
    exec(
        &pg,
        &c,
        "UPDATE {b}_quota_history SET settled_at=settled_at-61",
    )
    .await;
    c.create(&new_batch(1, &alice)).await.unwrap();
    c.create(&new_batch(1, &alice)).await.unwrap();
    assert!(matches!(
        c.create(&new_batch(2, &alice)).await,
        Err(BatchCatalogError::QuotaExceeded)
    ));
}
