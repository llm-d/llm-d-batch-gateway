//! The Postgres file catalog against a real Postgres: lifecycle transitions,
//! quota, listing, tenant isolation, expiry, cleanup leases and fencing,
//! concurrency, failure classification and index use.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test helpers outside #[test] functions fail loudly"
)]

mod common;

use std::{collections::HashSet, sync::Arc, time::Duration};

use batch_gateway_core::{files::catalog::NewFile, secret::Secret};
use batch_gateway_core::{
    files::{
        catalog::{
            BackendFailure, CatalogError, CleanupClaim, CleanupState, FileCatalog as _,
            FileCompletion,
        },
        contracts::FilePurpose,
        model::{FileId, FileInfo, FileListQuery, FilePage},
        store::{FileStore as _, StoreIdentity, object_store_adapter::ObjectStoreFileStore},
    },
    pagination::SortOrder,
};
use batch_gateway_postgres::{
    files::{
        FileCatalogInitError, PostgresFileCatalog, QUOTA_LOCK_SQL,
        schema::{files_table, store_binding_table, usage_table},
    },
    pool::{Database, PING_IDLE_AFTER, PostgresSettings, SslMode},
    schema::TableName,
};
use common::{Postgres, TempDir, completion, fid, new_file, owner, ready, system_file, test_store};
use sqlx::AssertSqlSafe;
use tokio::task::JoinSet;

/// Per-tenant quota used by most tests.
const LIMIT: u64 = 1_000;

/// Long lease so a claimed row stays unclaimable during a test.
const LONG: Duration = Duration::from_secs(3_600);

fn query(order: SortOrder, limit: u32) -> FileListQuery {
    FileListQuery {
        purpose: None,
        limit,
        order,
        after: None,
    }
}

fn ids(page: &FilePage) -> Vec<FileId> {
    page.data.iter().map(|record| record.id.clone()).collect()
}

fn failure(error: &CatalogError) -> BackendFailure {
    match error {
        CatalogError::Backend(backend) => backend.failure,
        other => panic!("expected a backend error, got {other:?}"),
    }
}

#[tokio::test]
async fn tenant_isolation_and_same_tenant_visibility() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    let (a, b, other) = (
        owner("t1", "alice"),
        owner("t1", "bob"),
        owner("t2", "alice"),
    );
    let record = ready(&c, &a, &fid(1), 10, FilePurpose::Assistants).await;
    assert_eq!(record.filename, format!("{}.txt", fid(1)));
    assert_eq!(record.purpose, FilePurpose::Assistants);
    assert_eq!(record.expires_at, None);

    let stored = c.get_ready(&b, &fid(1)).await.unwrap().unwrap();
    assert_eq!(stored.info, record);
    assert_eq!(stored.storage_key, format!("key-{}", fid(1)));
    assert_eq!(
        ids(&c.list_ready(&b, &query(SortOrder::Asc, 10)).await.unwrap()),
        [fid(1)]
    );

    assert!(c.get_ready(&other, &fid(1)).await.unwrap().is_none());
    assert!(
        c.list_ready(&other, &query(SortOrder::Asc, 10))
            .await
            .unwrap()
            .data
            .is_empty()
    );
    assert!(!c.mark_for_deletion(&other, &fid(1)).await.unwrap());
    assert!(matches!(
        c.complete_upload(&other, &fid(1), &completion(10, FilePurpose::Assistants))
            .await,
        Err(CatalogError::Conflict)
    ));
    assert!(matches!(c.fail_upload(&other, &fid(1)).await, Ok(())));
    assert_eq!(
        pg.row(&c, &fid(1)).await.unwrap().0,
        "ready",
        "a foreign fail is a no-op"
    );
    assert!(c.mark_for_deletion(&b, &fid(1)).await.unwrap());
    assert!(c.get_ready(&a, &fid(1)).await.unwrap().is_none());
}

#[tokio::test]
async fn pending_failed_and_deleted_rows_are_hidden_and_expired_ones_are_not() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    let a = owner("t1", "alice");
    c.create_pending(&new_file(&fid(1), &a, 1)).await.unwrap();
    c.create_pending(&new_file(&fid(2), &a, 1)).await.unwrap();
    c.fail_upload(&a, &fid(2)).await.unwrap();
    ready(&c, &a, &fid(3), 1, FilePurpose::Batch).await;
    pg.exec(
        &c,
        &format!("UPDATE {{f}} SET expires_at = 1 WHERE id = '{}'", fid(3)),
    )
    .await;
    ready(&c, &a, &fid(4), 1, FilePurpose::Batch).await;
    c.mark_for_deletion(&a, &fid(4)).await.unwrap();
    ready(&c, &a, &fid(5), 1, FilePurpose::Batch).await;

    for id in [fid(1), fid(2), fid(4), fid(9)] {
        assert!(
            c.get_ready(&a, &id).await.unwrap().is_none(),
            "{id} must be hidden"
        );
    }
    assert!(
        c.get_ready(&a, &fid(3)).await.unwrap().is_some(),
        "an expired file is visible until the reaper marks it"
    );
    assert_eq!(
        ids(&c.list_ready(&a, &query(SortOrder::Asc, 10)).await.unwrap()),
        [fid(3), fid(5)]
    );
}

#[tokio::test]
async fn expiry_is_relative_to_creation_and_reaped_on_time() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    let a = owner("t1", "alice");
    c.create_pending(&new_file(&fid(1), &a, 5)).await.unwrap();
    let record = c
        .complete_upload(
            &a,
            &fid(1),
            &FileCompletion {
                bytes: 5,
                purpose: FilePurpose::Batch,
                expires_after: Some(Duration::from_millis(60_500)),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        record.expires_at,
        Some(record.created_at + 61),
        "rounded up"
    );
    assert!(c.get_ready(&a, &fid(1)).await.unwrap().is_some());

    c.create_pending(&new_file(&fid(2), &a, 5)).await.unwrap();
    c.complete_upload(
        &a,
        &fid(2),
        &FileCompletion {
            bytes: 5,
            purpose: FilePurpose::Batch,
            expires_after: Some(Duration::ZERO),
        },
    )
    .await
    .unwrap();
    assert!(
        c.get_ready(&a, &fid(2)).await.unwrap().is_some(),
        "an expired file stays visible until the reaper marks it"
    );
    assert_eq!(c.mark_expired_for_deletion(10).await.unwrap(), 1);
    assert_eq!(pg.row(&c, &fid(2)).await.unwrap().0, "deletion_pending");
    assert!(c.get_ready(&a, &fid(2)).await.unwrap().is_none());
    assert_eq!(c.mark_expired_for_deletion(10).await.unwrap(), 0);
}

#[tokio::test]
async fn paging_both_directions_purpose_filter_and_cursors() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    let a = owner("t1", "alice");
    let purposes = [
        FilePurpose::Assistants,
        FilePurpose::Batch,
        FilePurpose::Assistants,
        FilePurpose::Batch,
        FilePurpose::Assistants,
    ];
    for (i, purpose) in (0_u32..).zip(purposes) {
        ready(&c, &a, &fid(i), 1, purpose).await;
        let at = if i == 3 { 2 } else { i };
        pg.exec(
            &c,
            &format!("UPDATE {{f}} SET created_at = {at} WHERE id = '{}'", fid(i)),
        )
        .await;
    }

    let page = c.list_ready(&a, &query(SortOrder::Asc, 1)).await.unwrap();
    assert_eq!((ids(&page), page.has_more), (vec![fid(0)], true));
    let page = c.list_ready(&a, &query(SortOrder::Asc, 2)).await.unwrap();
    assert_eq!((ids(&page), page.has_more), (vec![fid(0), fid(1)], true));
    let mut q = query(SortOrder::Asc, 2);
    q.after = Some(fid(1));
    let page = c.list_ready(&a, &q).await.unwrap();
    assert_eq!((ids(&page), page.has_more), (vec![fid(2), fid(3)], true));
    q.after = Some(fid(3));
    let page = c.list_ready(&a, &q).await.unwrap();
    assert_eq!((ids(&page), page.has_more), (vec![fid(4)], false));
    let page = c.list_ready(&a, &query(SortOrder::Asc, 5)).await.unwrap();
    assert_eq!(page.data.len(), 5);
    assert!(
        !page.has_more,
        "a page that drains the list has no successor"
    );

    let page = c.list_ready(&a, &query(SortOrder::Desc, 2)).await.unwrap();
    assert_eq!((ids(&page), page.has_more), (vec![fid(4), fid(3)], true));
    let mut q = query(SortOrder::Desc, 10);
    q.after = Some(fid(3));
    assert_eq!(
        ids(&c.list_ready(&a, &q).await.unwrap()),
        [fid(2), fid(1), fid(0)]
    );

    let mut q = query(SortOrder::Asc, 10);
    q.purpose = Some("batch".to_owned());
    assert_eq!(ids(&c.list_ready(&a, &q).await.unwrap()), [fid(1), fid(3)]);
    q.purpose = Some("no-such-purpose".to_owned());
    assert!(c.list_ready(&a, &q).await.unwrap().data.is_empty());

    c.mark_for_deletion(&a, &fid(1)).await.unwrap();
    let mut q = query(SortOrder::Asc, 10);
    q.after = Some(fid(1));
    assert_eq!(
        ids(&c.list_ready(&a, &q).await.unwrap()),
        [fid(2), fid(3), fid(4)],
        "a cursor on a file hidden between pages still resolves"
    );

    q.after = Some(fid(99));
    assert!(matches!(
        c.list_ready(&a, &q).await,
        Err(CatalogError::InvalidCursor)
    ));
    q.after = Some(fid(0));
    assert!(matches!(
        c.list_ready(&owner("t2", "alice"), &q).await,
        Err(CatalogError::InvalidCursor)
    ));
    assert!(
        c.list_ready(&owner("empty", "x"), &query(SortOrder::Asc, 10))
            .await
            .unwrap()
            == FilePage {
                data: vec![],
                has_more: false
            }
    );
}

#[tokio::test]
async fn create_pending_is_idempotent_and_conflicts() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    let a = owner("t1", "alice");
    let file = new_file(&fid(1), &a, 100);
    assert_eq!(c.create_pending(&file).await.unwrap(), 100);
    assert_eq!(c.create_pending(&file).await.unwrap(), 100);
    assert_eq!(
        pg.usage(&c, "t1").await,
        100,
        "an identical retry must not reserve again"
    );

    let mut different = file.clone();
    different.filename = "other.txt".to_owned();
    assert!(matches!(
        c.create_pending(&different).await,
        Err(CatalogError::Conflict)
    ));
    let mut dup_key = new_file(&fid(2), &a, 1);
    dup_key.storage_key.clone_from(&file.storage_key);
    assert!(matches!(
        c.create_pending(&dup_key).await,
        Err(CatalogError::Conflict)
    ));
    let foreign = new_file(&fid(1), &owner("t2", "alice"), 100);
    assert!(matches!(
        c.create_pending(&foreign).await,
        Err(CatalogError::Conflict)
    ));
    let other_subject = new_file(&fid(1), &owner("t1", "bob"), 100);
    assert!(matches!(
        c.create_pending(&other_subject).await,
        Err(CatalogError::Conflict)
    ));
    let smaller = new_file(&fid(1), &a, 10);
    assert!(matches!(
        c.create_pending(&smaller).await,
        Err(CatalogError::Conflict)
    ));
    assert!(
        matches!(
            c.create_pending(&system_file(&fid(1), &a)).await,
            Err(CatalogError::Conflict)
        ),
        "a retry must use the same charge"
    );
    let huge = new_file(&fid(3), &a, u64::MAX);
    assert_eq!(c.create_pending(&huge).await.unwrap(), LIMIT - 100);
}

#[tokio::test]
async fn create_pending_retry_requires_a_pending_row() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    let a = owner("t1", "alice");
    let file = new_file(&fid(1), &a, 100);
    c.create_pending(&file).await.unwrap();
    c.complete_upload(&a, &fid(1), &completion(40, FilePurpose::Assistants))
        .await
        .unwrap();
    assert!(matches!(
        c.create_pending(&file).await,
        Err(CatalogError::Conflict)
    ));

    c.create_pending(&new_file(&fid(2), &a, 100)).await.unwrap();
    c.fail_upload(&a, &fid(2)).await.unwrap();
    assert!(matches!(
        c.create_pending(&new_file(&fid(2), &a, 100)).await,
        Err(CatalogError::Conflict)
    ));
}

#[tokio::test]
async fn reservation_is_capped_by_the_remaining_quota() {
    let pg = Postgres::start().await;
    let c = pg.catalog(100).await;
    let a = owner("t1", "alice");
    assert_eq!(
        c.create_pending(&new_file(&fid(1), &a, 30)).await.unwrap(),
        30
    );
    assert_eq!(
        c.create_pending(&new_file(&fid(2), &a, 500)).await.unwrap(),
        70
    );
    assert_eq!(pg.usage(&c, "t1").await, 100);
    assert_eq!(
        c.create_pending(&new_file(&fid(3), &a, 500)).await.unwrap(),
        0,
        "a tenant at its limit gets an empty reservation"
    );
    assert_eq!(
        pg.row(&c, &fid(3)).await.unwrap(),
        ("pending".to_owned(), 0)
    );
    let info = c
        .complete_upload(&a, &fid(3), &completion(0, FilePurpose::Batch))
        .await
        .unwrap();
    assert_eq!(info.bytes, 0, "a zero-byte file fits a tenant at its limit");
    assert!(matches!(
        c.complete_upload(&a, &fid(3), &completion(1, FilePurpose::Batch))
            .await,
        Err(CatalogError::Conflict)
    ));
    assert_eq!(
        c.create_pending(&new_file(&fid(4), &owner("t2", "bob"), 0))
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        c.create_pending(&new_file(&fid(5), &owner("t2", "bob"), 100))
            .await
            .unwrap(),
        100,
        "another tenant has its own quota"
    );
    pg.exec(
        &c,
        &format!(
            "DELETE FROM {{f}} WHERE id = '{}'; INSERT INTO {{f}}_usage VALUES ('t1', -30)",
            fid(1)
        ),
    )
    .await;
    assert_eq!(
        c.create_pending(&new_file(&fid(2), &a, 500)).await.unwrap(),
        70,
        "a retry returns the stored grant, not a new decision"
    );
    assert_eq!(pg.usage(&c, "t1").await, 70);
}

#[tokio::test]
async fn complete_upload_transitions_settles_and_retries() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    let a = owner("t1", "alice");
    c.create_pending(&new_file(&fid(1), &a, 100)).await.unwrap();
    assert!(matches!(
        c.complete_upload(&a, &fid(1), &completion(101, FilePurpose::Assistants))
            .await,
        Err(CatalogError::Conflict)
    ));
    assert_eq!(
        pg.row(&c, &fid(1)).await.unwrap(),
        ("pending".to_owned(), 100)
    );

    let done = FileCompletion {
        bytes: 60,
        purpose: FilePurpose::Assistants,
        expires_after: Some(Duration::from_secs(90)),
    };
    let record = c.complete_upload(&a, &fid(1), &done).await.unwrap();
    assert_eq!(record.bytes, 60);
    assert_eq!(record.expires_at, Some(record.created_at + 90));
    assert_eq!(pg.row(&c, &fid(1)).await.unwrap(), ("ready".to_owned(), 60));
    assert_eq!(pg.usage(&c, "t1").await, 60);
    assert_eq!(c.complete_upload(&a, &fid(1), &done).await.unwrap(), record);

    for changed in [
        FileCompletion {
            purpose: FilePurpose::Batch,
            ..done.clone()
        },
        FileCompletion {
            bytes: 59,
            ..done.clone()
        },
        FileCompletion {
            expires_after: None,
            ..done.clone()
        },
    ] {
        assert!(matches!(
            c.complete_upload(&a, &fid(1), &changed).await,
            Err(CatalogError::Conflict)
        ));
    }
    assert!(matches!(
        c.complete_upload(&a, &fid(9), &completion(1, FilePurpose::Batch))
            .await,
        Err(CatalogError::Conflict)
    ));

    c.create_pending(&new_file(&fid(2), &a, 100)).await.unwrap();
    c.create_pending(&new_file(&fid(3), &a, 100)).await.unwrap();
    assert_eq!(pg.usage(&c, "t1").await, 260);
    c.complete_upload(&a, &fid(2), &completion(100, FilePurpose::UserData))
        .await
        .unwrap();
    assert_eq!(pg.usage(&c, "t1").await, 260);
    c.complete_upload(&a, &fid(3), &completion(0, FilePurpose::UserData))
        .await
        .unwrap();
    assert_eq!(pg.usage(&c, "t1").await, 160);

    c.create_pending(&new_file(&fid(4), &a, 10)).await.unwrap();
    c.fail_upload(&a, &fid(4)).await.unwrap();
    assert!(matches!(
        c.complete_upload(&a, &fid(4), &completion(1, FilePurpose::UserData))
            .await,
        Err(CatalogError::Conflict)
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn complete_upload_charges_against_the_bytes_it_replaces() {
    let pg = Postgres::start().await;
    let c = Arc::new(pg.catalog(LIMIT).await);
    let a = owner("t1", "alice");
    c.create_pending(&new_file(&fid(1), &a, 100)).await.unwrap();
    let mut writer = pg.pool.begin().await.unwrap();
    sqlx::raw_sql(AssertSqlSafe(format!(
        "UPDATE {f} SET bytes = 60 WHERE id = '{id}'; INSERT INTO {u} VALUES ('t1', -40)",
        f = c.table(),
        u = usage_table(c.table()),
        id = fid(1)
    )))
    .execute(&mut *writer)
    .await
    .unwrap();
    let completing = {
        let (c, a) = (Arc::clone(&c), a.clone());
        tokio::spawn(async move {
            c.complete_upload(&a, &fid(1), &completion(50, FilePurpose::Batch))
                .await
        })
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
                 WHERE datname = current_database() AND wait_event_type = 'Lock')",
            )
            .fetch_one(&pg.pool)
            .await
            .unwrap();
            if waiting {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the completion must wait on the writer's row lock");
    writer.commit().await.unwrap();
    assert_eq!(completing.await.unwrap().unwrap().bytes, 50);
    assert_eq!(pg.row(&c, &fid(1)).await.unwrap(), ("ready".to_owned(), 50));
    assert_eq!(pg.usage(&c, "t1").await, 50);
}

#[tokio::test]
async fn fail_upload_is_idempotent_and_never_demotes() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    let a = owner("t1", "alice");
    c.create_pending(&new_file(&fid(1), &a, 10)).await.unwrap();
    c.fail_upload(&a, &fid(1)).await.unwrap();
    c.fail_upload(&a, &fid(1)).await.unwrap();
    assert_eq!(
        pg.row(&c, &fid(1)).await.unwrap(),
        ("failed".to_owned(), 10)
    );
    c.fail_upload(&a, &fid(9)).await.unwrap();

    ready(&c, &a, &fid(2), 10, FilePurpose::UserData).await;
    assert!(matches!(
        c.fail_upload(&a, &fid(2)).await,
        Err(CatalogError::Conflict)
    ));
    assert_eq!(pg.row(&c, &fid(2)).await.unwrap().0, "ready");
    c.mark_for_deletion(&a, &fid(2)).await.unwrap();
    assert!(matches!(
        c.fail_upload(&a, &fid(2)).await,
        Err(CatalogError::Conflict)
    ));
}

#[tokio::test]
async fn mark_for_deletion_outcomes() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    let a = owner("t1", "alice");
    ready(&c, &a, &fid(1), 10, FilePurpose::UserData).await;
    assert!(c.mark_for_deletion(&a, &fid(1)).await.unwrap());
    assert!(
        !c.mark_for_deletion(&a, &fid(1)).await.unwrap(),
        "a repeat is not a new mark"
    );
    assert!(!c.mark_for_deletion(&a, &fid(9)).await.unwrap());
    c.create_pending(&new_file(&fid(2), &a, 1)).await.unwrap();
    assert!(!c.mark_for_deletion(&a, &fid(2)).await.unwrap());
    ready(&c, &a, &fid(3), 10, FilePurpose::UserData).await;
    pg.exec(
        &c,
        &format!("UPDATE {{f}} SET expires_at = 1 WHERE id = '{}'", fid(3)),
    )
    .await;
    assert!(
        c.mark_for_deletion(&a, &fid(3)).await.unwrap(),
        "an expired file can still be deleted"
    );
    assert_eq!(c.mark_expired_for_deletion(10).await.unwrap(), 0);
    ready(&c, &a, &fid(4), 10, FilePurpose::UserData).await;
    pg.exec(
        &c,
        &format!("UPDATE {{f}} SET expires_at = 1 WHERE id = '{}'", fid(4)),
    )
    .await;
    assert_eq!(c.mark_expired_for_deletion(10).await.unwrap(), 1);
    assert!(!c.mark_for_deletion(&a, &fid(4)).await.unwrap());
    assert_eq!(pg.usage(&c, "t1").await, 31, "marking never changes usage");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_reservations_never_exceed_quota() {
    let pg = Postgres::start().await;
    let c = Arc::new(pg.catalog(LIMIT).await);
    let mut tasks = JoinSet::new();
    for i in 0..30 {
        let c = Arc::clone(&c);
        tasks.spawn(async move {
            let o = owner("t1", &format!("subject-{}", i % 5));
            c.create_pending(&new_file(&fid(i), &o, 100)).await
        });
    }
    let (mut full, mut empty) = (0, 0);
    while let Some(result) = tasks.join_next().await {
        match result.unwrap() {
            Ok(100) => full += 1,
            Ok(0) => empty += 1,
            other => panic!("unexpected {other:?}"),
        }
    }
    assert_eq!((full, empty), (10, 20));
    assert_eq!(pg.usage(&c, "t1").await, 1_000);
    pg.assert_within_quota(&c, LIMIT).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_reservations_and_completions_keep_the_ledger_exact() {
    let pg = Postgres::start().await;
    let c = Arc::new(pg.catalog(LIMIT).await);
    let mut tasks = JoinSet::new();
    for i in 0..30 {
        let c = Arc::clone(&c);
        tasks.spawn(async move {
            let o = owner("t1", &format!("subject-{}", i % 5));
            let reserved = c.create_pending(&new_file(&fid(i), &o, 100)).await?;
            let actual = if i % 3 == 0 { reserved } else { reserved / 2 };
            c.complete_upload(&o, &fid(i), &completion(actual, FilePurpose::Batch))
                .await
                .map(|_| ())
        });
    }
    while let Some(result) = tasks.join_next().await {
        result.unwrap().unwrap();
    }
    let usage = pg.usage(&c, "t1").await;
    assert!(usage <= 1_000, "{usage}");
    pg.assert_within_quota(&c, LIMIT).await;
    let more = u64::try_from(1_000 - usage).unwrap();
    assert_eq!(
        c.create_pending(&new_file(&fid(100), &owner("t1", "s"), 1_000))
            .await
            .unwrap(),
        more,
        "the next reservation sees every completion's release"
    );
    pg.assert_within_quota(&c, LIMIT).await;
}

/// Bytes of the tenant's rows reserved by uploads, which reservations keep
/// within the limit whatever output files are charged.
async fn reserved_rows(pg: &Postgres, c: &PostgresFileCatalog, tenant: &str) -> i64 {
    sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT coalesce(sum(bytes), 0)::bigint FROM {} \
         WHERE tenant_id = $1 AND NOT charge_on_completion",
        c.table()
    )))
    .bind(tenant)
    .fetch_one(&pg.pool)
    .await
    .unwrap()
}

/// Claim and purge every due cleanup row; the number purged.
async fn reap(c: &PostgresFileCatalog) -> usize {
    c.fail_abandoned_uploads(100).await.unwrap();
    let mut purged = 0;
    for claim in c.claim_cleanup(LONG, 100).await.unwrap() {
        purged += usize::from(c.complete_cleanup(&claim).await.unwrap());
    }
    purged
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn reservations_output_charges_and_purges_keep_the_ledger_exact() {
    let pg = Arc::new(Postgres::start().await);
    let c = Arc::new(pg.catalog(LIMIT).await);
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut writers = JoinSet::new();
    for task in 0..8_u32 {
        let c = Arc::clone(&c);
        writers.spawn(async move {
            let o = owner(if task < 6 { "t1" } else { "t2" }, &format!("s{task}"));
            let mut grants = Vec::new();
            for n in 0..12 {
                let id = fid(task * 100 + n);
                let reserved = c.create_pending(&new_file(&id, &o, 150)).await.unwrap();
                grants.push(reserved);
                if n % 4 == 3 {
                    c.fail_upload(&o, &id).await.unwrap();
                    continue;
                }
                let actual = if n % 2 == 0 { reserved } else { reserved / 3 };
                c.complete_upload(&o, &id, &completion(actual, FilePurpose::Batch))
                    .await
                    .unwrap();
                if n % 3 != 2 {
                    c.mark_for_deletion(&o, &id).await.unwrap();
                }
            }
            grants
        });
    }
    for task in 0..3_u32 {
        let c = Arc::clone(&c);
        writers.spawn(async move {
            let o = owner("t1", "worker");
            for n in 0..10 {
                let id = fid(10_000 + task * 100 + n);
                c.create_pending(&system_file(&id, &o)).await.unwrap();
                c.complete_upload(&o, &id, &completion(60, FilePurpose::BatchOutput))
                    .await
                    .unwrap();
                if n % 2 == 0 {
                    c.mark_for_deletion(&o, &id).await.unwrap();
                }
            }
            Vec::new()
        });
    }
    let reaper = {
        let (c, done) = (Arc::clone(&c), Arc::clone(&done));
        tokio::spawn(async move {
            let mut purged = 0;
            while !done.load(std::sync::atomic::Ordering::Relaxed) {
                purged += reap(&c).await;
                tokio::task::yield_now().await;
            }
            purged
        })
    };
    let monitor = {
        let (pg, c, done) = (Arc::clone(&pg), Arc::clone(&c), Arc::clone(&done));
        tokio::spawn(async move {
            let mut checks = 0_u32;
            while !done.load(std::sync::atomic::Ordering::Relaxed) {
                for tenant in ["t1", "t2"] {
                    let reserved = reserved_rows(&pg, &c, tenant).await;
                    assert!(
                        reserved <= i64::try_from(LIMIT).unwrap(),
                        "{tenant}: {reserved}"
                    );
                }
                checks += 1;
            }
            checks
        })
    };
    let mut grants = Vec::new();
    while let Some(result) = writers.join_next().await {
        grants.extend(result.unwrap());
    }
    assert!(
        grants.contains(&150),
        "some reservations are granted in full"
    );
    assert!(grants.contains(&0), "some reservations meet the limit");
    done.store(true, std::sync::atomic::Ordering::Relaxed);
    assert!(
        reaper.await.unwrap() > 0,
        "the reaper purged while writers ran"
    );
    assert!(monitor.await.unwrap() > 0);
    pg.assert_ledger_matches_rows(&c).await;
    pg.exec(&c, "UPDATE {f} SET lease_until = 1").await;
    while reap(&c).await > 0 {}
    pg.assert_ledger_matches_rows(&c).await;
    let kept: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT count(*) FROM {} WHERE state <> 'ready'",
        c.table()
    )))
    .fetch_one(&pg.pool)
    .await
    .unwrap();
    assert_eq!(kept, 0, "only files never deleted remain");
    for (n, tenant) in [(90_000, "t1"), (90_001, "t2")] {
        let usage = pg.usage(&c, tenant).await;
        assert!(reserved_rows(&pg, &c, tenant).await <= i64::try_from(LIMIT).unwrap());
        assert_eq!(
            c.create_pending(&new_file(&fid(n), &owner(tenant, "last"), LIMIT))
                .await
                .unwrap(),
            u64::try_from((i64::try_from(LIMIT).unwrap() - usage).max(0)).unwrap(),
            "{tenant}: the next reservation sees exactly what the rows hold"
        );
    }
    pg.assert_ledger_matches_rows(&c).await;
}

#[tokio::test]
async fn the_usage_ledger_is_folded_by_each_reservation() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT * 100).await;
    let a = owner("t1", "alice");
    for i in 0..40 {
        assert_eq!(
            c.create_pending(&new_file(&fid(i), &a, 100)).await.unwrap(),
            100
        );
        c.complete_upload(&a, &fid(i), &completion(10, FilePurpose::Batch))
            .await
            .unwrap();
    }
    let entries: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT count(*) FROM {} WHERE tenant_id = 't1'",
        usage_table(c.table())
    )))
    .fetch_one(&pg.pool)
    .await
    .unwrap();
    assert_eq!(entries, 2, "the folded entry and the last completion");
    assert_eq!(pg.usage(&c, "t1").await, 400);
    c.create_pending(&system_file(&fid(50), &a)).await.unwrap();
    c.complete_upload(&a, &fid(50), &completion(7, FilePurpose::BatchOutput))
        .await
        .unwrap();
    assert_eq!(pg.usage(&c, "t1").await, 407);
}

/// The per-tenant ledger rebuild documented for operators.
fn documented_rebuild() -> &'static str {
    let doc = include_str!("../../../docs/operations.md");
    let section = doc.split("### Storage quota ledger").nth(1).unwrap();
    let block = section.split("```sql\n").nth(1).unwrap();
    block.split("```").next().unwrap()
}

#[tokio::test]
async fn the_documented_ledger_rebuild_repairs_outside_writes() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    let a = owner("t1", "alice");
    ready(&c, &a, &fid(1), 100, FilePurpose::Batch).await;
    ready(&c, &a, &fid(2), 200, FilePurpose::Batch).await;
    ready(&c, &owner("t2", "bob"), &fid(3), 50, FilePurpose::Batch).await;
    pg.exec(
        &c,
        &format!(
            "UPDATE {{f}} SET bytes = 30 WHERE id = '{}'; DELETE FROM {{f}} WHERE id = '{}'",
            fid(1),
            fid(2)
        ),
    )
    .await;
    assert_eq!(
        c.create_pending(&new_file(&fid(4), &a, LIMIT))
            .await
            .unwrap(),
        LIMIT - 300,
        "the ledger still holds what the gateway last wrote"
    );
    c.fail_upload(&a, &fid(4)).await.unwrap();
    pg.exec(
        &c,
        "UPDATE {f} SET bytes = 0 WHERE id = (SELECT id FROM {f} WHERE state = 'failed')",
    )
    .await;
    let rebuild = documented_rebuild()
        .replace("batch_gateway_files", c.table().as_str())
        .replace("TENANT", "t1");
    sqlx::raw_sql(AssertSqlSafe(rebuild))
        .execute(&pg.pool)
        .await
        .unwrap();
    pg.assert_ledger_matches_rows(&c).await;
    assert_eq!(pg.usage(&c, "t1").await, 30);
    assert_eq!(pg.usage(&c, "t2").await, 50, "other tenants are untouched");
    assert_eq!(
        c.create_pending(&new_file(&fid(5), &a, LIMIT))
            .await
            .unwrap(),
        LIMIT - 30
    );
    pg.assert_within_quota(&c, LIMIT).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quota_lock_does_not_block_same_tenant_on_other_table() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    let other = pg.catalog(LIMIT).await;
    let mut held = pg.pool.begin().await.unwrap();
    sqlx::query(QUOTA_LOCK_SQL)
        .bind(c.table().as_str())
        .bind("t1")
        .execute(&mut *held)
        .await
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(3),
        other.create_pending(&new_file(&fid(1), &owner("t1", "s"), 10)),
    )
    .await
    .expect("same tenant on another table must not wait on this table's lock")
    .unwrap();
    held.rollback().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quota_lock_serializes_a_tenant_but_not_others() {
    let pg = Postgres::start().await;
    let c = Arc::new(pg.catalog(LIMIT).await);
    let mut held = pg.pool.begin().await.unwrap();
    sqlx::query(QUOTA_LOCK_SQL)
        .bind(c.table().as_str())
        .bind("t1")
        .execute(&mut *held)
        .await
        .unwrap();
    let blocked = {
        let c = Arc::clone(&c);
        tokio::spawn(async move {
            c.create_pending(&new_file(&fid(1), &owner("t1", "s"), 10))
                .await
        })
    };
    tokio::time::timeout(
        Duration::from_secs(3),
        c.create_pending(&new_file(&fid(2), &owner("t2", "s"), 10)),
    )
    .await
    .expect("another tenant must not wait on t1's lock")
    .unwrap();
    pg.wait_for_advisory_waiter().await;
    assert!(!blocked.is_finished());
    held.rollback().await.unwrap();
    blocked.await.unwrap().unwrap();
    pg.assert_within_quota(&c, LIMIT).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_group_leader_passes_its_queue_on() {
    let pg = Postgres::start().await;
    let c = Arc::new(pg.catalog(LIMIT).await);
    let mut held = pg.pool.begin().await.unwrap();
    sqlx::query(QUOTA_LOCK_SQL)
        .bind(c.table().as_str())
        .bind("t1")
        .execute(&mut *held)
        .await
        .unwrap();
    let leader = {
        let c = Arc::clone(&c);
        tokio::spawn(async move {
            c.create_pending(&new_file(&fid(1), &owner("t1", "s"), 100))
                .await
        })
    };
    pg.wait_for_advisory_waiter().await;
    let mut queued = JoinSet::new();
    for n in 2..=6 {
        let c = Arc::clone(&c);
        queued.spawn(async move {
            c.create_pending(&new_file(&fid(n), &owner("t1", "s"), 100))
                .await
        });
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    leader.abort();
    assert!(leader.await.unwrap_err().is_cancelled());
    held.rollback().await.unwrap();
    while let Some(granted) = queued.join_next().await {
        assert_eq!(
            granted.unwrap().unwrap(),
            100,
            "the queue survives its leader"
        );
    }
    let leader_row = pg.row(&c, &fid(1)).await;
    let leader_bytes = leader_row.map_or(0, |(state, bytes)| {
        assert_eq!(state, "pending");
        bytes
    });
    assert_eq!(pg.usage(&c, "t1").await, 500 + leader_bytes);
    pg.assert_within_quota(&c, LIMIT).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_quota_lock_times_out_as_retryable() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    let mut held = pg.pool.begin().await.unwrap();
    sqlx::query(QUOTA_LOCK_SQL)
        .bind(c.table().as_str())
        .bind("t1")
        .execute(&mut *held)
        .await
        .unwrap();
    let error = c
        .create_pending(&new_file(&fid(1), &owner("t1", "s"), 10))
        .await
        .unwrap_err();
    assert_eq!(failure(&error), BackendFailure::Retryable, "{error:?}");
    held.rollback().await.unwrap();
    assert!(pg.row(&c, &fid(1)).await.is_none());
}

#[tokio::test]
async fn quota_frees_only_at_purge() {
    let pg = Postgres::start().await;
    let c = pg.catalog(100).await;
    let a = owner("t1", "alice");
    c.create_pending(&new_file(&fid(1), &a, 100)).await.unwrap();
    assert_eq!(
        c.create_pending(&new_file(&fid(2), &a, 1)).await.unwrap(),
        0
    );
    assert_eq!(
        c.fail_abandoned_uploads(10).await.unwrap(),
        0,
        "a fresh upload is not abandoned"
    );
    pg.exec(
        &c,
        &format!("UPDATE {{f}} SET abandon_at = 1 WHERE id = '{}'", fid(1)),
    )
    .await;
    assert_eq!(c.fail_abandoned_uploads(10).await.unwrap(), 1);
    assert_eq!(pg.usage(&c, "t1").await, 100);
    assert_eq!(
        c.create_pending(&new_file(&fid(3), &a, 1)).await.unwrap(),
        0
    );
    let claims = c.claim_cleanup(LONG, 10).await.unwrap();
    let [claim] = claims.as_slice() else {
        panic!("expected one claim, got {claims:?}");
    };
    assert_eq!(claim.state, CleanupState::Failed);
    assert!(c.complete_cleanup(claim).await.unwrap());
    assert_eq!(pg.usage(&c, "t1").await, 0);
    assert!(pg.row(&c, &fid(1)).await.is_none());
    assert_eq!(
        c.create_pending(&new_file(&fid(4), &a, 100)).await.unwrap(),
        100
    );
}

#[tokio::test]
async fn sweeps_respect_their_limits() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    let a = owner("t1", "alice");
    for i in 0..5 {
        ready(&c, &a, &fid(i), 1, FilePurpose::UserData).await;
    }
    for i in 10..15 {
        c.create_pending(&new_file(&fid(i), &a, 1)).await.unwrap();
    }
    pg.exec(&c, "UPDATE {f} SET expires_at = 1 WHERE state = 'ready'")
        .await;
    pg.exec(&c, "UPDATE {f} SET abandon_at = 1 WHERE state = 'pending'")
        .await;
    assert_eq!(c.mark_expired_for_deletion(3).await.unwrap(), 3);
    assert_eq!(c.mark_expired_for_deletion(3).await.unwrap(), 2);
    assert_eq!(c.fail_abandoned_uploads(4).await.unwrap(), 4);
    assert_eq!(c.fail_abandoned_uploads(4).await.unwrap(), 1);
    assert_eq!(c.claim_cleanup(LONG, 7).await.unwrap().len(), 7);
    assert_eq!(c.claim_cleanup(LONG, 7).await.unwrap().len(), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delete_racing_expiry_marks_once() {
    let pg = Postgres::start().await;
    let c = Arc::new(pg.catalog(LIMIT).await);
    let a = owner("t1", "alice");
    for i in 0..10 {
        ready(&c, &a, &fid(i), 10, FilePurpose::UserData).await;
    }
    pg.exec(&c, "UPDATE {f} SET expires_at = 1").await;
    let sweeper = {
        let c = Arc::clone(&c);
        tokio::spawn(async move { c.mark_expired_for_deletion(100).await.unwrap() })
    };
    let mut deletes = JoinSet::new();
    for i in 0..10 {
        let (c, a) = (Arc::clone(&c), a.clone());
        deletes.spawn(async move { c.mark_for_deletion(&a, &fid(i)).await.unwrap() });
    }
    let mut deleted = 0;
    while let Some(outcome) = deletes.join_next().await {
        deleted += u32::from(outcome.unwrap());
    }
    assert_eq!(
        sweeper.await.unwrap() + deleted,
        10,
        "each expired file is marked once, by the client or the reaper"
    );
    for i in 0..10 {
        assert_eq!(pg.row(&c, &fid(i)).await.unwrap().0, "deletion_pending");
    }
    assert_eq!(pg.usage(&c, "t1").await, 100);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn complete_upload_racing_abandon_has_one_winner() {
    let pg = Postgres::start().await;
    let c = Arc::new(pg.catalog(LIMIT).await);
    let a = owner("t1", "alice");
    for i in 0..20 {
        c.create_pending(&new_file(&fid(i), &a, 10)).await.unwrap();
    }
    pg.exec(&c, "UPDATE {f} SET abandon_at = 1").await;
    let sweeper = {
        let c = Arc::clone(&c);
        tokio::spawn(async move { c.fail_abandoned_uploads(100).await.unwrap() })
    };
    let mut completions = JoinSet::new();
    for i in 0..20 {
        let (c, a) = (Arc::clone(&c), a.clone());
        completions.spawn(async move {
            let completed = match c
                .complete_upload(&a, &fid(i), &completion(10, FilePurpose::UserData))
                .await
            {
                Ok(_) => true,
                Err(CatalogError::Conflict) => false,
                Err(e) => panic!("losing completion must be a conflict, got {e:?}"),
            };
            (fid(i), completed)
        });
    }
    let mut won = 0;
    while let Some(result) = completions.join_next().await {
        let (id, completed) = result.unwrap();
        let state = pg.row(&c, &id).await.unwrap().0;
        assert_eq!(state, if completed { "ready" } else { "failed" }, "{id}");
        won += u32::from(completed);
    }
    assert_eq!(
        sweeper.await.unwrap() + won,
        20,
        "each file has exactly one winner"
    );
    pg.assert_within_quota(&c, LIMIT).await;
}

async fn deletion_pending(c: &PostgresFileCatalog, n: u32) {
    let a = owner("t1", "alice");
    for i in 0..n {
        ready(c, &a, &fid(i), 10, FilePurpose::UserData).await;
        c.mark_for_deletion(&a, &fid(i)).await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn competing_claimers_get_disjoint_rows() {
    let pg = Postgres::start().await;
    let c = Arc::new(pg.catalog(10_000).await);
    deletion_pending(&c, 30).await;
    let mut tasks = JoinSet::new();
    for _ in 0..4 {
        let c = Arc::clone(&c);
        tasks.spawn(async move { c.claim_cleanup(LONG, 10).await.unwrap() });
    }
    let mut seen = HashSet::new();
    while let Some(claims) = tasks.join_next().await {
        for claim in claims.unwrap() {
            assert!(seen.insert(claim.id), "row claimed twice");
        }
    }
    assert_eq!(seen.len(), 30);
}

#[tokio::test]
async fn lease_expiry_allows_takeover_and_fences_the_first_claim() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    deletion_pending(&c, 1).await;
    let first = c.claim_cleanup(LONG, 10).await.unwrap();
    let [first] = first.as_slice() else {
        panic!("expected one claim");
    };
    assert_eq!(first.state, CleanupState::DeletionPending);
    assert_eq!(first.owner, owner("t1", "alice"));
    assert_eq!(first.storage_key, format!("key-{}", fid(0)));
    assert!(
        c.claim_cleanup(LONG, 10).await.unwrap().is_empty(),
        "a leased row is not claimable"
    );
    pg.exec(&c, "UPDATE {f} SET lease_until = 1").await;
    let second = c.claim_cleanup(LONG, 10).await.unwrap();
    let [second] = second.as_slice() else {
        panic!("expected one reclaim");
    };
    assert_eq!(second.id, first.id);
    assert_ne!(second.claim_token, first.claim_token);
    assert!(
        !c.complete_cleanup(first).await.unwrap(),
        "the reclaim fences the first worker"
    );
    assert_eq!(pg.usage(&c, "t1").await, 10);
    assert!(c.complete_cleanup(second).await.unwrap());
    assert!(!c.complete_cleanup(second).await.unwrap());
    assert_eq!(pg.usage(&c, "t1").await, 0);
}

#[tokio::test]
async fn stale_complete_cleanup_releases_nothing() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    deletion_pending(&c, 2).await;
    assert_eq!(pg.usage(&c, "t1").await, 20);
    let claims = c.claim_cleanup(LONG, 10).await.unwrap();
    let stale = claims
        .iter()
        .find(|claim| claim.id == fid(0))
        .unwrap()
        .clone();
    assert!(c.complete_cleanup(&stale).await.unwrap());
    assert_eq!(pg.usage(&c, "t1").await, 10);
    assert!(!c.complete_cleanup(&stale).await.unwrap());
    assert_eq!(pg.usage(&c, "t1").await, 10);
    let other = claims.iter().find(|claim| claim.id == fid(1)).unwrap();
    for wrong in [
        CleanupClaim {
            state: CleanupState::Failed,
            ..other.clone()
        },
        CleanupClaim {
            storage_key: "other".to_owned(),
            ..other.clone()
        },
        CleanupClaim {
            claim_token: "forged".to_owned(),
            ..other.clone()
        },
    ] {
        assert!(!c.complete_cleanup(&wrong).await.unwrap());
    }
    assert_eq!(pg.usage(&c, "t1").await, 10);
}

#[tokio::test]
async fn stale_claim_cannot_purge_a_reused_id() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    let alice = owner("t1", "alice");
    deletion_pending(&c, 1).await;
    let stale = c.claim_cleanup(LONG, 10).await.unwrap().remove(0);
    pg.exec(&c, "UPDATE {f} SET lease_until = 1").await;
    let current = c.claim_cleanup(LONG, 10).await.unwrap().remove(0);
    assert!(c.complete_cleanup(&current).await.unwrap());
    c.create_pending(&new_file(&stale.id, &alice, 10))
        .await
        .unwrap();
    c.fail_upload(&alice, &stale.id).await.unwrap();
    pg.exec(&c, "UPDATE {f} SET state = 'deletion_pending'")
        .await;
    let before = pg.usage(&c, "t1").await;
    assert!(
        !c.complete_cleanup(&stale).await.unwrap(),
        "a claim matching ID, key and state but not the token is fenced"
    );
    assert_eq!(pg.usage(&c, "t1").await, before);
    pg.exec(&c, "UPDATE {f} SET lease_until = 1").await;
    let fresh = c.claim_cleanup(LONG, 10).await.unwrap().remove(0);
    assert!(c.complete_cleanup(&fresh).await.unwrap());
}

#[tokio::test]
async fn failed_rows_are_claimed_and_tokens_are_unique_per_row() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    let a = owner("t1", "alice");
    for i in 0..3 {
        c.create_pending(&new_file(&fid(i), &a, 1)).await.unwrap();
        c.fail_upload(&a, &fid(i)).await.unwrap();
    }
    let claims = c.claim_cleanup(LONG, 10).await.unwrap();
    assert_eq!(claims.len(), 3);
    assert!(
        claims
            .iter()
            .all(|claim| claim.state == CleanupState::Failed)
    );
    let tokens: HashSet<&str> = claims
        .iter()
        .map(|claim| claim.claim_token.as_str())
        .collect();
    assert_eq!(tokens.len(), 3);
    pg.exec(
        &c,
        "UPDATE {f} SET lease_until = extract(epoch FROM now())::bigint + 5",
    )
    .await;
    assert!(
        c.claim_cleanup(LONG, 10).await.unwrap().is_empty(),
        "only due rows are claimed"
    );
}

#[tokio::test]
async fn closed_pool_fails_fast_as_unavailable() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    pg.pool.close().await;
    let error = c
        .create_pending(&new_file(&fid(1), &owner("t1", "a"), 1))
        .await
        .unwrap_err();
    assert_eq!(failure(&error), BackendFailure::Unavailable);
    let error = c.get_ready(&owner("t1", "a"), &fid(1)).await.unwrap_err();
    assert_eq!(failure(&error), BackendFailure::Unavailable);
}

/// A catalog over a pool of four connections, all open and idle, with one
/// ready file of alice.
async fn warm_pool(pg: &Postgres) -> (Database, PostgresFileCatalog, FileInfo) {
    let db = PostgresSettings {
        ssl_mode: SslMode::Disable,
        max_connections: 4,
        ..PostgresSettings::new(Secret::new(pg.url.clone()))
    }
    .connect()
    .await
    .unwrap();
    let table = pg.migrated("dead").await.files;
    let c = PostgresFileCatalog::new(db.clone(), table, LIMIT, &test_store())
        .await
        .unwrap();
    let info = ready(&c, &owner("t1", "alice"), &fid(1), 10, FilePurpose::Batch).await;
    use_every_connection(&db).await;
    (db, c, info)
}

/// Take all four connections of `db` at once and wait until they are back
/// in the pool, so each was used just now.
async fn use_every_connection(db: &Database) {
    let mut held = Vec::new();
    for _ in 0..4 {
        held.push(db.pool().acquire().await.unwrap());
    }
    drop(held);
    tokio::time::timeout(Duration::from_secs(5), async {
        while db.pool().num_idle() < 4 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_dead_connection_idle_past_the_ping_threshold_is_replaced_before_use() {
    let pg = Postgres::start().await;
    let (db, c, info) = warm_pool(&pg).await;
    let a = owner("t1", "alice");
    for round in 0..2 {
        pg.terminate_other_sessions().await;
        tokio::time::sleep(PING_IDLE_AFTER + Duration::from_millis(100)).await;
        assert!(
            c.claim_cleanup(LONG, 10).await.unwrap().is_empty(),
            "round {round}: an unretried sweep gets a live connection"
        );
        pg.terminate_other_sessions().await;
        tokio::time::sleep(PING_IDLE_AFTER + Duration::from_millis(100)).await;
        assert_eq!(c.mark_expired_for_deletion(10).await.unwrap(), 0);
        pg.terminate_other_sessions().await;
        tokio::time::sleep(PING_IDLE_AFTER + Duration::from_millis(100)).await;
        assert_eq!(c.fail_abandoned_uploads(10).await.unwrap(), 0);
        assert_eq!(
            c.get_ready(&a, &fid(1)).await.unwrap().unwrap().info,
            info,
            "round {round}"
        );
    }
    db.close().await;
}

#[tokio::test]
async fn a_recently_used_dead_connection_fails_once_and_retried_operations_recover() {
    let pg = Postgres::start().await;
    let (db, c, info) = warm_pool(&pg).await;
    let a = owner("t1", "alice");
    for round in 0..3 {
        use_every_connection(&db).await;
        pg.terminate_other_sessions().await;
        let error = c.claim_cleanup(LONG, 10).await.unwrap_err();
        assert_eq!(failure(&error), BackendFailure::Retryable, "round {round}");
        assert!(
            c.claim_cleanup(LONG, 10).await.unwrap().is_empty(),
            "round {round}: after one failure every connection idle since is checked"
        );
        assert_eq!(c.mark_expired_for_deletion(10).await.unwrap(), 0);
        pg.terminate_other_sessions().await;
        assert_eq!(
            c.get_ready(&a, &fid(1)).await.unwrap().unwrap().info,
            info,
            "round {round}: a retried read recovers"
        );
        pg.terminate_other_sessions().await;
        assert_eq!(
            c.list_ready(&a, &query(SortOrder::Asc, 10))
                .await
                .unwrap()
                .data,
            std::slice::from_ref(&info),
            "round {round}"
        );
        pg.terminate_other_sessions().await;
        assert_eq!(
            c.create_pending(&new_file(&fid(10 + round), &a, 1))
                .await
                .unwrap(),
            1,
            "round {round}: a retried reservation recovers"
        );
    }
    pg.assert_within_quota(&c, LIMIT).await;
    db.close().await;
}

#[tokio::test]
async fn a_dead_connection_found_by_an_acquire_ping_marks_every_older_connection() {
    let pg = Postgres::start().await;
    let (db, c, info) = warm_pool(&pg).await;
    let a = owner("t1", "alice");
    pg.terminate_other_sessions().await;
    tokio::time::sleep(PING_IDLE_AFTER + Duration::from_millis(100)).await;
    assert_eq!(c.get_ready(&a, &fid(1)).await.unwrap().unwrap().info, info);
    pg.terminate_other_sessions().await;
    assert_eq!(c.get_ready(&a, &fid(1)).await.unwrap().unwrap().info, info);
    let mut held = Vec::new();
    for _ in 0..4 {
        held.push(db.pool().acquire().await.unwrap());
    }
    for (n, connection) in held.iter_mut().enumerate() {
        sqlx::query("SELECT 1")
            .execute(&mut **connection)
            .await
            .unwrap_or_else(|error| panic!("connection {n} was handed out dead: {error}"));
    }
    drop(held);
    db.close().await;
}

#[tokio::test]
async fn a_connection_held_across_a_loss_is_not_handed_out_dead() {
    let pg = Postgres::start().await;
    let (db, c, info) = warm_pool(&pg).await;
    let a = owner("t1", "alice");
    for round in 0..3 {
        let mut held = db.pool().acquire().await.unwrap();
        pg.terminate_other_sessions().await;
        let error = c.claim_cleanup(LONG, 10).await.unwrap_err();
        assert_eq!(failure(&error), BackendFailure::Retryable, "round {round}");
        assert!(c.claim_cleanup(LONG, 10).await.unwrap().is_empty());
        assert!(
            sqlx::query("SELECT 1").execute(&mut *held).await.is_err(),
            "round {round}: the held connection died with the others"
        );
        drop(held);
        use_every_connection(&db).await;
        assert_eq!(
            c.get_ready(&a, &fid(1)).await.unwrap().unwrap().info,
            info,
            "round {round}"
        );
    }
    db.close().await;
}

#[tokio::test]
async fn a_non_retryable_error_is_a_backend_error() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    pg.exec(&c, "DROP TABLE {f}").await;
    let error = c
        .create_pending(&new_file(&fid(1), &owner("t1", "a"), 1))
        .await
        .unwrap_err();
    assert_eq!(failure(&error), BackendFailure::NonRetryable);
}

#[tokio::test]
async fn corrupt_rows_are_reported_not_returned() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    let a = owner("t1", "alice");
    ready(&c, &a, &fid(1), 1, FilePurpose::UserData).await;
    pg.exec(
        &c,
        &format!(
            "UPDATE {{f}} SET purpose = 'mystery' WHERE id = '{}'",
            fid(1)
        ),
    )
    .await;
    let error = c.get_ready(&a, &fid(1)).await.unwrap_err();
    assert_eq!(failure(&error), BackendFailure::NonRetryable);
    let error = c
        .list_ready(&a, &query(SortOrder::Asc, 10))
        .await
        .unwrap_err();
    assert_eq!(failure(&error), BackendFailure::NonRetryable);
}

#[tokio::test]
async fn constructor_rejects_a_limit_above_bigint() {
    let pg = Postgres::start().await;
    let table = files_table("files").unwrap();
    let too_big = u64::try_from(i64::MAX).unwrap() + 1;
    assert!(matches!(
        PostgresFileCatalog::new(pg.db.clone(), table, too_big, &test_store()).await,
        Err(FileCatalogInitError::TenantLimitTooLarge(limit)) if limit == too_big
    ));
}

#[tokio::test]
async fn system_writes_reserve_nothing_and_charge_on_completion() {
    let pg = Postgres::start().await;
    let c = pg.catalog(100).await;
    let a = owner("t1", "alice");
    assert_eq!(
        c.create_pending(&system_file(&fid(1), &a)).await.unwrap(),
        0
    );
    assert_eq!(
        c.create_pending(&system_file(&fid(1), &a)).await.unwrap(),
        0,
        "an identical retry is accepted"
    );
    assert!(matches!(
        c.create_pending(&new_file(&fid(1), &a, 0)).await,
        Err(CatalogError::Conflict)
    ));
    assert_eq!(
        c.create_pending(&new_file(&fid(2), &a, 100)).await.unwrap(),
        100,
        "a pending system write leaves the whole quota to uploads"
    );
    let info = c
        .complete_upload(&a, &fid(1), &completion(250, FilePurpose::BatchOutput))
        .await
        .unwrap();
    assert_eq!(info.bytes, 250);
    assert_eq!(
        pg.row(&c, &fid(1)).await.unwrap(),
        ("ready".to_owned(), 250)
    );
    assert_eq!(
        pg.usage(&c, "t1").await,
        350,
        "the charge may pass the limit"
    );
    assert_eq!(
        c.complete_upload(&a, &fid(1), &completion(250, FilePurpose::BatchOutput))
            .await
            .unwrap(),
        info
    );
    assert_eq!(
        c.create_pending(&new_file(&fid(3), &a, 1)).await.unwrap(),
        0,
        "a tenant over its limit gets an empty reservation"
    );
}

#[tokio::test]
async fn the_abandon_sweep_honors_each_rows_deadline() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    let a = owner("t1", "alice");
    let short = NewFile {
        abandon_after: Duration::from_secs(1),
        ..new_file(&fid(1), &a, 10)
    };
    let long = NewFile {
        abandon_after: Duration::from_secs(3_600),
        ..system_file(&fid(2), &a)
    };
    c.create_pending(&short).await.unwrap();
    c.create_pending(&long).await.unwrap();
    let deadlines: Vec<i64> = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT abandon_at - created_at FROM {} ORDER BY id",
        c.table()
    )))
    .fetch_all(&pg.pool)
    .await
    .unwrap();
    assert!((1..=2).contains(&deadlines[0]), "{deadlines:?}");
    assert!((3_600..=3_601).contains(&deadlines[1]), "{deadlines:?}");
    pg.exec(
        &c,
        "UPDATE {f} SET abandon_at = abandon_at - 5, created_at = created_at - 5",
    )
    .await;
    assert_eq!(c.fail_abandoned_uploads(10).await.unwrap(), 1);
    assert_eq!(pg.row(&c, &fid(1)).await.unwrap().0, "failed");
    assert_eq!(pg.row(&c, &fid(2)).await.unwrap().0, "pending");
}

#[tokio::test]
async fn an_undecodable_cleanup_row_is_skipped() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    deletion_pending(&c, 3).await;
    pg.exec(
        &c,
        &format!(
            "UPDATE {{f}} SET owner_issuer = '', owner_subject = E'bad\\nsubject' WHERE id = '{}'",
            fid(1)
        ),
    )
    .await;
    let claims = c.claim_cleanup(LONG, 10).await.unwrap();
    let claimed: HashSet<FileId> = claims.iter().map(|claim| claim.id.clone()).collect();
    assert_eq!(claimed, HashSet::from([fid(0), fid(2)]));
    for claim in &claims {
        assert!(c.complete_cleanup(claim).await.unwrap());
    }
    assert_eq!(pg.row(&c, &fid(1)).await.unwrap().0, "deletion_pending");
    pg.exec(&c, "UPDATE {f} SET lease_until = 1").await;
    assert!(
        c.claim_cleanup(LONG, 10).await.unwrap().is_empty(),
        "the corrupt row is skipped again"
    );
}

#[tokio::test]
async fn runtime_errors_never_carry_the_database_password() {
    const PASSWORD: &str = "zq-hunter2-pw";
    let pg = Postgres::start().await;
    sqlx::query(AssertSqlSafe(format!(
        "CREATE ROLE app LOGIN SUPERUSER PASSWORD '{PASSWORD}'"
    )))
    .execute(&pg.pool)
    .await
    .unwrap();
    let url = pg
        .url
        .replace("postgres:postgres@", &format!("app:{PASSWORD}@"));
    let db = PostgresSettings {
        ssl_mode: SslMode::Disable,
        ..PostgresSettings::new(Secret::new(url.clone()))
    }
    .connect()
    .await
    .unwrap();
    let table = pg.migrated("redact").await.files;
    let c = PostgresFileCatalog::new(db.clone(), table, LIMIT, &test_store())
        .await
        .unwrap();
    pg.exec(
        &c,
        &format!(
            "CREATE FUNCTION {{f}}_leak() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             RAISE EXCEPTION 'cannot reach {url} with password {PASSWORD}'; END $$; \
             CREATE TRIGGER leak BEFORE INSERT ON {{f}} FOR EACH ROW EXECUTE FUNCTION {{f}}_leak()"
        ),
    )
    .await;
    let a = owner("t1", "alice");
    let leaked = c
        .create_pending(&new_file(&fid(1), &a, 1))
        .await
        .unwrap_err();
    let rendered = format!("{leaked} {leaked:?}");
    let CatalogError::Backend(backend) = &leaked else {
        panic!("expected a backend error, got {leaked:?}");
    };
    let detail = backend.to_string();
    assert!(detail.contains("cannot reach"), "{detail}");
    for text in [rendered, detail] {
        assert!(!text.contains(PASSWORD), "{text}");
        assert!(!text.contains(&url), "{text}");
    }
    pg.exec(&c, "DROP TABLE {f}").await;
    let dropped = c.get_ready(&a, &fid(1)).await.unwrap_err();
    db.close().await;
    let closed = c.get_ready(&a, &fid(1)).await.unwrap_err();
    for error in [dropped, closed] {
        let CatalogError::Backend(backend) = &error else {
            panic!("expected a backend error, got {error:?}");
        };
        let text = format!("{error} {error:?} {backend}");
        assert!(!text.contains(PASSWORD), "{text}");
    }
}

/// Seed a mixed-state table large enough for the planner to prefer indexes.
async fn seed_indexed_table(pg: &Postgres, c: &PostgresFileCatalog) {
    pg.exec(
        c,
        "INSERT INTO {f} (id, tenant_id, owner_issuer, owner_subject, storage_key, filename, \
                          purpose, state, bytes, created_at, expires_at, abandon_at) \
         SELECT 'file-' || lpad(to_hex(n), 32, '0'), 'tenant' || (n % 100), 'i', 's', 'k' || n, 'f', \
                CASE WHEN n % 3 = 0 THEN 'batch' ELSE 'user_data' END, \
                CASE WHEN n % 50 = 0 THEN 'pending' WHEN n % 40 = 1 THEN 'failed' \
                     WHEN n % 40 = 2 THEN 'deletion_pending' ELSE 'ready' END, \
                1, n, CASE WHEN n % 10 = 0 THEN n END, n + 900 \
         FROM generate_series(1, 5000) n",
    )
    .await;
    pg.exec(c, "ANALYZE {f}").await;
}

/// The plan for `sql` with sequential scans, bitmap scans and sorts
/// discouraged, so a missing index shows up as a plan without it.
async fn explain(pg: &Postgres, c: &PostgresFileCatalog, sql: &str) -> String {
    let mut tx = pg.pool.begin().await.unwrap();
    sqlx::raw_sql(
        "SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off; SET LOCAL enable_sort = off",
    )
    .execute(&mut *tx)
    .await
    .unwrap();
    let plan: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "EXPLAIN {}",
        sql.replace("{f}", c.table().as_str())
    )))
    .fetch_all(&mut *tx)
    .await
    .unwrap();
    tx.rollback().await.unwrap();
    plan.join("\n")
}

/// Assert the plan scans the index with `suffix` and, if `sorted`, needs no sort.
fn assert_uses(plan: &str, c: &PostgresFileCatalog, suffix: &str, sorted: bool) {
    assert!(plan.contains(&c.table().derived(suffix)), "plan:\n{plan}");
    assert!(!plan.contains("Seq Scan"), "plan:\n{plan}");
    assert!(!sorted || !plan.contains("Sort"), "plan:\n{plan}");
}

/// The plan of the production paging statement, prepared with the parameter
/// types `list_ready` binds. `generic` forces the generic plan.
async fn explain_page(
    pg: &Postgres,
    c: &PostgresFileCatalog,
    query: &FileListQuery,
    cursor_at: Option<i64>,
    generic: bool,
) -> String {
    let sql = c.list_statement(query);
    let mut types = vec!["text"];
    let mut args = vec!["'tenant7'".to_owned()];
    if let Some(purpose) = &query.purpose {
        types.push("text");
        args.push(format!("'{purpose}'"));
    }
    if let (Some(after), Some(at)) = (&query.after, cursor_at) {
        types.extend(["bigint", "text"]);
        args.extend([at.to_string(), format!("'{after}'")]);
    }
    types.push("bigint");
    args.push((query.limit + 1).to_string());
    let mode = if generic {
        "force_generic_plan"
    } else {
        "force_custom_plan"
    };
    let mut tx = pg.pool.begin().await.unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off; SET LOCAL enable_sort = off; \
         SET LOCAL plan_cache_mode = {mode}; PREPARE page({}) AS {sql}",
        types.join(", ")
    )))
    .execute(&mut *tx)
    .await
    .unwrap();
    let plan: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "EXPLAIN EXECUTE page({})",
        args.join(", ")
    )))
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

#[tokio::test]
async fn statements_use_their_indexes() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    seed_indexed_table(&pg, &c).await;

    let plan = explain(
        &pg,
        &c,
        &format!(
            "DELETE FROM {} WHERE tenant_id = 'tenant7' RETURNING bytes",
            usage_table(c.table())
        ),
    )
    .await;
    assert_uses(&plan, &c, "_usage_idx", false);

    for order in [SortOrder::Asc, SortOrder::Desc] {
        for purpose in [None, Some("batch")] {
            for (after, generic) in [
                (None, false),
                (Some(fid(4007)), false),
                (Some(fid(4007)), true),
            ] {
                let q = FileListQuery {
                    purpose: purpose.map(str::to_owned),
                    limit: 10,
                    order,
                    after: after.clone(),
                };
                let plan = explain_page(&pg, &c, &q, after.as_ref().map(|_| 4000), generic).await;
                assert_uses(&plan, &c, "_list_idx", true);
                if after.is_some() {
                    let cmp = if order == SortOrder::Asc { ">" } else { "<" };
                    let index_cond = plan
                        .lines()
                        .find(|line| line.contains("Index Cond"))
                        .unwrap_or_default();
                    assert!(
                        index_cond.contains(&format!("ROW(created_at, id) {cmp} ROW(")),
                        "the cursor must bound the index scan:\n{plan}"
                    );
                }
            }
        }
    }

    let plan = explain(
        &pg,
        &c,
        "SELECT id FROM {f} WHERE state = 'ready' AND expires_at <= 100 LIMIT 100 FOR UPDATE SKIP LOCKED",
    )
    .await;
    assert_uses(&plan, &c, "_expiry_idx", false);
    let plan = explain(
        &pg,
        &c,
        "SELECT id FROM {f} WHERE state = 'pending' AND abandon_at <= 1000 LIMIT 100 FOR UPDATE SKIP LOCKED",
    )
    .await;
    assert_uses(&plan, &c, "_pending_idx", false);
    let plan = explain(
        &pg,
        &c,
        "SELECT id FROM {f} WHERE state IN ('failed', 'deletion_pending') \
         AND lease_until <= extract(epoch FROM now())::bigint + 1 \
         ORDER BY lease_until LIMIT 100 FOR UPDATE SKIP LOCKED",
    )
    .await;
    assert_uses(&plan, &c, "_lease_idx", true);
}

/// Open a catalog bound to `store` on the files table `files`.
async fn open(
    pg: &Postgres,
    files: &TableName,
    store: &StoreIdentity,
) -> Result<(), FileCatalogInitError> {
    PostgresFileCatalog::new(pg.db.clone(), files.clone(), 1 << 20, store)
        .await
        .map(|_| ())
}

fn assert_store_mismatch(
    result: Result<(), FileCatalogInitError>,
    bound: &StoreIdentity,
    configured: &StoreIdentity,
) {
    let Err(error) = result else {
        panic!("a different store must be refused");
    };
    let FileCatalogInitError::StoreMismatch {
        bound: got_bound,
        configured: got_configured,
    } = &error
    else {
        panic!("expected StoreMismatch, got {error:?}");
    };
    assert_eq!((got_bound, got_configured), (bound, configured));
    let message = error.to_string();
    assert!(message.contains(bound.as_str()), "{message}");
    assert!(message.contains(configured.as_str()), "{message}");
}

#[tokio::test]
async fn the_catalog_is_bound_to_its_first_store() {
    let pg = Postgres::start().await;
    let first = StoreIdentity::s3("files-a");
    let files = pg.migrated("bound").await.files;
    open(&pg, &files, &first).await.unwrap();
    open(&pg, &files, &first).await.unwrap();
    let other_bucket = StoreIdentity::s3("files-b");
    assert_store_mismatch(
        open(&pg, &files, &other_bucket).await,
        &first,
        &other_bucket,
    );
    let gcs = StoreIdentity::gcs("files-a");
    assert_store_mismatch(open(&pg, &files, &gcs).await, &first, &gcs);
    let bound: Vec<String> = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT store_id FROM {}",
        store_binding_table(&files)
    )))
    .fetch_all(&pg.pool)
    .await
    .unwrap();
    assert_eq!(bound, [first.as_str()], "a refused store changes nothing");
    let other = pg.migrated("other").await.files;
    open(&pg, &other, &other_bucket).await.unwrap();
}

#[tokio::test]
async fn a_local_catalog_is_bound_to_its_canonical_root() {
    let pg = Postgres::start().await;
    let (a, b) = (TempDir::new(), TempDir::new());
    let hour = Duration::from_secs(3_600);
    let root_a = ObjectStoreFileStore::local(a.path(), hour).unwrap();
    std::fs::create_dir_all(a.path().join("sub")).unwrap();
    let root_a_again = ObjectStoreFileStore::local(&a.path().join("sub").join(".."), hour).unwrap();
    let root_b = ObjectStoreFileStore::local(b.path(), hour).unwrap();
    let files = pg.migrated("local").await.files;
    open(&pg, &files, root_a.identity()).await.unwrap();
    open(&pg, &files, root_a_again.identity()).await.unwrap();
    assert_store_mismatch(
        open(&pg, &files, root_b.identity()).await,
        root_a.identity(),
        root_b.identity(),
    );
}

#[tokio::test]
async fn a_catalog_on_an_unmigrated_table_fails_to_open() {
    let pg = Postgres::start().await;
    let files = files_table(&pg.table_name("unmigrated")).unwrap();
    assert!(matches!(
        open(&pg, &files, &test_store()).await,
        Err(FileCatalogInitError::Binding(_))
    ));
}

#[tokio::test]
async fn catalogs_opened_together_agree_on_the_store() {
    let pg = Postgres::start().await;
    let first = StoreIdentity::s3("files-a");
    let other = StoreIdentity::s3("files-b");
    for (name, store) in [("same", &first), ("different", &other)] {
        let files = pg.migrated(name).await.files;
        let mut winner = pg.pool.begin().await.unwrap();
        sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO {} (store_id) VALUES ($1)",
            store_binding_table(&files)
        )))
        .bind(first.as_str())
        .execute(&mut *winner)
        .await
        .unwrap();
        let (result, ()) = tokio::join!(open(&pg, &files, store), async {
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let blocked: bool = sqlx::query_scalar(
                        "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
                         WHERE datname = current_database() AND wait_event_type = 'Lock')",
                    )
                    .fetch_one(&pg.pool)
                    .await
                    .unwrap();
                    if blocked {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            winner.commit().await.unwrap();
        });
        if store == &first {
            result.unwrap();
        } else {
            assert_store_mismatch(result, &first, store);
        }
    }
}
