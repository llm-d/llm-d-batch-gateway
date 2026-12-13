//! The default Files service over the Postgres catalog and a local
//! filesystem or S3 byte store: uploads, limits, downloads, deletes, expiry,
//! worker-created files and the reaper.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test helpers outside #[test] functions fail loudly"
)]

mod common;

use std::{sync::Arc, time::Duration};

use batch_gateway_core::{
    files::{
        catalog::FileCatalog as _,
        contracts::{FilePurpose, UploadPurpose},
        model::{FileId, FileInfo, FileListQuery, FileUploadMetadata},
        service::{
            FileReaper as _, FileService as _, FileServiceError, FileUploadSession, NewFileContent,
            ReapReport,
            default::{DefaultFileService, FileServiceConfig},
        },
        store::{FileStore, FileStoreError, object_store_adapter::ObjectStoreFileStore},
    },
    ids::OpensslRandom,
    owner::StateOwner,
    pagination::SortOrder,
};
use batch_gateway_postgres::files::{PostgresFileCatalog, QUOTA_LOCK_SQL};
use bytes::Bytes;
use common::{Postgres, TempDir, owner, seaweedfs};
use futures::{
    SinkExt as _, StreamExt as _, TryStreamExt as _, channel::mpsc, future::join_all, stream,
};

/// Client uploads abandon after a minute; system writes keep the default
/// hour.
fn config(max_file_bytes: u64) -> FileServiceConfig {
    FileServiceConfig {
        max_file_bytes,
        upload_timeout: Duration::from_secs(30),
        reconciliation_timeout: Duration::from_secs(5),
        abandon_after: Duration::from_secs(60),
        cleanup_lease: Duration::from_secs(60),
        reap_batch_size: 100,
        ..FileServiceConfig::default()
    }
}

/// A service, its catalog and its byte store.
struct Harness {
    pg: Postgres,
    catalog: PostgresFileCatalog,
    dir: TempDir,
    store: ObjectStoreFileStore,
    service: Arc<DefaultFileService<PostgresFileCatalog, ObjectStoreFileStore>>,
}

impl Harness {
    /// A service over a local filesystem store in a fresh directory.
    async fn new(tenant_limit: u64, config: FileServiceConfig) -> Self {
        let dir = TempDir::new();
        let store = ObjectStoreFileStore::local(dir.path(), Duration::from_secs(3_600)).unwrap();
        Self::with_store(tenant_limit, config, dir, store).await
    }

    /// A service over `store`, with a catalog bound to it.
    async fn with_store(
        tenant_limit: u64,
        config: FileServiceConfig,
        dir: TempDir,
        store: ObjectStoreFileStore,
    ) -> Self {
        let pg = Postgres::start().await;
        let catalog = pg.catalog_for(tenant_limit, store.identity()).await;
        let service = Arc::new(
            DefaultFileService::new(catalog.clone(), store.clone(), OpensslRandom, config).unwrap(),
        );
        Self {
            pg,
            catalog,
            dir,
            store,
            service,
        }
    }

    async fn upload(
        &self,
        owner: &StateOwner,
        chunks: &[&[u8]],
        purpose: UploadPurpose,
        expires_after: Option<Duration>,
    ) -> Result<FileInfo, FileServiceError> {
        let mut session = self
            .service
            .begin_upload(owner, "input.jsonl".to_owned(), None)
            .await?;
        for chunk in chunks {
            session.write_chunk(Bytes::copy_from_slice(chunk)).await?;
        }
        session
            .finish(FileUploadMetadata {
                purpose,
                expires_after,
            })
            .await
    }

    async fn download(&self, owner: &StateOwner, id: &FileId) -> Result<Vec<u8>, FileServiceError> {
        let download = self.service.content(owner, id).await?;
        let chunks: Vec<Bytes> = download.content.try_collect().await?;
        Ok(chunks.concat())
    }

    async fn storage_key(&self, owner: &StateOwner, id: &FileId) -> String {
        self.catalog
            .get_ready(owner, id)
            .await
            .unwrap()
            .unwrap()
            .storage_key
    }

    async fn state(&self, id: &FileId) -> Option<String> {
        self.pg.row(&self.catalog, id).await.map(|(state, _)| state)
    }
}

fn list_query() -> FileListQuery {
    FileListQuery {
        purpose: None,
        limit: 100,
        order: SortOrder::Asc,
        after: None,
    }
}

#[cfg(feature = "failpoints")]
#[tokio::test]
async fn failpoint_after_publish_recovers_bytes_and_quota() {
    use batch_gateway_core::failpoints::Failpoints;
    for crash in [false, true] {
        let mut h = Harness::new(100, config(100)).await;
        let alice = owner("t1", "alice");
        let mut points = Failpoints::default();
        let mut gate = points.pause("files/after-publish");
        h.service = Arc::new(h.service.as_ref().clone().with_failpoints(points));
        let service = Arc::clone(&h.service);
        let writer_owner = alice.clone();
        let task = tokio::spawn(async move {
            let mut upload = service
                .begin_upload(&writer_owner, "input.jsonl".to_owned(), None)
                .await
                .unwrap();
            upload
                .write_chunk(Bytes::from_static(b"published"))
                .await
                .unwrap();
            upload
                .finish(FileUploadMetadata {
                    purpose: UploadPurpose::Batch,
                    expires_after: None,
                })
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), gate.reached())
            .await
            .unwrap()
            .unwrap();
        let (id, state) = only_unfinished(&h).await;
        assert_eq!(state, "pending");
        assert_eq!(h.dir.files().len(), 1, "bytes really were published");
        assert_eq!(h.pg.usage(&h.catalog, "t1").await, 100);
        assert!(matches!(
            h.service.retrieve(&alice, &id).await,
            Err(FileServiceError::NotFound)
        ));
        if crash {
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
            drop(gate);
            assert_eq!(h.state(&id).await.as_deref(), Some("pending"));
        } else {
            gate.fail();
            assert!(task.await.unwrap().is_err());
        }
        // A fresh service represents restart; only durable catalog/store state survives.
        h.service = Arc::new(
            DefaultFileService::new(
                h.catalog.clone(),
                h.store.clone(),
                OpensslRandom,
                config(100),
            )
            .unwrap(),
        );
        h.pg.exec(&h.catalog, "UPDATE {f} SET abandon_at = abandon_at - 3600")
            .await;
        h.service.reap_once().await.unwrap();
        assert!(h.state(&id).await.is_none());
        assert!(h.dir.files().is_empty());
        assert_eq!(h.pg.usage(&h.catalog, "t1").await, 0);
        let info = h
            .upload(&alice, &[&[1_u8; 100]], UploadPurpose::Batch, None)
            .await
            .unwrap();
        assert_eq!(info.bytes, 100, "reclaimed quota is usable again");
    }
}

/// The only pending or failed row of the table, for uploads whose ID the
/// caller never learns.
async fn only_unfinished(h: &Harness) -> (FileId, String) {
    let rows: Vec<(String, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT id, state FROM {} WHERE state IN ('pending', 'failed')",
        h.catalog.table()
    )))
    .fetch_all(&h.pg.pool)
    .await
    .unwrap();
    let [(id, state)] = rows.as_slice() else {
        panic!("expected one unfinished row, got {rows:?}");
    };
    (id.parse().unwrap(), state.clone())
}

#[tokio::test]
async fn upload_retrieve_list_and_download_round_trip() {
    let h = Harness::new(1 << 20, config(1 << 20)).await;
    let alice = owner("t1", "alice");
    let chunks: [&[u8]; 3] = [b"{\"custom_id\":\"1\"}\n", b"", b"{\"custom_id\":\"2\"}\n"];
    let info = h
        .upload(&alice, &chunks, UploadPurpose::Batch, None)
        .await
        .unwrap();
    assert!(info.id.as_str().starts_with("file-"));
    assert_eq!(info.bytes, 36);
    assert_eq!(info.filename, "input.jsonl");
    assert_eq!(info.purpose, FilePurpose::Batch);
    assert_eq!(
        info.expires_at, None,
        "the service applies no default; the API layer does"
    );

    assert_eq!(h.service.retrieve(&alice, &info.id).await.unwrap(), info);
    let bob = owner("t1", "bob");
    assert_eq!(h.service.retrieve(&bob, &info.id).await.unwrap(), info);
    assert_eq!(
        h.service.list(&alice, &list_query()).await.unwrap().data,
        std::slice::from_ref(&info)
    );
    assert_eq!(h.download(&bob, &info.id).await.unwrap(), chunks.concat());
    let download = h.service.content(&alice, &info.id).await.unwrap();
    assert_eq!(download.info, info);

    let key = h.storage_key(&alice, &info.id).await;
    assert_eq!(
        key,
        format!(
            "t-628b49d96dcde97a430dd4f597705899e09a968f793491e4b704cae33a40d/{}.jsonl",
            info.id
        ),
        "the Go layout: the tenant's SHA-256 folder, then the file ID and extension"
    );
    assert_eq!(h.dir.files(), [key]);
    assert_eq!(h.pg.usage(&h.catalog, "t1").await, 36);

    let info = h
        .upload(
            &alice,
            &[b"x"],
            UploadPurpose::UserData,
            Some(Duration::from_secs(3_600)),
        )
        .await
        .unwrap();
    assert_eq!(info.expires_at, Some(info.created_at + 3_600));
    let ninety_days = 90 * 86_400;
    let info = h
        .upload(
            &alice,
            &[b"x"],
            UploadPurpose::Batch,
            Some(Duration::from_secs(ninety_days)),
        )
        .await
        .unwrap();
    assert_eq!(
        info.expires_at,
        Some(info.created_at + i64::try_from(ninety_days).unwrap()),
        "lifetimes past thirty days are kept"
    );
}

#[tokio::test]
async fn other_tenants_see_nothing() {
    let h = Harness::new(1 << 20, config(1 << 20)).await;
    let info = h
        .upload(
            &owner("t1", "alice"),
            &[b"secret"],
            UploadPurpose::UserData,
            None,
        )
        .await
        .unwrap();
    let mallory = owner("t2", "alice");
    assert!(matches!(
        h.service.retrieve(&mallory, &info.id).await,
        Err(FileServiceError::NotFound)
    ));
    assert!(matches!(
        h.service.content(&mallory, &info.id).await,
        Err(FileServiceError::NotFound)
    ));
    assert!(matches!(
        h.service.delete(&mallory, &info.id).await,
        Err(FileServiceError::NotFound)
    ));
    assert!(
        h.service
            .list(&mallory, &list_query())
            .await
            .unwrap()
            .data
            .is_empty()
    );
    assert!(
        h.service
            .retrieve(&owner("t1", "x"), &info.id)
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn a_file_over_the_size_limit_is_rejected_and_cleaned() {
    let h = Harness::new(1 << 20, config(16)).await;
    let alice = owner("t1", "alice");
    let mut session = h
        .service
        .begin_upload(&alice, "big.jsonl".to_owned(), Some(1 << 30))
        .await
        .unwrap();
    session
        .write_chunk(Bytes::from_static(b"0123456789"))
        .await
        .unwrap();
    assert!(matches!(
        session.write_chunk(Bytes::from_static(b"0123456")).await,
        Err(FileServiceError::UploadTooLarge)
    ));
    assert!(matches!(
        session.write_chunk(Bytes::from_static(b"x")).await,
        Err(FileServiceError::SessionClosed)
    ));
    assert!(matches!(
        session
            .finish(FileUploadMetadata {
                purpose: UploadPurpose::Batch,
                expires_after: None,
            })
            .await,
        Err(FileServiceError::SessionClosed)
    ));
    let (id, state) = only_unfinished(&h).await;
    assert_eq!(state, "failed");
    assert_eq!(
        h.pg.usage(&h.catalog, "t1").await,
        16,
        "the clamped reservation stays charged"
    );
    assert!(
        h.service
            .list(&alice, &list_query())
            .await
            .unwrap()
            .data
            .is_empty()
    );

    let report = h.service.reap_once().await.unwrap();
    assert_eq!((report.claimed, report.purged), (1, 1));
    assert!(h.state(&id).await.is_none());
    assert_eq!(h.pg.usage(&h.catalog, "t1").await, 0);
    assert!(
        h.dir.files().is_empty(),
        "no bytes left behind: {:?}",
        h.dir.files()
    );

    let exact = h
        .upload(&alice, &[b"0123456789abcdef"], UploadPurpose::Batch, None)
        .await
        .unwrap();
    assert_eq!(exact.bytes, 16, "a file of exactly the limit is accepted");
}

#[tokio::test]
async fn a_size_hint_below_the_body_is_enforced() {
    let h = Harness::new(1 << 20, config(1 << 20)).await;
    let mut session = h
        .service
        .begin_upload(&owner("t1", "alice"), "f".to_owned(), Some(4))
        .await
        .unwrap();
    assert!(matches!(
        session.write_chunk(Bytes::from_static(b"12345")).await,
        Err(FileServiceError::UploadTooLarge)
    ));
    assert_eq!(only_unfinished(&h).await.1, "failed");
}

#[tokio::test]
async fn quota_is_enforced_at_reservation_and_while_writing() {
    let h = Harness::new(10, config(100)).await;
    let alice = owner("t1", "alice");
    let mut session = h
        .service
        .begin_upload(&alice, "f".to_owned(), None)
        .await
        .unwrap();
    session
        .write_chunk(Bytes::from_static(b"0123456789"))
        .await
        .unwrap();
    assert!(matches!(
        session.write_chunk(Bytes::from_static(b"x")).await,
        Err(FileServiceError::QuotaExceeded)
    ));
    assert!(matches!(
        h.upload(&alice, &[b"x"], UploadPurpose::Batch, None).await,
        Err(FileServiceError::QuotaExceeded)
    ));
    assert!(
        h.upload(&owner("t2", "bob"), &[b"x"], UploadPurpose::Batch, None)
            .await
            .is_ok(),
        "quota is per tenant"
    );
    h.service.reap_once().await.unwrap();
    let info = h
        .upload(&alice, &[b"0123456789"], UploadPurpose::Batch, None)
        .await
        .unwrap();
    assert_eq!(info.bytes, 10, "the reaper released the failed reservation");
    assert_eq!(h.pg.usage(&h.catalog, "t1").await, 10);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_uploads_of_one_tenant_never_commit_past_the_quota() {
    let h = Arc::new(Harness::new(1_000, config(100)).await);
    let mut uploads = tokio::task::JoinSet::new();
    for n in 0..64 {
        let h = Arc::clone(&h);
        uploads.spawn(async move {
            let alice = owner("t1", &format!("subject-{}", n % 4));
            h.upload(&alice, &[&[7_u8; 100]], UploadPurpose::Batch, None)
                .await
        });
    }
    let (mut accepted, mut rejected) = (0, 0);
    while let Some(outcome) = uploads.join_next().await {
        match outcome.unwrap() {
            Ok(info) => {
                assert_eq!(info.bytes, 100);
                accepted += 1;
            }
            Err(FileServiceError::QuotaExceeded) => rejected += 1,
            Err(other) => panic!("an upload over the quota failed with {other:?}"),
        }
    }
    assert_eq!((accepted, rejected), (10, 54));
    let committed: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT coalesce(sum(bytes), 0)::bigint FROM {} WHERE tenant_id = 't1' AND state = 'ready'",
        h.catalog.table()
    )))
    .fetch_one(&h.pg.pool)
    .await
    .unwrap();
    assert_eq!(committed, 1_000);
    h.pg.assert_within_quota(&h.catalog, 1_000).await;
    h.service.reap_once().await.unwrap();
    assert_eq!(h.pg.usage(&h.catalog, "t1").await, 1_000);
    assert_eq!(h.dir.files().len(), 10, "rejected uploads leave no bytes");
}

#[tokio::test]
async fn an_abandoned_reservation_is_reclaimed_for_the_next_upload() {
    let h = Harness::new(100, config(100)).await;
    let alice = owner("t1", "alice");
    let mut session = h
        .service
        .begin_upload(&alice, "f".to_owned(), None)
        .await
        .unwrap();
    session
        .write_chunk(Bytes::from_static(b"partial"))
        .await
        .unwrap();
    drop(session);
    assert!(matches!(
        h.upload(&alice, &[b"x"], UploadPurpose::Batch, None).await,
        Err(FileServiceError::QuotaExceeded)
    ));
    h.service.reap_once().await.unwrap();
    let (id, state) = only_unfinished(&h).await;
    assert_eq!(
        state, "pending",
        "the abandoned upload holds its reservation"
    );
    h.pg.exec(&h.catalog, "UPDATE {f} SET abandon_at = abandon_at - 3600")
        .await;
    let report = h.service.reap_once().await.unwrap();
    assert_eq!((report.abandoned, report.purged), (1, 1));
    assert!(h.state(&id).await.is_none());
    let info = h
        .upload(&alice, &[&[1_u8; 100]], UploadPurpose::Batch, None)
        .await
        .unwrap();
    assert_eq!(
        info.bytes, 100,
        "the reclaimed reservation is reserved again"
    );
    h.pg.assert_within_quota(&h.catalog, 100).await;
}

#[tokio::test]
async fn abort_hides_the_upload_and_the_reaper_purges_it() {
    let h = Harness::new(1 << 20, config(1 << 20)).await;
    let alice = owner("t1", "alice");
    let mut session = h
        .service
        .begin_upload(&alice, "f".to_owned(), None)
        .await
        .unwrap();
    session
        .write_chunk(Bytes::from(vec![7_u8; 4096]))
        .await
        .unwrap();
    session.abort().await.unwrap();
    let (id, state) = only_unfinished(&h).await;
    assert_eq!(state, "failed");
    assert!(matches!(
        h.service.retrieve(&alice, &id).await,
        Err(FileServiceError::NotFound)
    ));
    assert!(
        h.service
            .list(&alice, &list_query())
            .await
            .unwrap()
            .data
            .is_empty()
    );
    let report = h.service.reap_once().await.unwrap();
    assert_eq!(report.purged, 1);
    assert!(h.state(&id).await.is_none());
    assert!(h.dir.files().is_empty(), "{:?}", h.dir.files());
}

#[tokio::test]
async fn delete_hides_immediately_and_the_reaper_removes_bytes_and_row() {
    let h = Harness::new(1 << 20, config(1 << 20)).await;
    let alice = owner("t1", "alice");
    let info = h
        .upload(&alice, &[b"hello"], UploadPurpose::UserData, None)
        .await
        .unwrap();
    let key = h.storage_key(&alice, &info.id).await;
    h.service
        .delete(&owner("t1", "bob"), &info.id)
        .await
        .unwrap();
    for result in [
        h.service.retrieve(&alice, &info.id).await.map(|_| ()),
        h.service.content(&alice, &info.id).await.map(|_| ()),
        h.service.delete(&alice, &info.id).await,
    ] {
        assert!(
            matches!(result, Err(FileServiceError::NotFound)),
            "{result:?}"
        );
    }
    assert!(
        h.service
            .list(&alice, &list_query())
            .await
            .unwrap()
            .data
            .is_empty()
    );
    assert_eq!(h.dir.files(), [key], "bytes stay until the reaper runs");
    assert_eq!(h.pg.usage(&h.catalog, "t1").await, 5);

    let report = h.service.reap_once().await.unwrap();
    assert_eq!(
        report,
        ReapReport {
            claimed: 1,
            purged: 1,
            ..ReapReport::default()
        }
    );
    assert!(h.dir.files().is_empty());
    assert!(h.state(&info.id).await.is_none());
    assert_eq!(h.pg.usage(&h.catalog, "t1").await, 0);
    assert_eq!(h.service.reap_once().await.unwrap(), ReapReport::default());
}

#[tokio::test]
async fn expired_files_stay_visible_until_reaped() {
    let h = Harness::new(1 << 20, config(1 << 20)).await;
    let alice = owner("t1", "alice");
    let info = h
        .upload(&alice, &[b"old"], UploadPurpose::Batch, None)
        .await
        .unwrap();
    let keep = h
        .upload(&alice, &[b"new"], UploadPurpose::Batch, None)
        .await
        .unwrap();
    h.pg.exec(
        &h.catalog,
        &format!("UPDATE {{f}} SET expires_at = 1 WHERE id = '{}'", info.id),
    )
    .await;
    let expired = h.service.retrieve(&alice, &info.id).await.unwrap();
    assert_eq!(expired.expires_at, Some(1));
    assert_eq!(h.download(&alice, &info.id).await.unwrap(), b"old");
    assert_eq!(
        h.service
            .list(&alice, &list_query())
            .await
            .unwrap()
            .data
            .len(),
        2,
        "an expired file is listed until the reaper marks it"
    );

    let report = h.service.reap_once().await.unwrap();
    assert_eq!((report.expired, report.claimed, report.purged), (1, 1, 1));
    assert!(h.state(&info.id).await.is_none());
    assert!(matches!(
        h.service.retrieve(&alice, &info.id).await,
        Err(FileServiceError::NotFound)
    ));
    assert_eq!(
        h.service.list(&alice, &list_query()).await.unwrap().data,
        std::slice::from_ref(&keep)
    );
    assert_eq!(h.dir.files(), [h.storage_key(&alice, &keep.id).await]);
}

#[tokio::test]
async fn the_reaper_removes_staging_without_a_catalog_row() {
    let h = Harness::new(1 << 20, config(1 << 20)).await;
    let remnant = h.dir.path().join("orphan#1");
    std::fs::write(&remnant, b"interrupted write").unwrap();
    assert_eq!(h.service.reap_once().await.unwrap().staging_removed, 0);
    let file = std::fs::File::options().write(true).open(&remnant).unwrap();
    file.set_modified(std::time::SystemTime::now() - Duration::from_secs(7_200))
        .unwrap();
    drop(file);
    assert_eq!(h.service.reap_once().await.unwrap().staging_removed, 1);
    assert!(!remnant.exists());
    assert_eq!(h.service.reap_once().await.unwrap(), ReapReport::default());
}

#[tokio::test]
async fn the_reaper_fails_abandoned_uploads_and_purges_them() {
    let h = Harness::new(1 << 20, config(1 << 20)).await;
    let mut session = h
        .service
        .begin_upload(&owner("t1", "alice"), "f".to_owned(), None)
        .await
        .unwrap();
    session
        .write_chunk(Bytes::from_static(b"partial"))
        .await
        .unwrap();
    assert_eq!(
        h.service.reap_once().await.unwrap(),
        ReapReport::default(),
        "an active upload is left alone"
    );
    drop(session);
    let (id, state) = only_unfinished(&h).await;
    assert_eq!(state, "pending");
    let key: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT storage_key FROM {} WHERE id = $1",
        h.catalog.table()
    )))
    .bind(id.as_str())
    .fetch_one(&h.pg.pool)
    .await
    .unwrap();
    let mut writer = h.store.begin_write(&key, 64).await.unwrap();
    writer
        .write_chunk(Bytes::from_static(b"published"))
        .await
        .unwrap();
    writer.finish().await.unwrap();
    assert_eq!(
        h.dir.files(),
        [key],
        "the crashed upload published its bytes"
    );
    h.pg.exec(&h.catalog, "UPDATE {f} SET abandon_at = abandon_at - 3600")
        .await;
    let report = h.service.reap_once().await.unwrap();
    assert_eq!((report.abandoned, report.claimed, report.purged), (1, 1, 1));
    assert!(h.state(&id).await.is_none());
    assert_eq!(h.pg.usage(&h.catalog, "t1").await, 0);
    assert!(h.dir.files().is_empty(), "{:?}", h.dir.files());
}

#[tokio::test]
async fn a_ready_file_without_bytes_is_a_server_error_and_still_reaped() {
    let h = Harness::new(1 << 20, config(1 << 20)).await;
    let alice = owner("t1", "alice");
    let info = h
        .upload(&alice, &[b"bytes"], UploadPurpose::UserData, None)
        .await
        .unwrap();
    let key = h.storage_key(&alice, &info.id).await;
    std::fs::remove_file(h.dir.path().join(&key)).unwrap();
    assert_eq!(h.service.retrieve(&alice, &info.id).await.unwrap(), info);
    let Err(error) = h.service.content(&alice, &info.id).await else {
        panic!("a ready file without bytes cannot be downloaded");
    };
    assert!(
        matches!(error, FileServiceError::Store(FileStoreError::NotFound)),
        "{error:?}"
    );
    let http = error.to_http_error(Some(info.id.as_str()));
    assert_eq!(http.status, 500);
    assert!(!format!("{http:?}").contains("input.jsonl"));
    h.service.delete(&alice, &info.id).await.unwrap();
    let report = h.service.reap_once().await.unwrap();
    assert_eq!((report.claimed, report.purged, report.deferred), (1, 1, 0));
    assert!(h.state(&info.id).await.is_none());
    assert_eq!(h.pg.usage(&h.catalog, "t1").await, 0);
}

#[tokio::test]
async fn create_file_stores_worker_output() {
    let h = Harness::new(1 << 20, config(1 << 20)).await;
    let alice = owner("t1", "alice");
    let lines: Vec<Result<Bytes, std::io::Error>> = (0..100)
        .map(|i| Ok(Bytes::from(format!("{{\"id\":\"batch_req_{i}\"}}\n"))))
        .collect();
    let expected: Vec<u8> = lines
        .iter()
        .flat_map(|line| line.as_ref().unwrap().to_vec())
        .collect();
    let info = h
        .service
        .create_file(
            &alice,
            NewFileContent {
                filename: "batch_output.jsonl".to_owned(),
                purpose: FilePurpose::BatchOutput,
                expires_after: None,
                size: None,
            },
            stream::iter(lines).boxed(),
        )
        .await
        .unwrap();
    assert_eq!(info.purpose, FilePurpose::BatchOutput);
    assert_eq!(info.filename, "batch_output.jsonl");
    assert_eq!(info.expires_at, None);
    assert_eq!(info.bytes, u64::try_from(expected.len()).unwrap());
    assert_eq!(h.download(&alice, &info.id).await.unwrap(), expected);
    let mut by_purpose = list_query();
    by_purpose.purpose = Some("batch_output".to_owned());
    assert_eq!(
        h.service.list(&alice, &by_purpose).await.unwrap().data,
        [info]
    );
}

#[tokio::test]
async fn create_file_fails_cleanly_on_a_stream_error_or_a_wrong_size() {
    let h = Harness::new(1 << 20, config(8)).await;
    let alice = owner("t1", "alice");
    let content = NewFileContent {
        filename: "errors.jsonl".to_owned(),
        purpose: FilePurpose::BatchOutput,
        expires_after: None,
        size: None,
    };
    let broken = stream::iter([
        Ok(Bytes::from_static(b"ok")),
        Err(std::io::Error::other("worker died")),
    ])
    .boxed();
    assert!(matches!(
        h.service.create_file(&alice, content.clone(), broken).await,
        Err(FileServiceError::Content(_))
    ));
    assert_eq!(only_unfinished(&h).await.1, "failed");
    h.service.reap_once().await.unwrap();

    let declared = NewFileContent {
        size: Some(4),
        ..content.clone()
    };
    let longer = stream::iter([Ok(Bytes::from_static(b"12345"))]).boxed();
    assert!(matches!(
        h.service
            .create_file(&alice, declared.clone(), longer)
            .await,
        Err(FileServiceError::Content(_))
    ));
    assert_eq!(only_unfinished(&h).await.1, "failed");
    h.service.reap_once().await.unwrap();
    let shorter = stream::iter([Ok(Bytes::from_static(b"123"))]).boxed();
    assert!(matches!(
        h.service
            .create_file(&alice, declared.clone(), shorter)
            .await,
        Err(FileServiceError::Content(_))
    ));
    assert_eq!(only_unfinished(&h).await.1, "failed");
    h.service.reap_once().await.unwrap();
    let exact = stream::iter([Ok(Bytes::from_static(b"1234"))]).boxed();
    let info = h
        .service
        .create_file(&alice, declared, exact)
        .await
        .unwrap();
    assert_eq!(info.bytes, 4);
    assert!(h.dir.files().len() == 1, "{:?}", h.dir.files());
}

#[tokio::test]
async fn filenames_are_validated_before_reserving() {
    let h = Harness::new(1 << 20, config(1 << 20)).await;
    for bad in ["", "a\0b"] {
        let result = h
            .service
            .begin_upload(&owner("t1", "alice"), bad.to_owned(), None)
            .await;
        assert!(
            matches!(&result, Err(FileServiceError::InvalidField(field)) if field.field == "file"),
            "{bad:?}"
        );
    }
    assert_eq!(h.pg.usage(&h.catalog, "t1").await, 0);
}

#[tokio::test]
async fn list_pages_through_the_service() {
    let h = Harness::new(1 << 20, config(1 << 20)).await;
    let alice = owner("t1", "alice");
    let mut uploaded = Vec::new();
    for _ in 0..5 {
        uploaded.push(
            h.upload(&alice, &[b"x"], UploadPurpose::UserData, None)
                .await
                .unwrap()
                .id,
        );
    }
    let mut seen = Vec::new();
    let mut query = list_query();
    query.limit = 2;
    loop {
        let page = h.service.list(&alice, &query).await.unwrap();
        seen.extend(page.data.iter().map(|info| info.id.clone()));
        if !page.has_more {
            break;
        }
        query.after = page.data.last().map(|info| info.id.clone());
    }
    let mut sorted = uploaded.clone();
    sorted.sort_by(|a, b| a.as_str().cmp(b.as_str()));
    assert_eq!(seen.len(), 5);
    let mut seen_sorted = seen.clone();
    seen_sorted.sort_by(|a, b| a.as_str().cmp(b.as_str()));
    assert_eq!(seen_sorted, sorted, "every file appears exactly once");

    query.after = Some("file-ffffffffffffffffffffffffffffffff".parse().unwrap());
    assert!(matches!(
        h.service.list(&alice, &query).await,
        Err(FileServiceError::CursorNotFound)
    ));
}

#[tokio::test]
async fn an_upload_past_its_deadline_times_out() {
    let h = Harness::new(
        1 << 20,
        FileServiceConfig {
            upload_timeout: Duration::from_secs(3),
            reconciliation_timeout: Duration::from_secs(5),
            ..config(1 << 20)
        },
    )
    .await;
    let alice = owner("t1", "alice");
    let mut session: Box<dyn FileUploadSession + '_> = h
        .service
        .begin_upload(&alice, "slow".to_owned(), None)
        .await
        .unwrap();
    session.write_chunk(Bytes::from_static(b"a")).await.unwrap();
    tokio::time::sleep(Duration::from_millis(3_500)).await;
    assert!(matches!(
        session.write_chunk(Bytes::from_static(b"b")).await,
        Err(FileServiceError::UploadTimedOut)
    ));
    assert_eq!(
        only_unfinished(&h).await.1,
        "failed",
        "cleanup runs on the reconciliation budget"
    );
}

fn output(size: Option<u64>) -> NewFileContent {
    NewFileContent {
        filename: "batch_output.jsonl".to_owned(),
        purpose: FilePurpose::BatchOutput,
        expires_after: None,
        size,
    }
}

fn chunks(total: usize, chunk: usize) -> Vec<Result<Bytes, std::io::Error>> {
    (0..total)
        .step_by(chunk)
        .map(|start| Ok(Bytes::from(vec![b'o'; chunk.min(total - start)])))
        .collect()
}

#[tokio::test]
async fn worker_output_ignores_the_file_size_cap() {
    let h = Harness::new(1 << 20, config(8)).await;
    let alice = owner("t1", "alice");
    for size in [None, Some(100)] {
        let info = h
            .service
            .create_file(&alice, output(size), stream::iter(chunks(100, 7)).boxed())
            .await
            .unwrap();
        assert_eq!(info.bytes, 100);
        assert_eq!(h.download(&alice, &info.id).await.unwrap(), vec![b'o'; 100]);
    }
    assert_eq!(h.pg.usage(&h.catalog, "t1").await, 200);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unenforced_quota_reserves_nothing_takes_no_lock_and_still_caps_files() {
    let unenforced = FileServiceConfig {
        enforce_tenant_quota: false,
        ..config(16)
    };
    let h = Harness::new(10, unenforced).await;
    let alice = owner("t1", "alice");
    let mut held = h.pg.pool.begin().await.unwrap();
    sqlx::query(QUOTA_LOCK_SQL)
        .bind(h.catalog.table().as_str())
        .bind("t1")
        .execute(&mut *held)
        .await
        .unwrap();
    let mut session = tokio::time::timeout(
        Duration::from_secs(5),
        h.service.begin_upload(&alice, "big.jsonl".to_owned(), None),
    )
    .await
    .expect("an upload without quota must not wait on the tenant lock")
    .unwrap();
    session
        .write_chunk(Bytes::from(vec![b'a'; 12]))
        .await
        .unwrap();
    assert_eq!(
        h.pg.usage(&h.catalog, "t1").await,
        0,
        "nothing is reserved while the upload runs"
    );
    let first = session
        .finish(FileUploadMetadata {
            purpose: UploadPurpose::Batch,
            expires_after: None,
        })
        .await
        .unwrap();
    assert_eq!(first.bytes, 12, "past the tenant limit of 10");
    let second = h
        .upload(&alice, &[&[b'b'; 16]], UploadPurpose::Batch, None)
        .await
        .unwrap();
    assert_eq!(
        h.download(&alice, &second.id).await.unwrap(),
        vec![b'b'; 16]
    );
    assert_eq!(
        h.pg.usage(&h.catalog, "t1").await,
        28,
        "completions still charge the usage ledger"
    );
    assert!(matches!(
        h.upload(&alice, &[&[b'c'; 17]], UploadPurpose::Batch, None)
            .await,
        Err(FileServiceError::UploadTooLarge)
    ));
    let mut hinted = h
        .service
        .begin_upload(&alice, "f".to_owned(), Some(4))
        .await
        .unwrap();
    assert!(matches!(
        hinted.write_chunk(Bytes::from_static(b"12345")).await,
        Err(FileServiceError::UploadTooLarge)
    ));
    held.rollback().await.unwrap();

    let enforced = DefaultFileService::new(
        h.catalog.clone(),
        h.store.clone(),
        OpensslRandom,
        config(16),
    )
    .unwrap();
    let mut over = enforced
        .begin_upload(&alice, "f".to_owned(), None)
        .await
        .unwrap();
    assert!(matches!(
        over.write_chunk(Bytes::from_static(b"x")).await,
        Err(FileServiceError::QuotaExceeded)
    ));
    h.service.delete(&alice, &first.id).await.unwrap();
    h.service.reap_once().await.unwrap();
    assert_eq!(h.pg.usage(&h.catalog, "t1").await, 16);
}

#[tokio::test]
async fn worker_output_may_pass_the_tenant_limit_and_then_blocks_uploads() {
    let h = Harness::new(10, config(10)).await;
    let alice = owner("t1", "alice");
    let info = h
        .service
        .create_file(&alice, output(None), stream::iter(chunks(50, 16)).boxed())
        .await
        .unwrap();
    assert_eq!(info.bytes, 50);
    assert_eq!(h.pg.usage(&h.catalog, "t1").await, 50);
    assert!(matches!(
        h.upload(&alice, &[b"x"], UploadPurpose::Batch, None).await,
        Err(FileServiceError::QuotaExceeded)
    ));
    let empty = h
        .upload(&alice, &[], UploadPurpose::Batch, None)
        .await
        .unwrap();
    assert_eq!(
        empty.bytes, 0,
        "a zero-byte upload fits a tenant over its limit"
    );
    assert!(
        h.upload(
            &owner("t2", "bob"),
            &[b"0123456789"],
            UploadPurpose::Batch,
            None
        )
        .await
        .is_ok(),
        "other tenants keep their quota"
    );
}

#[tokio::test]
async fn a_zero_byte_upload_fits_a_tenant_exactly_at_its_limit() {
    let h = Harness::new(10, config(10)).await;
    let alice = owner("t1", "alice");
    h.upload(&alice, &[b"0123456789"], UploadPurpose::Batch, None)
        .await
        .unwrap();
    let empty = h
        .upload(&alice, &[b""], UploadPurpose::UserData, None)
        .await
        .unwrap();
    assert_eq!(empty.bytes, 0);
    assert_eq!(h.download(&alice, &empty.id).await.unwrap(), b"");
    assert!(matches!(
        h.upload(&alice, &[b"x"], UploadPurpose::Batch, None).await,
        Err(FileServiceError::QuotaExceeded)
    ));
    assert_eq!(h.pg.usage(&h.catalog, "t1").await, 10);
}

/// Count the rows of `h`'s table in `state`.
async fn rows_in(h: &Harness, state: &str) -> i64 {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM {} WHERE state = $1",
        h.catalog.table()
    )))
    .bind(state)
    .fetch_one(&h.pg.pool)
    .await
    .unwrap()
}

/// Poll until `h` has `count` rows in `state`.
async fn wait_for_rows(h: &Harness, state: &str, count: i64) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while rows_in(h, state).await != count {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn running_worker_outputs_leave_the_quota_to_uploads() {
    let h = Harness::new(100, config(100)).await;
    let alice = owner("t1", "alice");
    let mut senders = Vec::new();
    let mut writers = Vec::new();
    for _ in 0..3 {
        let (sender, receiver) = mpsc::unbounded::<Result<Bytes, std::io::Error>>();
        senders.push(sender);
        let (service, alice) = (Arc::clone(&h.service), alice.clone());
        writers.push(tokio::spawn(async move {
            service
                .create_file(&alice, output(None), receiver.boxed())
                .await
        }));
    }
    for sender in &mut senders {
        sender.send(Ok(Bytes::from(vec![b'o'; 40]))).await.unwrap();
    }
    wait_for_rows(&h, "pending", 3).await;
    assert_eq!(h.pg.usage(&h.catalog, "t1").await, 0);
    let mut session = h
        .service
        .begin_upload(&alice, "full.jsonl".to_owned(), Some(100))
        .await
        .unwrap();
    session
        .write_chunk(Bytes::from(vec![b'u'; 100]))
        .await
        .unwrap();
    let upload = session
        .finish(FileUploadMetadata {
            purpose: UploadPurpose::Batch,
            expires_after: None,
        })
        .await
        .unwrap();
    assert_eq!(upload.bytes, 100, "the whole quota was reservable");
    drop(senders);
    for writer in join_all(writers).await {
        assert_eq!(writer.unwrap().unwrap().bytes, 40);
    }
    assert_eq!(h.pg.usage(&h.catalog, "t1").await, 220);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn system_writes_keep_their_own_deadline() {
    let h = Harness::new(1 << 20, config(1 << 20)).await;
    let alice = owner("t1", "alice");
    let mut session = h
        .service
        .begin_upload(&alice, "client.jsonl".to_owned(), None)
        .await
        .unwrap();
    session.write_chunk(Bytes::from_static(b"c")).await.unwrap();
    let (mut sender, receiver) = mpsc::unbounded::<Result<Bytes, std::io::Error>>();
    let writer = {
        let (service, alice) = (Arc::clone(&h.service), alice.clone());
        tokio::spawn(async move {
            service
                .create_file(&alice, output(None), receiver.boxed())
                .await
        })
    };
    sender.send(Ok(Bytes::from_static(b"s"))).await.unwrap();
    wait_for_rows(&h, "pending", 2).await;
    let budgets: Vec<(i64, bool)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT abandon_at - created_at, charge_on_completion FROM {} ORDER BY charge_on_completion",
        h.catalog.table()
    )))
    .fetch_all(&h.pg.pool)
    .await
    .unwrap();
    let [(client, false), (system, true)] = budgets.as_slice() else {
        panic!("unexpected rows {budgets:?}");
    };
    assert!((60..=61).contains(client), "{budgets:?}");
    assert!((3_610..=3_611).contains(system), "{budgets:?}");

    h.pg.exec(
        &h.catalog,
        "UPDATE {f} SET created_at = created_at - 120, abandon_at = abandon_at - 120",
    )
    .await;
    let report = h.service.reap_once().await.unwrap();
    assert_eq!(
        (report.abandoned, report.purged),
        (1, 1),
        "only the client upload is past its deadline"
    );
    assert_eq!(rows_in(&h, "pending").await, 1);

    h.pg.exec(
        &h.catalog,
        "UPDATE {f} SET created_at = created_at - 3600, abandon_at = abandon_at - 3600",
    )
    .await;
    let report = h.service.reap_once().await.unwrap();
    assert_eq!((report.abandoned, report.claimed, report.purged), (1, 1, 1));
    assert_eq!(rows_in(&h, "pending").await, 0);
    sender
        .send(Err(std::io::Error::other("worker gave up")))
        .await
        .unwrap();
    assert!(matches!(
        writer.await.unwrap(),
        Err(FileServiceError::Content(_))
    ));
    drop(session);
    assert_eq!(h.pg.usage(&h.catalog, "t1").await, 0);
    let rows: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM {}",
        h.catalog.table()
    )))
    .fetch_one(&h.pg.pool)
    .await
    .unwrap();
    assert_eq!(rows, 0);
}

#[cfg(unix)]
#[tokio::test]
async fn a_failed_byte_delete_is_deferred_and_retried() {
    use std::os::unix::fs::PermissionsExt as _;

    let h = Harness::new(1 << 20, config(1 << 20)).await;
    let alice = owner("t1", "alice");
    let info = h
        .upload(&alice, &[b"stuck"], UploadPurpose::UserData, None)
        .await
        .unwrap();
    let key = h.storage_key(&alice, &info.id).await;
    h.service.delete(&alice, &info.id).await.unwrap();
    let files = h.dir.path().join(key.split('/').next().unwrap());
    std::fs::set_permissions(&files, std::fs::Permissions::from_mode(0o555)).unwrap();
    let report = h.service.reap_once().await;
    std::fs::set_permissions(&files, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(
        report.unwrap(),
        ReapReport {
            claimed: 1,
            deferred: 1,
            ..ReapReport::default()
        }
    );
    assert_eq!(h.state(&info.id).await.unwrap(), "deletion_pending");
    assert_eq!(h.dir.files().len(), 1);
    assert_eq!(
        h.service.reap_once().await.unwrap(),
        ReapReport::default(),
        "the lease holds the row until it lapses"
    );
    h.pg.exec(&h.catalog, "UPDATE {f} SET lease_until = 1")
        .await;
    let report = h.service.reap_once().await.unwrap();
    assert_eq!((report.claimed, report.purged, report.deferred), (1, 1, 0));
    assert!(h.state(&info.id).await.is_none());
    assert!(h.dir.files().is_empty(), "{:?}", h.dir.files());
    assert_eq!(h.pg.usage(&h.catalog, "t1").await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_reapers_purge_each_file_once() {
    let h = Harness::new(1 << 20, config(1 << 20)).await;
    let alice = owner("t1", "alice");
    for _ in 0..40 {
        let info = h
            .upload(&alice, &[b"bytes"], UploadPurpose::UserData, None)
            .await
            .unwrap();
        h.service.delete(&alice, &info.id).await.unwrap();
    }
    let reapers: Vec<_> = (0..2)
        .map(|_| {
            let service = Arc::clone(&h.service);
            tokio::spawn(async move { service.reap_once().await })
        })
        .collect();
    let reports: Vec<ReapReport> = join_all(reapers)
        .await
        .into_iter()
        .map(|report| report.unwrap().unwrap())
        .collect();
    let purged: u32 = reports.iter().map(|report| report.purged).sum();
    let claimed: u32 = reports.iter().map(|report| report.claimed).sum();
    assert_eq!((claimed, purged), (40, 40), "{reports:?}");
    assert!(
        reports
            .iter()
            .all(|report| report.superseded == 0 && report.deferred == 0)
    );
    assert!(h.dir.files().is_empty(), "{:?}", h.dir.files());
    assert_eq!(h.pg.usage(&h.catalog, "t1").await, 0);
}

#[tokio::test]
async fn service_and_reaper_round_trip_on_s3() {
    let (_seaweed, settings) = seaweedfs().await;
    let store = settings.build().unwrap();
    let h = Harness::with_store(1 << 30, config(1 << 30), TempDir::new(), store.clone()).await;
    let alice = owner("t1", "alice");
    let big = vec![b'z'; 12 << 20];
    let info = h
        .upload(
            &alice,
            &[&big[..5 << 20], &big[5 << 20..]],
            UploadPurpose::Batch,
            None,
        )
        .await
        .unwrap();
    assert_eq!(info.bytes, 12 << 20);
    assert_eq!(h.download(&alice, &info.id).await.unwrap(), big);
    let key = h.storage_key(&alice, &info.id).await;
    let small = h
        .service
        .create_file(
            &alice,
            output(None),
            stream::iter(chunks(1_000, 100)).boxed(),
        )
        .await
        .unwrap();
    let small_key = h.storage_key(&alice, &small.id).await;
    h.service.delete(&alice, &info.id).await.unwrap();
    h.service.delete(&alice, &small.id).await.unwrap();
    let report = h.service.reap_once().await.unwrap();
    assert_eq!((report.claimed, report.purged), (2, 2));
    for key in [key, small_key] {
        assert!(matches!(
            store.read(&key).await,
            Err(FileStoreError::NotFound)
        ));
    }
    assert_eq!(h.pg.usage(&h.catalog, "t1").await, 0);
}

#[tokio::test]
async fn a_download_that_breaks_midway_ends_in_an_error() {
    let (seaweed, settings) = seaweedfs().await;
    let store = settings.build().unwrap();
    let h = Harness::with_store(1 << 30, config(1 << 30), TempDir::new(), store).await;
    let alice = owner("t1", "alice");
    let size = 64 << 20;
    let chunk = vec![b'm'; 8 << 20];
    let parts: Vec<&[u8]> = (0..size / chunk.len()).map(|_| &chunk[..]).collect();
    let info = h
        .upload(&alice, &parts, UploadPurpose::Batch, None)
        .await
        .unwrap();
    let mut download = h.service.content(&alice, &info.id).await.unwrap();
    let first = download.content.next().await.unwrap().unwrap();
    assert!(!first.is_empty());
    seaweed.stop().await.unwrap();
    let mut read = first.len();
    let mut failed = false;
    while let Some(item) = download.content.next().await {
        match item {
            Ok(bytes) => read += bytes.len(),
            Err(error) => {
                assert!(matches!(error, FileServiceError::Store(_)), "{error:?}");
                failed = true;
                break;
            }
        }
    }
    assert!(
        failed,
        "the stream ended cleanly after {read} of {size} bytes"
    );
    assert!(read < size);
}
