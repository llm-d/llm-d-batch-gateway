//! A disposable Postgres container and catalog fixtures shared by the test
//! binaries of this crate.

#![allow(dead_code, reason = "each test binary uses a different subset")]

pub mod relay;

use std::{
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use batch_gateway_core::{
    files::{
        catalog::{FileCatalog as _, FileCharge, FileCompletion, NewFile},
        contracts::FilePurpose,
        model::{FileId, FileInfo},
        store::{
            StoreIdentity,
            cloud::{HttpClientSettings, S3Settings},
        },
    },
    ids::{OpensslRandom, random_token},
    owner::StateOwner,
    secret::Secret,
};
use batch_gateway_postgres::{
    batches::schema::batches_table,
    files::{
        PostgresFileCatalog,
        schema::{files_table, usage_table},
    },
    migrations::{self, SchemaTables},
    pool::{Database, PostgresSettings, SslMode},
};
use sqlx::{AssertSqlSafe, PgPool};
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt as _,
    core::{IntoContainerPort as _, WaitFor},
    runners::AsyncRunner as _,
};

/// Postgres image used by every test.
const IMAGE: (&str, &str) = ("postgres", "17-alpine");

/// A running Postgres container and a pool connected to it.
pub struct Postgres {
    /// Keeps the container alive; dropping it removes the container.
    _container: Option<ContainerAsync<GenericImage>>,
    /// Connection URL with credentials.
    pub url: String,
    /// Pool shared by the catalogs of one test.
    pub pool: PgPool,
    /// The same pool with error redaction, as catalogs take it.
    pub db: Database,
    /// Distinguishes table names within this container.
    tables: AtomicU64,
}

impl Postgres {
    /// Start a container and wait until it accepts TCP connections.
    pub async fn start() -> Self {
        // An explicitly supplied disposable local server lets the same tests
        // run without Docker. Isolate each test in its own database; the
        // caller is responsible for removing the disposable server afterwards.
        let (container, url) = if let Ok(port) = std::env::var("BATCH_GATEWAY_TEST_POSTGRES_PORT") {
            let port: u16 = port.parse().unwrap();
            let root = format!("postgres://postgres:postgres@127.0.0.1:{port}");
            let admin = PgPool::connect(&format!("{root}/postgres")).await.unwrap();
            let name = format!("test_{}", random_token(&OpensslRandom).unwrap());
            sqlx::raw_sql(AssertSqlSafe(format!("CREATE DATABASE {name}")))
                .execute(&admin)
                .await
                .unwrap();
            admin.close().await;
            (None, format!("{root}/{name}"))
        } else {
            let container = GenericImage::new(IMAGE.0, IMAGE.1)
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
            (Some(container), url)
        };
        let settings = PostgresSettings {
            ssl_mode: SslMode::Disable,
            max_connections: 16,
            ..PostgresSettings::new(Secret::new(url.clone()))
        };
        let mut connected = settings.connect().await;
        for _ in 0..60 {
            if connected.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
            connected = settings.connect().await;
        }
        let db = connected.unwrap();
        Self {
            _container: container,
            url,
            pool: db.pool().clone(),
            db,
            tables: AtomicU64::new(0),
        }
    }

    /// A fresh table name in this container.
    pub fn table_name(&self, prefix: &str) -> String {
        format!("{prefix}_{}", self.tables.fetch_add(1, Ordering::Relaxed))
    }

    /// A fresh pair of table names starting with `prefix`, migrated.
    pub async fn migrated(&self, prefix: &str) -> SchemaTables {
        let n = self.tables.fetch_add(1, Ordering::Relaxed);
        let tables = SchemaTables {
            files: files_table(&format!("{prefix}_files_{n}")).unwrap(),
            batches: batches_table(&format!("{prefix}_batches_{n}")).unwrap(),
        };
        migrations::apply(&self.db, &tables).await.unwrap();
        tables
    }

    /// A catalog on a fresh table with `limit` bytes per tenant, bound to
    /// [`test_store`].
    pub async fn catalog(&self, limit: u64) -> PostgresFileCatalog {
        self.catalog_for(limit, &test_store()).await
    }

    /// A catalog on a fresh table with `limit` bytes per tenant, bound to
    /// `store`.
    pub async fn catalog_for(&self, limit: u64, store: &StoreIdentity) -> PostgresFileCatalog {
        let tables = self.migrated("c").await;
        PostgresFileCatalog::new(self.db.clone(), tables.files, limit, store)
            .await
            .unwrap()
    }

    /// Run SQL statements against `catalog`'s table; `{f}` is replaced by
    /// its name.
    pub async fn exec(&self, catalog: &PostgresFileCatalog, sql: &str) {
        sqlx::raw_sql(AssertSqlSafe(sql.replace("{f}", catalog.table().as_str())))
            .execute(&self.pool)
            .await
            .unwrap();
    }

    /// A tenant's usage: `sum(bytes)` over its rows.
    pub async fn usage(&self, catalog: &PostgresFileCatalog, tenant: &str) -> i64 {
        let (rows, ledger): (i64, i64) = sqlx::query_as(AssertSqlSafe(format!(
            "SELECT (SELECT coalesce(sum(bytes), 0)::bigint FROM {} WHERE tenant_id = $1), \
                    (SELECT coalesce(sum(bytes), 0)::bigint FROM {} WHERE tenant_id = $1)",
            catalog.table(),
            usage_table(catalog.table())
        )))
        .bind(tenant)
        .fetch_one(&self.pool)
        .await
        .unwrap();
        assert_eq!(
            ledger, rows,
            "the usage ledger of {tenant} disagrees with its rows"
        );
        rows
    }

    /// Assert the usage ledger agrees with `sum(bytes)` for every tenant.
    pub async fn assert_ledger_matches_rows(&self, catalog: &PostgresFileCatalog) {
        let mismatched: Vec<(String, i64, i64)> = sqlx::query_as(AssertSqlSafe(format!(
            "SELECT tenant_id, coalesce(f.bytes, 0)::bigint, coalesce(u.bytes, 0)::bigint \
             FROM (SELECT tenant_id, sum(bytes) AS bytes FROM {} GROUP BY tenant_id) f \
             FULL JOIN (SELECT tenant_id, sum(bytes) AS bytes FROM {} GROUP BY tenant_id) u \
             USING (tenant_id) WHERE coalesce(f.bytes, 0) <> coalesce(u.bytes, 0)",
            catalog.table(),
            usage_table(catalog.table())
        )))
        .fetch_all(&self.pool)
        .await
        .unwrap();
        assert!(
            mismatched.is_empty(),
            "(tenant, rows, ledger): {mismatched:?}"
        );
    }

    /// Assert no tenant is over `limit`.
    pub async fn assert_within_quota(&self, catalog: &PostgresFileCatalog, limit: u64) {
        let over: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT count(*) FROM (SELECT tenant_id FROM {} GROUP BY tenant_id HAVING sum(bytes) > {limit}) t",
            catalog.table()
        )))
        .fetch_one(&self.pool)
        .await
        .unwrap();
        assert_eq!(over, 0, "a tenant is over its quota");
        self.assert_ledger_matches_rows(catalog).await;
    }

    /// Terminate every client session of the database but the one running
    /// the statement.
    pub async fn terminate_other_sessions(&self) {
        let killed: Vec<bool> = sqlx::query_scalar(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
             WHERE datname = current_database() AND pid <> pg_backend_pid() \
               AND backend_type = 'client backend'",
        )
        .fetch_all(&self.pool)
        .await
        .unwrap();
        assert!(!killed.is_empty() && killed.iter().all(|ok| *ok));
    }

    /// Wait until a session of this database waits on an advisory lock.
    pub async fn wait_for_advisory_waiter(&self) {
        let waited = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let waiting: bool = sqlx::query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
                     WHERE datname = current_database() AND wait_event_type = 'Lock' \
                       AND wait_event = 'advisory')",
                )
                .fetch_one(&self.pool)
                .await
                .unwrap();
                if waiting {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        assert!(waited.is_ok(), "no session waited on an advisory lock");
    }

    /// `(state, bytes)` of a row, if it exists.
    pub async fn row(&self, catalog: &PostgresFileCatalog, id: &FileId) -> Option<(String, i64)> {
        sqlx::query_as(AssertSqlSafe(format!(
            "SELECT state, bytes FROM {} WHERE id = $1",
            catalog.table()
        )))
        .bind(id.as_str())
        .fetch_optional(&self.pool)
        .await
        .unwrap()
    }
}

/// A deterministic file ID; IDs order like their numbers.
pub fn fid(n: u32) -> FileId {
    format!("file-{n:032x}").parse().unwrap()
}

/// An owner in `tenant`.
pub fn owner(tenant: &str, subject: &str) -> StateOwner {
    StateOwner::from_trusted_parts(tenant, "issuer", subject).unwrap()
}

/// The store identity catalogs from [`Postgres::catalog`] are bound to.
pub fn test_store() -> StoreIdentity {
    StoreIdentity::new("file:///batch-gateway-test-store")
}

/// How long a pending row from [`new_file`] lives before the abandon sweep
/// fails it.
pub const ABANDON_AFTER: Duration = Duration::from_secs(900);

/// A pending client upload reserving up to `max_bytes`, with a key derived
/// from its ID.
pub fn new_file(id: &FileId, owner: &StateOwner, max_bytes: u64) -> NewFile {
    NewFile {
        id: id.clone(),
        owner: owner.clone(),
        storage_key: format!("key-{id}"),
        filename: format!("{id}.txt"),
        charge: FileCharge::Reserve { max_bytes },
        abandon_after: ABANDON_AFTER,
    }
}

/// A pending system write charged on completion.
pub fn system_file(id: &FileId, owner: &StateOwner) -> NewFile {
    NewFile {
        charge: FileCharge::OnCompletion,
        ..new_file(id, owner, 0)
    }
}

/// A completion without expiry.
pub fn completion(bytes: u64, purpose: FilePurpose) -> FileCompletion {
    FileCompletion {
        bytes,
        purpose,
        expires_after: None,
    }
}

/// Create a pending file and complete it with its full reservation.
pub async fn ready(
    catalog: &PostgresFileCatalog,
    owner: &StateOwner,
    id: &FileId,
    bytes: u64,
    purpose: FilePurpose,
) -> FileInfo {
    catalog
        .create_pending(&new_file(id, owner, bytes))
        .await
        .unwrap();
    catalog
        .complete_upload(owner, id, &completion(bytes, purpose))
        .await
        .unwrap()
}

/// Bucket of the SeaweedFS container from [`seaweedfs`].
pub const BUCKET: &str = "files";

/// SeaweedFS identities: one admin key pair.
const SEAWEED_IDENTITIES: &str = r#"{"identities":[{"name":"test","credentials":[{"accessKey":"testkey","secretKey":"testsecret"}],"actions":["Admin","Read","Write","List","Tagging"]}]}"#;

/// A running SeaweedFS with one bucket, and settings that reach it with
/// retries disabled. Starting is retried because podman can race another
/// container for a host port.
#[allow(
    clippy::panic,
    clippy::print_stderr,
    reason = "test helpers outside #[test] functions fail loudly"
)]
pub async fn seaweedfs() -> (ContainerAsync<GenericImage>, S3Settings) {
    let mut attempt = 0;
    let container = loop {
        attempt += 1;
        let started = GenericImage::new("chrislusf/seaweedfs", "4.57")
            .with_exposed_port(8333.tcp())
            .with_wait_for(WaitFor::message_on_either_std(format!(
                "created bucket {BUCKET}"
            )))
            .with_copy_to("/etc/s3.json", SEAWEED_IDENTITIES.as_bytes().to_vec())
            .with_cmd([
                "mini",
                "-dir=/data",
                "-s3.config=/etc/s3.json",
                &format!("-bucket={BUCKET}"),
            ])
            .with_startup_timeout(Duration::from_secs(120))
            .start()
            .await;
        match started {
            Ok(container) => break container,
            Err(error) if attempt < 3 => eprintln!("retrying seaweedfs start: {error}"),
            Err(error) => panic!("seaweedfs did not start: {error}"),
        }
    };
    let host = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(8333).await.unwrap();
    let settings = S3Settings {
        bucket: BUCKET.to_owned(),
        region: Some("us-east-1".to_owned()),
        endpoint: Some(format!("http://{host}:{port}")),
        allow_http: true,
        access_key_id: Some("testkey".to_owned()),
        secret_access_key: Some(Secret::new("testsecret")),
        client: HttpClientSettings {
            max_retries: 0,
            retry_timeout: Duration::from_secs(5),
            ..HttpClientSettings::default()
        },
        ..S3Settings::default()
    };
    (container, settings)
}

/// A directory under the system temp dir, removed on drop.
pub struct TempDir(PathBuf);

impl TempDir {
    /// Create a uniquely named directory.
    pub fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "batch-gateway-test-{}",
            random_token(&OpensslRandom).unwrap()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    /// The directory.
    pub fn path(&self) -> &Path {
        &self.0
    }

    /// Paths of every regular file below the directory, relative to it.
    pub fn files(&self) -> Vec<String> {
        fn walk(root: &Path, dir: &Path, out: &mut Vec<String>) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    walk(root, &path, out);
                } else {
                    out.push(
                        path.strip_prefix(root)
                            .unwrap()
                            .to_string_lossy()
                            .into_owned(),
                    );
                }
            }
        }
        let mut out = Vec::new();
        walk(&self.0, &self.0, &mut out);
        out.sort();
        out
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
