//! [`ServiceSet`]: the Postgres pool, byte store, catalogs and services
//! both adapters serve, built from validated [`ServiceSettings`].

use batch_gateway_core::{
    api::service::{Api, ApiSettings, ApiSettingsError},
    batches::service::default::{BatchServiceConfig, DefaultBatchService},
    files::{
        service::default::{DefaultFileService, FileServiceConfig, FileServiceConfigError},
        store::{
            FileStore,
            cloud::CloudStoreError,
            object_store_adapter::{LocalStoreError, ObjectStoreFileStore},
        },
    },
    ids::OpensslRandom,
    sealing::sealer::EnvelopeSealer,
};
use batch_gateway_postgres::{
    batches::PostgresBatchCatalog,
    files::{FileCatalogInitError, PostgresFileCatalog},
    migrations::{self, SchemaCheckError},
    pool::{Database, PoolError},
};

use crate::sections::{ServiceSettings, StoreConfig};

/// The services could not be built.
#[derive(Debug, thiserror::Error)]
pub enum ServiceSetError {
    /// Postgres could not be reached.
    #[error("connect to postgres")]
    Postgres(#[source] PoolError),
    /// The local byte store could not be opened.
    #[error("open the filesystem store")]
    LocalStore(#[source] LocalStoreError),
    /// The cloud byte store could not be built.
    #[error("build the object store client")]
    CloudStore(#[source] CloudStoreError),
    /// The schema is not migrated to a version this binary serves.
    #[error(transparent)]
    Schema(SchemaCheckError),
    /// The file catalog could not be opened.
    #[error("open the file catalog")]
    FileCatalog(#[source] FileCatalogInitError),
    /// The Files service settings are invalid.
    #[error("configure the files service")]
    FileService(#[source] FileServiceConfigError),
    /// The API settings are invalid.
    #[error("configure the API")]
    Api(#[source] ApiSettingsError),
}

/// The Files service over the Postgres file catalog, keeping contents in
/// the byte store `S`.
pub type PostgresFiles<S> = DefaultFileService<PostgresFileCatalog, S>;

/// The Batch service over the Postgres batch catalog and [`PostgresFiles`].
pub type PostgresBatches<S> = DefaultBatchService<PostgresBatchCatalog, PostgresFiles<S>>;

/// The operations over [`PostgresFiles`] and [`PostgresBatches`].
pub type PostgresApi<S> = Api<PostgresFiles<S>, PostgresBatches<S>>;

/// A connected Postgres pool, the byte store, the file and batch catalogs
/// over a migrated schema, and the Files service.
pub struct ServiceSet {
    /// The metadata database.
    pub db: Database,
    /// The byte store of file contents.
    pub store: ObjectStoreFileStore,
    /// The Files service.
    pub files: PostgresFiles<ObjectStoreFileStore>,
    /// The batch catalog.
    pub batch_catalog: PostgresBatchCatalog,
    /// The file catalog behind [`Self::files`].
    file_catalog: PostgresFileCatalog,
    /// Limits of [`Self::files`].
    file_service: FileServiceConfig,
    /// Batch service limits.
    batch_service: BatchServiceConfig,
    /// HTTP semantics settings.
    api: ApiSettings,
}

impl ServiceSet {
    /// Connect to Postgres, check that the schema is migrated to a version
    /// this binary serves, open the byte store and the catalogs, and build
    /// the Files service. Runs no DDL.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceSetError`] for the first step that fails.
    pub async fn start(settings: &ServiceSettings) -> Result<Self, ServiceSetError> {
        let db = settings
            .postgres
            .connect()
            .await
            .map_err(ServiceSetError::Postgres)?;
        migrations::check(&db, &settings.tables)
            .await
            .map_err(ServiceSetError::Schema)?;
        let store = open_store(settings)?;
        let file_catalog = PostgresFileCatalog::new(
            db.clone(),
            settings.tables.files.clone(),
            settings.tenant_quota_bytes,
            store.identity(),
        )
        .await
        .map_err(ServiceSetError::FileCatalog)?;
        let batch_catalog = PostgresBatchCatalog::new(db.clone(), settings.tables.batches.clone())
            .with_notifications(settings.batch_notifications);
        let files = DefaultFileService::new(
            file_catalog.clone(),
            store.clone(),
            OpensslRandom,
            settings.file_service,
        )
        .map_err(ServiceSetError::FileService)?;
        Ok(Self {
            db,
            store,
            files,
            batch_catalog,
            file_catalog,
            file_service: settings.file_service,
            batch_service: settings.batch_service.clone(),
            api: settings.api.clone(),
        })
    }

    /// The Batch service sealing pass-through headers with `sealer`, and
    /// the operations over it and the Files service.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceSetError::Api`] when the API settings are invalid.
    pub fn api(
        &self,
        sealer: EnvelopeSealer,
    ) -> Result<PostgresApi<ObjectStoreFileStore>, ServiceSetError> {
        self.api_over(sealer, self.files.clone())
    }

    /// [`Self::api`] over `files` instead of [`Self::files`].
    ///
    /// # Errors
    ///
    /// Returns [`ServiceSetError::Api`] when the API settings are invalid.
    pub fn api_over<S: FileStore + Clone>(
        &self,
        sealer: EnvelopeSealer,
        files: PostgresFiles<S>,
    ) -> Result<PostgresApi<S>, ServiceSetError> {
        let batches = DefaultBatchService::new(
            self.batch_catalog.clone(),
            files.clone(),
            OpensslRandom,
            sealer,
            self.batch_service.clone(),
        );
        Api::new(files, batches, self.api.clone()).map_err(ServiceSetError::Api)
    }

    /// A Files service over the file catalog of [`Self::files`] that keeps
    /// contents in `store`, a store layered over [`Self::store`].
    ///
    /// # Errors
    ///
    /// Returns [`ServiceSetError::FileService`] when the file service
    /// settings are invalid.
    pub fn files_over<S: FileStore>(&self, store: S) -> Result<PostgresFiles<S>, ServiceSetError> {
        DefaultFileService::new(
            self.file_catalog.clone(),
            store,
            OpensslRandom,
            self.file_service,
        )
        .map_err(ServiceSetError::FileService)
    }
}

/// Open the configured byte store without connecting to the catalogs.
///
/// # Errors
/// Returns a configuration or storage initialization error.
pub fn open_store(settings: &ServiceSettings) -> Result<ObjectStoreFileStore, ServiceSetError> {
    match &settings.store {
        StoreConfig::Filesystem(local) => {
            let stale_after = settings
                .file_service
                .stale_write_after()
                .map_err(ServiceSetError::FileService)?;
            ObjectStoreFileStore::local(&local.root, stale_after)
                .map_err(ServiceSetError::LocalStore)
        }
        StoreConfig::S3(s3) => s3.build().map_err(ServiceSetError::CloudStore),
        StoreConfig::Gcs(gcs) => gcs.build().map_err(ServiceSetError::CloudStore),
    }
}
