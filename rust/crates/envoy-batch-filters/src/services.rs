//! Shared background Tokio runtime and lazy Postgres/object-store [`ServiceSet`].

use std::{
    sync::{Arc, Mutex, PoisonError},
    time::{Duration, Instant},
};

use batch_gateway_config::{
    sections::ServiceSettings,
    services::{PostgresApi, ServiceSet, ServiceSetError},
};
use batch_gateway_core::{
    files::store::object_store_adapter::ObjectStoreFileStore, sealing::sealer::EnvelopeSealer,
};
use tokio::{runtime::Runtime, sync::OnceCell};

/// Cooldown after a failed service startup before retrying.
const RETRY_AFTER: Duration = Duration::from_secs(5);

/// The concrete `Api` served by the Envoy filter.
pub(crate) type EnvoyApi = PostgresApi<ObjectStoreFileStore>;

/// Service startup failure.
#[derive(Debug, thiserror::Error)]
pub(crate) enum StartError {
    #[error("last start failed less than {}s ago", RETRY_AFTER.as_secs())]
    CoolingDown,
    #[error(transparent)]
    Services(#[from] ServiceSetError),
}

/// Owns the Tokio runtime and lazily-opened [`EnvoyApi`].
pub(crate) struct Services {
    runtime: Runtime,
    settings: ServiceSettings,
    sealer: EnvelopeSealer,
    api: OnceCell<Arc<EnvoyApi>>,
    failed_at: Mutex<Option<Instant>>,
}

impl Services {
    /// Create a new background Tokio runtime for this filter config.
    pub(crate) fn new(
        settings: ServiceSettings,
        sealer: EnvelopeSealer,
    ) -> Result<Self, std::io::Error> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("envoy-batch-gw")
            .enable_all()
            .build()?;
        Ok(Self {
            runtime,
            settings,
            sealer,
            api: OnceCell::new(),
            failed_at: Mutex::new(None),
        })
    }

    /// Spawn an async task on the background Tokio runtime.
    pub(crate) fn spawn<F>(&self, future: F) -> tokio::task::JoinHandle<()>
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        self.runtime.spawn(future)
    }

    /// Return the initialized [`EnvoyApi`], starting it lazily on first use.
    pub(crate) async fn api(&self) -> Result<&Arc<EnvoyApi>, StartError> {
        self.api
            .get_or_try_init(|| async {
                if self.cooling_down() {
                    return Err(StartError::CoolingDown);
                }
                let started = self.start().await;
                if started.is_err() {
                    *self
                        .failed_at
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner) = Some(Instant::now());
                }
                started
            })
            .await
    }

    fn cooling_down(&self) -> bool {
        self.failed_at
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some_and(|at| at.elapsed() < RETRY_AFTER)
    }

    async fn start(&self) -> Result<Arc<EnvoyApi>, StartError> {
        let set = ServiceSet::start(&self.settings).await?;
        let files = set.files_over(set.store.clone())?;
        let api = set.api_over(self.sealer.clone(), files)?;
        Ok(Arc::new(api))
    }
}
