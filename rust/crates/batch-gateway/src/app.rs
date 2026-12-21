//! Role startup, the shared services, and bounded graceful shutdown.

use std::{future::Future, net::SocketAddr, sync::Arc, time::Duration};

use axum::Router;
use batch_gateway_config::{
    sections::StoreConfig,
    services::{ServiceSet, ServiceSetError},
};
use batch_gateway_core::{
    batches::signals::{BatchSignals, SignalSource},
    files::store::observed::{ObservedFileStore, StoreComponent},
    sealing::{SealingConfigError, sealer::EnvelopeSealer},
};
use batch_gateway_postgres::{
    batches::{notify::BatchListener, worker::PostgresWorkerCatalog},
    pool::Database,
};
use batch_gateway_worker::{
    config::ConfigError as WorkerConfigError,
    gc::WorkerGc,
    metrics::WorkerMetrics,
    spill::SpillStore,
    worker::{FilesBucket, Worker, WorkerDeps, WorkerError},
};
use tokio::{
    net::TcpListener,
    task::{JoinHandle, JoinSet},
};

use crate::{
    config::{Config, ConnectionsConfig, Role, TlsConfig, Validated},
    gc::{FileSweep, Gc, OrphanedOutputSweep, StrandedLedgerSweep},
    http::{self, ApiState, UploadTasks},
    listener::{self, Listener, Tls, TlsError},
    metrics::{Metrics, MetricsError},
    observability::{self, ObservabilityState},
    progress::ProgressMetrics,
    shutdown::{Shutdown, ShutdownTrigger},
};

/// The process could not start.
#[derive(Debug, thiserror::Error)]
pub enum StartupError {
    /// The pass-through header sealer could not be built.
    #[error("configure sealing")]
    Sealing(#[source] SealingConfigError),
    /// The metrics registry could not be built.
    #[error("set up metrics")]
    Metrics(#[source] MetricsError),
    /// The shared services could not be started.
    #[error(transparent)]
    Services(ServiceSetError),
    /// The spill store settings are invalid.
    #[error("configure the spill store")]
    SpillStore(#[source] WorkerConfigError),
    /// The batch worker could not start.
    #[error("start the batch worker")]
    Worker(#[source] WorkerError),
    /// The TLS settings of a listener are unusable.
    #[error("configure TLS of the {listener} listener")]
    Tls {
        /// Which listener.
        listener: &'static str,
        /// Why.
        #[source]
        source: TlsError,
    },
    /// A listener could not be bound.
    #[error("bind the {listener} listener on {address}")]
    Bind {
        /// Which listener.
        listener: &'static str,
        /// The configured address.
        address: SocketAddr,
        /// Why binding failed.
        #[source]
        source: std::io::Error,
    },
}

/// The process failed while running or stopping.
#[derive(Debug, thiserror::Error)]
pub enum RunError {
    /// In-flight work did not finish within the shutdown timeout.
    #[error("{task} did not drain within the shutdown timeout")]
    DrainTimedOut {
        /// Which task.
        task: &'static str,
    },
    /// A role task stopped before shutdown was requested.
    #[error("{task} stopped unexpectedly")]
    Exited {
        /// Which task.
        task: &'static str,
    },
    /// A role task panicked or was cancelled.
    #[error("{task} task failed")]
    Join {
        /// Which task.
        task: &'static str,
        /// The failure.
        #[source]
        source: tokio::task::JoinError,
    },
    /// The shutdown signal handler could not be installed.
    #[error("wait for the shutdown signal")]
    Signal(#[source] std::io::Error),
}

/// What [`preflight`] loads from files.
pub struct Preflight {
    /// The header sealer; only the api and worker roles have one.
    pub sealer: Option<EnvelopeSealer>,
    /// TLS of the API listener, when the api role runs with TLS.
    pub api_tls: Option<Tls>,
    /// TLS of the observability listener.
    pub observability_tls: Option<Tls>,
}

/// Load the sealing keys and the TLS certificates without touching the
/// network.
///
/// # Errors
///
/// Returns [`StartupError::Sealing`] for unusable sealing settings and
/// [`StartupError::Tls`] for unusable TLS settings.
pub fn preflight(config: &Config) -> Result<Preflight, StartupError> {
    let api = config.roles.contains(&Role::Api);
    let sealer = if api || config.roles.contains(&Role::Worker) {
        Some(
            config
                .shared
                .sealing
                .build()
                .map_err(StartupError::Sealing)?,
        )
    } else {
        None
    };
    let api_tls = match &config.api.tls {
        Some(tls) if api => Some(load_tls("api", tls)?),
        _ => None,
    };
    let observability_tls = config
        .observability
        .tls
        .as_ref()
        .map(|tls| load_tls("observability", tls))
        .transpose()?;
    Ok(Preflight {
        sealer,
        api_tls,
        observability_tls,
    })
}

/// Build the TLS context of the listener `name`.
fn load_tls(name: &'static str, tls: &TlsConfig) -> Result<Tls, StartupError> {
    let acceptor = listener::acceptor(tls).map_err(|source| StartupError::Tls {
        listener: name,
        source,
    })?;
    Ok(Tls {
        acceptor,
        handshake_timeout: tls.handshake_timeout,
    })
}

/// The running roles and their listeners.
pub struct Running {
    /// Bound address of the API listener, when the `api` role runs.
    api_address: Option<SocketAddr>,
    /// Bound address of the observability listener.
    observability_address: SocketAddr,
    /// Turns readiness false.
    ready_trigger: ShutdownTrigger,
    /// Time between readiness turning false and the roles stopping.
    shutdown_delay: Duration,
    /// Time the roles and uploads get to finish once stopping.
    grace: Duration,
    /// Starts shutdown of the roles.
    roles_trigger: ShutdownTrigger,
    /// Upload tasks, which outlive requests whose client went away.
    uploads: UploadTasks,
    /// One task per role.
    roles: JoinSet<(&'static str, Result<(), RunError>)>,
    /// Stops the observability listener once the roles have stopped.
    observability_trigger: ShutdownTrigger,
    /// The observability listener.
    observability: JoinHandle<Result<(), RunError>>,
    /// The metadata database, closed last.
    db: Database,
}

/// The bucket of `store` when it is S3.
fn files_bucket(store: &StoreConfig) -> Option<FilesBucket> {
    match store {
        StoreConfig::S3(settings) => Some(FilesBucket {
            bucket: settings.bucket.clone(),
            prefix: settings.prefix.clone(),
        }),
        StoreConfig::Filesystem(_) | StoreConfig::Gcs(_) => None,
    }
}

/// Connect to Postgres and the byte store, open the catalogs, and start the
/// observability listener and every configured role.
///
/// # Errors
///
/// Returns [`StartupError`] for the first step that fails.
pub async fn start(config: &Config, validated: Validated) -> Result<Running, StartupError> {
    let Preflight {
        sealer,
        api_tls,
        observability_tls,
    } = preflight(config)?;
    let metrics = Metrics::new().map_err(StartupError::Metrics)?;
    let services = ServiceSet::start(&validated.shared.services)
        .await
        .map_err(StartupError::Services)?;
    let object_store = services.store.object_store();
    let tables = &validated.shared.services.tables;
    let worker_catalog = (validated.worker.is_some() || validated.worker_gc.is_some())
        .then(|| PostgresWorkerCatalog::new(services.db.clone(), tables.batches.clone()));
    let files_of = |component| {
        services
            .files_over(ObservedFileStore::new(
                services.store.clone(),
                metrics.clone(),
                component,
            ))
            .map_err(StartupError::Services)
    };
    let (ready_trigger, not_ready) = ShutdownTrigger::new();
    let (roles_trigger, shutdown) = ShutdownTrigger::new();
    let uploads = UploadTasks::default();
    let (observability_trigger, observability_shutdown) = ShutdownTrigger::new();
    let grace = config.api.shutdown_timeout;

    let observability_listener = bind(
        "observability",
        config.observability.listen,
        &config.observability.connections,
        observability_tls,
    )
    .await?;
    let observability_address =
        local_address(&observability_listener, config.observability.listen)?;
    let observability_router = observability::router(ObservabilityState {
        metrics: metrics.clone(),
        db: services.db.clone(),
        tables: tables.clone(),
        readiness_timeout: config.observability.readiness_timeout,
        shutdown: not_ready,
    });

    let mut api_address = None;
    let api_role = if let (Some(tenancy), Some(sealer)) = (&validated.tenancy, sealer.clone()) {
        let api = services
            .api_over(sealer, files_of(StoreComponent::Apiserver)?)
            .map_err(StartupError::Services)?;
        let listener = bind("api", config.api.listen, &config.api.connections, api_tls).await?;
        api_address = Some(local_address(&listener, config.api.listen)?);
        let router = http::router(ApiState {
            api,
            tenancy: tenancy.clone(),
            metrics: metrics.clone(),
            request_timeout: validated.shared.limits.request_timeout,
            max_json_body_bytes: validated.shared.limits.max_json_body_bytes,
            upload_body_limit: validated.shared.limits.upload_body_limit,
            uploads: uploads.clone(),
        });
        Some((listener, router))
    } else {
        None
    };

    let gc_role = if config.roles.contains(&Role::Gc) {
        let files = files_of(StoreComponent::GarbageCollector)?;
        let mut gc = Gc::new(validated.gc_interval, metrics.clone());
        gc.register(Box::new(FileSweep(files.clone())));
        if let (Some(settings), Some(catalog)) = (&validated.worker_gc, &worker_catalog) {
            let spill = SpillStore::new(Arc::clone(&object_store), &settings.spill_prefix)
                .map_err(StartupError::SpillStore)?;
            let worker_gc = Arc::new(WorkerGc::new(
                Box::new(catalog.clone()),
                Box::new(catalog.clone()),
                Box::new(files.clone()),
                spill,
                settings.orphaned_output_grace,
            ));
            gc.register(Box::new(StrandedLedgerSweep {
                gc: Arc::clone(&worker_gc),
                limit: settings.limit,
            }));
            gc.register(Box::new(OrphanedOutputSweep {
                gc: worker_gc,
                limit: settings.limit,
            }));
        }
        Some(gc)
    } else {
        None
    };

    let worker = match (&validated.worker, &worker_catalog, &sealer) {
        (Some(validated_worker), Some(catalog), Some(sealer)) => {
            let worker_metrics = WorkerMetrics::new(metrics.registry())
                .map_err(|error| StartupError::Metrics(MetricsError(error)))?;
            let signals = BatchSignals::new();
            let signal_source: Option<Box<dyn SignalSource>> = if validated_worker
                .options()
                .batch_notifications
            {
                Some(Box::new(
                    BatchListener::start(&services.db.pool().connect_options(), signals.clone())
                        .await,
                ))
            } else {
                None
            };
            let worker = Worker::start(
                validated_worker,
                WorkerDeps {
                    ownership: Box::new(catalog.clone()),
                    ledger: Box::new(catalog.clone()),
                    files: Box::new(files_of(StoreComponent::Processor)?),
                    sealer: sealer.clone(),
                    pass_through_headers: validated.shared.pass_through_headers.clone(),
                    spill_store: object_store,
                    files_bucket: files_bucket(&config.shared.store),
                    metrics: worker_metrics,
                    signals,
                    signal_source,
                },
            )
            .await
            .map_err(StartupError::Worker)?;
            Some(worker)
        }
        _ => None,
    };

    let progress = (gc_role.is_some() && config.observability.progress.enabled)
        .then(|| ProgressMetrics::new(metrics.registry()))
        .transpose()
        .map_err(StartupError::Metrics)?;
    let mut roles = JoinSet::new();
    if let Some(progress) = progress {
        let db = services.db.clone();
        let tables = tables.clone();
        let config = config.observability.progress.clone();
        let shutdown = shutdown.clone();
        roles.spawn(async move {
            progress.run(db, tables, config, shutdown).await;
            ("progress", Ok(()))
        });
    }
    if let Some((listener, router)) = api_role {
        let shutdown = shutdown.clone();
        roles.spawn(async move { ("api", serve(listener, router, shutdown, grace).await) });
    }
    if let Some(worker) = worker {
        let mut stop = shutdown.clone();
        let run = async move {
            worker.run(async move { stop.signalled().await }).await;
            Ok(())
        };
        let shutdown = shutdown.clone();
        roles.spawn(async move { ("worker", within_grace("worker", run, shutdown, grace).await) });
    }
    if let Some(gc) = gc_role {
        let shutdown = shutdown.clone();
        roles.spawn(async move {
            gc.run(shutdown).await;
            ("gc", Ok(()))
        });
    }
    let observability = tokio::spawn(serve(
        observability_listener,
        observability_router,
        observability_shutdown,
        grace,
    ));
    tracing::info!(
        roles = ?config.roles.iter().map(|role| role.as_str()).collect::<Vec<_>>(),
        api = ?api_address,
        observability = %observability_address,
        "batch-gateway started"
    );
    Ok(Running {
        api_address,
        observability_address,
        ready_trigger,
        shutdown_delay: config.api.shutdown_delay,
        grace,
        roles_trigger,
        uploads,
        roles,
        observability_trigger,
        observability,
        db: services.db,
    })
}

impl Running {
    /// Bound address of the API listener, when the `api` role runs.
    #[must_use]
    pub const fn api_address(&self) -> Option<SocketAddr> {
        self.api_address
    }

    /// Bound address of the observability listener.
    #[must_use]
    pub const fn observability_address(&self) -> SocketAddr {
        self.observability_address
    }

    /// Run until `signal` resolves or a task stops, then shut down:
    /// `/ready` reports not ready at once; after a signal the listeners keep
    /// accepting for the shutdown delay; then the roles stop, listeners
    /// draining in-flight requests and the worker releasing its batches
    /// within the shutdown timeout; upload tasks get the same time to
    /// finish; then the observability listener stops.
    ///
    /// # Errors
    ///
    /// Returns the first [`RunError`] of a task, or
    /// [`RunError::Signal`] if waiting for `signal` failed.
    pub async fn run_until(
        mut self,
        signal: impl Future<Output = std::io::Result<()>>,
    ) -> Result<(), RunError> {
        let mut errors = Vec::new();
        let mut observability_done = false;
        let signalled = tokio::select! {
            result = signal => {
                if let Err(error) = result {
                    errors.push(RunError::Signal(error));
                }
                true
            }
            Some(joined) = self.roles.join_next() => {
                errors.push(role_outcome(joined).map_or_else(|error| error, |task| RunError::Exited { task }));
                false
            }
            joined = &mut self.observability => {
                observability_done = true;
                errors.push(listener_outcome(joined).map_or_else(|error| error, |()| RunError::Exited { task: "observability" }));
                false
            }
        };
        self.ready_trigger.trigger();
        if signalled && !self.shutdown_delay.is_zero() {
            tracing::info!(delay = ?self.shutdown_delay, "not ready, stopping after the shutdown delay");
            tokio::time::sleep(self.shutdown_delay).await;
        }
        tracing::info!("shutting down");
        self.roles_trigger.trigger();
        errors.extend(stop_roles(&mut self.roles, &self.uploads, self.grace).await);
        self.observability_trigger.trigger();
        if !observability_done {
            errors.extend(listener_outcome(self.observability.await).err());
        }
        self.db.close().await;
        for error in &errors {
            tracing::error!(error = %error, "task failed");
        }
        tracing::info!("batch-gateway stopped");
        errors.into_iter().next().map_or(Ok(()), Err)
    }

    /// Shut down now and wait for every task.
    ///
    /// # Errors
    ///
    /// Returns the first [`RunError`] of a task.
    pub async fn shutdown(self) -> Result<(), RunError> {
        self.run_until(async { Ok(()) }).await
    }
}

/// Wait for every role to stop, then give the upload tasks `grace` to
/// finish. Returns the errors of both.
async fn stop_roles(
    roles: &mut JoinSet<(&'static str, Result<(), RunError>)>,
    uploads: &UploadTasks,
    grace: Duration,
) -> Vec<RunError> {
    let mut errors = Vec::new();
    while let Some(joined) = roles.join_next().await {
        errors.extend(role_outcome(joined).err());
    }
    if tokio::time::timeout(grace, uploads.idle()).await.is_err() {
        errors.push(RunError::DrainTimedOut { task: "uploads" });
    }
    errors
}

/// The name of a role task that stopped cleanly, or its error.
fn role_outcome(
    joined: Result<(&'static str, Result<(), RunError>), tokio::task::JoinError>,
) -> Result<&'static str, RunError> {
    match joined {
        Ok((task, result)) => result.map(|()| task),
        Err(source) => Err(RunError::Join {
            task: "role",
            source,
        }),
    }
}

/// The error of the stopped observability listener, if any.
fn listener_outcome(
    joined: Result<Result<(), RunError>, tokio::task::JoinError>,
) -> Result<(), RunError> {
    joined.unwrap_or_else(|source| {
        Err(RunError::Join {
            task: "observability",
            source,
        })
    })
}

/// Bind the listener `name`.
async fn bind(
    name: &'static str,
    address: SocketAddr,
    connections: &ConnectionsConfig,
    tls: Option<Tls>,
) -> Result<Listener, StartupError> {
    let socket = TcpListener::bind(address)
        .await
        .map_err(|source| StartupError::Bind {
            listener: name,
            address,
            source,
        })?;
    Ok(Listener {
        name,
        socket,
        connections: connections.clone(),
        tls,
    })
}

/// The bound address of a listener configured with `address`.
fn local_address(bound: &Listener, address: SocketAddr) -> Result<SocketAddr, StartupError> {
    bound
        .socket
        .local_addr()
        .map_err(|source| StartupError::Bind {
            listener: bound.name,
            address,
            source,
        })
}

/// Serve `router` until shutdown, then drain in-flight requests for at most
/// `grace`.
async fn serve(
    listener: Listener,
    router: Router,
    shutdown: Shutdown,
    grace: Duration,
) -> Result<(), RunError> {
    let name = listener.name;
    let server = listener.serve(router, shutdown.clone());
    within_grace(
        name,
        async move {
            server.await;
            Ok(())
        },
        shutdown,
        grace,
    )
    .await
}

/// Run `work`, which stops on its own once `shutdown` fires, giving it at
/// most `grace` after the signal to finish.
async fn within_grace(
    task: &'static str,
    work: impl Future<Output = Result<(), RunError>>,
    mut shutdown: Shutdown,
    grace: Duration,
) -> Result<(), RunError> {
    let deadline = async move {
        shutdown.signalled().await;
        tokio::time::sleep(grace).await;
    };
    tokio::select! {
        result = work => result,
        () = deadline => Err(RunError::DrainTimedOut { task }),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::task::JoinSet;

    use crate::{
        app::{RunError, stop_roles},
        http::UploadTasks,
    };

    const GRACE: Duration = Duration::from_millis(300);

    #[tokio::test]
    async fn uploads_get_the_full_grace_after_roles_that_used_theirs() {
        let uploads = UploadTasks::default();
        let upload = uploads.start();
        let mut roles = JoinSet::new();
        roles.spawn(async {
            tokio::time::sleep(GRACE - Duration::from_millis(20)).await;
            ("worker", Ok(()))
        });
        let finishing = tokio::spawn(async move {
            tokio::time::sleep(GRACE + GRACE / 2).await;
            drop(upload);
        });
        let errors = stop_roles(&mut roles, &uploads, GRACE).await;
        assert!(errors.is_empty(), "{errors:?}");
        finishing.await.unwrap();
    }

    #[tokio::test]
    async fn uploads_still_running_after_the_grace_are_reported() {
        let uploads = UploadTasks::default();
        let _upload = uploads.start();
        let mut roles = JoinSet::new();
        roles.spawn(async { ("api", Err(RunError::DrainTimedOut { task: "api" })) });
        let errors = stop_roles(&mut roles, &uploads, GRACE).await;
        assert!(
            matches!(
                errors.as_slice(),
                [
                    RunError::DrainTimedOut { task: "api" },
                    RunError::DrainTimedOut { task: "uploads" }
                ]
            ),
            "{errors:?}"
        );
    }
}
