//! The services behind the filters: built on the first request, on the
//! runtime serving it, and shared by every filter of one registry whose
//! settings are equal.

use std::{
    sync::{Arc, Mutex, PoisonError, Weak},
    time::{Duration, Instant},
};

use batch_gateway_config::{
    sections::ServiceSettings,
    services::{PostgresApi, ServiceSet, ServiceSetError},
};
use batch_gateway_core::{
    files::store::observed::{ObservedFileStore, StoreComponent},
    sealing::sealer::EnvelopeSealer,
};
use batch_gateway_postgres::batches::quota::BatchQuota;
use tokio::sync::OnceCell;

use crate::instrumentation::{self, FacadeStoreObserver};

/// Time after a failed start during which requests fail at once instead of
/// starting again.
const RETRY_AFTER: Duration = Duration::from_secs(5);

/// The services could not be started.
#[derive(Debug, thiserror::Error)]
pub(crate) enum StartError {
    /// A start failed less than [`RETRY_AFTER`] ago.
    #[error("the last start failed less than {}s ago", RETRY_AFTER.as_secs())]
    CoolingDown,
    /// The services could not be built.
    #[error(transparent)]
    Services(ServiceSetError),
}

/// The operations behind the filters, over a byte store counting its
/// operations through the `metrics` facade.
pub(crate) type FilterApi = PostgresApi<ObservedFileStore<FacadeStoreObserver>>;

/// One set of services, started on first use.
pub(crate) struct Services {
    /// What the services are built from.
    settings: ServiceSettings,
    quota: Option<BatchQuota>,
    /// The pass-through header sealer.
    sealer: EnvelopeSealer,
    /// The operations, once started.
    api: OnceCell<Arc<FilterApi>>,
    /// When the last start failed.
    failed_at: Mutex<Option<Instant>>,
}

impl Services {
    /// Services built from `settings` once first used.
    fn new(settings: ServiceSettings, sealer: EnvelopeSealer, quota: Option<BatchQuota>) -> Self {
        Self {
            settings,
            quota,
            sealer,
            api: OnceCell::new(),
            failed_at: Mutex::new(None),
        }
    }

    /// The operations, starting the services if they are not running. A
    /// failed start is retried by the first request after [`RETRY_AFTER`].
    ///
    /// # Errors
    ///
    /// Returns [`StartError`] when the services are not running and could
    /// not be started.
    pub(crate) async fn api(&self) -> Result<&Arc<FilterApi>, StartError> {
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

    /// Whether the last start failed less than [`RETRY_AFTER`] ago.
    fn cooling_down(&self) -> bool {
        self.failed_at
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some_and(|failed| failed.elapsed() < RETRY_AFTER)
    }

    /// Connect to Postgres and the byte store, open the catalogs, build the
    /// operations over a byte store counting its operations and register
    /// the metric families with the praxis recorder, which is installed by
    /// the time a request arrives.
    async fn start(&self) -> Result<Arc<FilterApi>, StartError> {
        let mut services = ServiceSet::start(&self.settings)
            .await
            .map_err(StartError::Services)?;
        if let Some(quota) = &self.quota {
            services.batch_catalog = services.batch_catalog.with_quota(quota.clone());
        }
        let files = services
            .files_over(ObservedFileStore::new(
                services.store.clone(),
                FacadeStoreObserver,
                StoreComponent::Apiserver,
            ))
            .map_err(StartError::Services)?;
        let api = services
            .api_over(self.sealer.clone(), files)
            .map_err(StartError::Services)?;
        tracing::info!(
            files = %self.settings.tables.files,
            batches = %self.settings.tables.batches,
            "batch gateway services started"
        );
        instrumentation::register();
        Ok(Arc::new(api))
    }
}

/// The services of one filter registry: filters built with equal settings
/// get the same [`Services`], which lives as long as some filter holds it.
#[derive(Clone, Default)]
pub(crate) struct SharedServices {
    /// Services handed out so far.
    entries: Arc<Mutex<Vec<Weak<Services>>>>,
}

impl SharedServices {
    /// The services for `settings`: the live ones built from equal settings,
    /// or new ones using `sealer`.
    pub(crate) fn get(
        &self,
        settings: ServiceSettings,
        sealer: EnvelopeSealer,
        quota: Option<BatchQuota>,
    ) -> Arc<Services> {
        let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        entries.retain(|services| services.strong_count() > 0);
        if let Some(services) = entries
            .iter()
            .filter_map(Weak::upgrade)
            .find(|services| services.settings == settings && services.quota == quota)
        {
            return services;
        }
        let services = Arc::new(Services::new(settings, sealer, quota));
        entries.push(Arc::downgrade(&services));
        services
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use batch_gateway_config::services::ServiceSetError;
    use serde_yaml::Value;

    use crate::{config::FilterSettings, services::SharedServices};

    fn settings(yaml: &str) -> FilterSettings {
        let entry: Value = serde_yaml::from_str(yaml).unwrap();
        FilterSettings::parse(&entry, |variable| {
            (variable == "BATCH_GATEWAY_PROXY_TOKEN").then(|| "proxy-token".to_owned())
        })
        .unwrap()
    }

    const BASE: &str = "
postgres: {url: 'postgres://u:p@127.0.0.1:1/db', ssl_mode: disable, acquire_timeout: 1}
store: {filesystem: {root: /tmp/bg}}
sealing: {enabled: false}
";

    #[test]
    fn equal_settings_share_services_until_every_holder_is_gone() {
        let shared = SharedServices::default();
        let first = settings(BASE);
        let a = shared.get(first.services, first.sealer, first.batch_quota);
        let second = settings(&format!(
            "{BASE}tenancy: {{header: x-other}}\napi: {{max_json_body_bytes: 7}}"
        ));
        let b = shared.get(second.services, second.sealer, second.batch_quota);
        assert!(
            Arc::ptr_eq(&a, &b),
            "filter-only settings must not split services"
        );

        let other = settings(&format!("{BASE}files: {{table: other_files}}"));
        let c = shared.get(other.services, other.sealer, other.batch_quota);
        assert!(!Arc::ptr_eq(&a, &c));

        let separate = SharedServices::default();
        let again = settings(BASE);
        let d = separate.get(again.services, again.sealer, again.batch_quota);
        assert!(!Arc::ptr_eq(&a, &d), "registries must not share services");

        drop((a, b));
        let fresh = settings(BASE);
        let e = shared.get(fresh.services, fresh.sealer, fresh.batch_quota);
        assert_eq!(Arc::strong_count(&e), 1);
        assert_eq!(shared.entries.lock().unwrap().len(), 2);
    }

    #[test]
    fn different_quotas_do_not_share_services() {
        let shared = SharedServices::default();
        let plain = settings(BASE);
        let a = shared.get(plain.services, plain.sealer, plain.batch_quota);
        let limited = settings(&format!(
            "{BASE}batch_quota: {{capacity: 100, reserved_tokens: 60, window_seconds: 60}}"
        ));
        let b = shared.get(limited.services, limited.sealer, limited.batch_quota);
        assert!(!Arc::ptr_eq(&a, &b));
        let same = settings(&format!(
            "{BASE}batch_quota: {{capacity: 100, reserved_tokens: 60, window_seconds: 60}}"
        ));
        let c = shared.get(same.services, same.sealer, same.batch_quota);
        assert!(Arc::ptr_eq(&b, &c));
        let changed = settings(&format!(
            "{BASE}batch_quota: {{capacity: 200, reserved_tokens: 60, window_seconds: 60}}"
        ));
        let d = shared.get(changed.services, changed.sealer, changed.batch_quota);
        assert!(!Arc::ptr_eq(&b, &d));
    }

    #[tokio::test]
    async fn failed_starts_cool_down_instead_of_retrying_every_request() {
        let shared = SharedServices::default();
        let config = settings(BASE);
        let services = shared.get(config.services, config.sealer, config.batch_quota);
        let first = services.api().await.err().unwrap();
        assert!(
            matches!(
                first,
                crate::services::StartError::Services(ServiceSetError::Postgres(_))
            ),
            "{first:?}"
        );
        let second = services.api().await.err().unwrap();
        assert!(
            matches!(second, crate::services::StartError::CoolingDown),
            "{second:?}"
        );
    }
}
