//! Worker configuration as read from the configuration file, and its
//! validated form.

use std::{collections::BTreeMap, num::NonZeroUsize, time::Duration};

use batch_gateway_core::{
    compat::Compat,
    files::model::{DEFAULT_FILE_LIFETIME_SECONDS, configured_lifetime},
    secret::Secret,
};
use serde::Deserialize;

use crate::{media::PROVIDER_METADATA_KEY, spill::parse_prefix};

/// Worker configuration. Durations are in milliseconds. An option of type
/// `Option` is compat-dependent: unset, it takes the value
/// [`WorkerCompatOptions::preset`] gives for the configured [`Compat`].
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerConfig {
    /// Batches one worker processes at a time.
    #[serde(default)]
    pub max_concurrent_batches: Option<u32>,
    /// Pause between claim attempts while there is room for more batches.
    #[serde(default)]
    pub claim_interval_ms: Option<u64>,
    /// Lifetime of a batch lease from its last renewal.
    #[serde(default)]
    pub lease_ttl_ms: Option<u64>,
    /// Pause between lease renewals; less than half the lease lifetime.
    #[serde(default)]
    pub lease_renew_interval_ms: Option<u64>,
    /// Pause between progress checks of a batch waiting for results.
    #[serde(default = "default_poll_interval_ms")]
    pub poll_interval_ms: u64,
    /// Pause before the first retry of a step that failed on a transient
    /// error; it doubles on every further failure.
    #[serde(default = "default_retry_backoff_ms")]
    pub retry_backoff_ms: u64,
    /// Longest pause between retries of a failing step, and between
    /// dispatch passes while the transport fails.
    #[serde(default = "default_max_retry_backoff_ms")]
    pub max_retry_backoff_ms: u64,
    /// How long a batch's steps may keep failing transiently before the
    /// batch is failed.
    #[serde(default = "default_step_retry_budget_ms")]
    pub step_retry_budget_ms: u64,
    /// Input file limits.
    #[serde(default)]
    pub ingest: IngestConfig,
    /// Dispatch settings.
    #[serde(default)]
    pub dispatch: DispatchConfig,
    /// Result collection settings.
    #[serde(default)]
    pub results: ResultsConfig,
    /// Output file settings.
    #[serde(default)]
    pub output: OutputConfig,
    /// Model to queue routing.
    pub routing: RoutingConfig,
    /// The llm-d-async transport.
    pub transport: TransportConfig,
    /// Wake the claim loop when a batch is created, and a running batch
    /// when its cancellation is requested, by Postgres `LISTEN` on the
    /// gateway database. Polling continues either way.
    #[serde(default)]
    pub batch_notifications: Option<bool>,
}

/// Input file limits.
#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct IngestConfig {
    /// Most request lines in one input file.
    pub max_lines: u64,
    /// Most bytes in one input line, without its line terminator.
    pub max_line_bytes: usize,
    /// Most validation errors recorded on a failed batch; ingest stops at
    /// the error that reaches it.
    pub max_recorded_errors: Option<usize>,
    /// Lines recorded per ledger insert.
    pub insert_chunk: usize,
}

impl Default for IngestConfig {
    fn default() -> Self {
        Self {
            max_lines: 50_000,
            max_line_bytes: 8 << 20,
            max_recorded_errors: None,
            insert_chunk: 1_000,
        }
    }
}

/// Dispatch settings.
#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DispatchConfig {
    /// Lines submitted per round.
    pub chunk_size: u32,
    /// Tokens a line may be given before it fails with `dispatch_failed`.
    pub max_submit_attempts: u32,
    /// Request body bytes submitted per round; a round stops after the line
    /// that reaches it.
    pub max_chunk_bytes: usize,
    /// Request body bytes kept per batch between rounds for lines whose
    /// submission is to be repeated, so the input file is not read again.
    pub body_cache_bytes: usize,
    /// Send the trace context in the request `headers` as well as in its
    /// `metadata`.
    pub trace_context_headers: Option<bool>,
    /// Authenticated tenant in async request metadata; `None` disables it.
    /// Match the quota gate's `attribute` (normally `userid`).
    pub tenant_metadata_key: Option<String>,
    /// Exact hosts a signed GCS URL in the `file` of an audio request may
    /// name; none refuses every signed URL.
    pub gcs_signed_url_hosts: Vec<String>,
}

impl Default for DispatchConfig {
    fn default() -> Self {
        Self {
            chunk_size: 500,
            max_submit_attempts: 5,
            max_chunk_bytes: 16 << 20,
            body_cache_bytes: 32 << 20,
            trace_context_headers: None,
            tenant_metadata_key: Some("userid".to_owned()),
            gcs_signed_url_hosts: vec!["storage.googleapis.com".to_owned()],
        }
    }
}

/// Result collection settings.
#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ResultsConfig {
    /// Concurrent receive loops on the shared result route.
    pub collectors: u32,
    /// Most results leased per receive.
    pub receive_batch: u32,
    /// Longest wait of one receive for its first result.
    pub receive_wait_ms: u64,
    /// Response bodies larger than this go to the byte store.
    pub spill_threshold_bytes: usize,
    /// Byte-store prefix of spilled bodies.
    pub spill_prefix: String,
}

impl Default for ResultsConfig {
    fn default() -> Self {
        Self {
            collectors: 1,
            receive_batch: 100,
            receive_wait_ms: 1_000,
            spill_threshold_bytes: 256 << 10,
            spill_prefix: "batch-results".to_owned(),
        }
    }
}

/// Output file settings.
#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct OutputConfig {
    /// Expiration of output and error files of batches that set none, in
    /// seconds; zero or less never expires.
    pub default_expires_after_seconds: i64,
    /// Ledger lines read per output page.
    pub page_size: u32,
    /// Inline response bytes read per output page; a page stops after the
    /// line that reaches it.
    pub page_bytes: u64,
}

impl Default for OutputConfig {
    fn default() -> Self {
        Self {
            default_expires_after_seconds: DEFAULT_FILE_LIFETIME_SECONDS,
            page_size: 1_000,
            page_bytes: 16 << 20,
        }
    }
}

/// Model to queue routing.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoutingConfig {
    /// Route of each model, by the `model` of the request body.
    #[serde(default)]
    pub models: BTreeMap<String, RouteConfig>,
    /// Route of lines whose model has no route of its own.
    #[serde(default)]
    pub default_route: Option<RouteConfig>,
    /// Send the batch tenant as the fairness ID of every request.
    #[serde(default)]
    pub fairness_id_from_tenant: Option<bool>,
}

/// Where requests for a model go.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct RouteConfig {
    /// llm-d-async request queue.
    pub queue: String,
    /// Inference objective sent with every request.
    #[serde(default)]
    pub inference_objective: Option<String>,
    /// Provider of the llm-d-async `gcs_file_multipart` transform, sent with
    /// audio requests whose `file` is a signed GCS URL. Without one, such
    /// requests are refused.
    #[serde(default)]
    pub provider: Option<String>,
}

/// The llm-d-async transport.
#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TransportConfig {
    /// The Redis sorted-set transport.
    Redis(RedisTransportConfig),
    /// The Postgres transport.
    Sql(SqlTransportConfig),
}

/// The Redis sorted-set transport.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RedisTransportConfig {
    /// Redis URL with credentials.
    pub url: Secret,
    /// Result route every worker replica receives from.
    pub result_queue: String,
    /// Lease of a received result.
    #[serde(default = "default_result_lease_ms")]
    pub result_lease_ms: u64,
    /// Pause between checks of an empty result route.
    #[serde(default = "default_transport_poll_ms")]
    pub reclaim_interval_ms: u64,
    /// Timeout of one Redis round trip.
    #[serde(default = "default_response_timeout_ms")]
    pub response_timeout_ms: u64,
}

/// The Postgres transport.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SqlTransportConfig {
    /// Postgres URL with credentials.
    pub url: Secret,
    /// Result route every worker replica receives from.
    pub result_queue: String,
    /// Lease of a received result.
    #[serde(default = "default_result_lease_ms")]
    pub result_lease_ms: u64,
    /// Pause between checks of an empty result route.
    #[serde(default = "default_transport_poll_ms")]
    pub poll_interval_ms: u64,
    /// Most connections of each producer pool.
    #[serde(default = "default_max_connections")]
    pub max_connections: u32,
    /// Wake result collection on the notifications an llm-d-async worker
    /// with `notify_results` sends, through one more connection. Polling
    /// continues either way.
    #[serde(default)]
    pub result_notifications: bool,
}

const fn default_poll_interval_ms() -> u64 {
    1_000
}

const fn default_retry_backoff_ms() -> u64 {
    1_000
}

const fn default_max_retry_backoff_ms() -> u64 {
    60_000
}

const fn default_step_retry_budget_ms() -> u64 {
    1_800_000
}

const fn default_result_lease_ms() -> u64 {
    300_000
}

const fn default_transport_poll_ms() -> u64 {
    1_000
}

const fn default_response_timeout_ms() -> u64 {
    5_000
}

const fn default_max_connections() -> u32 {
    8
}

/// A configuration value is unusable.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    /// The tenant metadata key is empty, invalid or reserved for tracing.
    #[error(
        "dispatch.tenant_metadata_key must use ASCII letters, digits, '.', '_' or '-', and must not be traceparent, tracestate or baggage"
    )]
    TenantMetadataKey,
    /// The tenant would overwrite the provider in request metadata.
    #[error("dispatch.tenant_metadata_key must not be `provider` when a route sets provider")]
    ProviderMetadataKey,
    /// A route names an empty provider.
    #[error("routing providers must not be empty")]
    EmptyProvider,
    /// A signed URL host is not a bare host name.
    #[error(
        "dispatch.gcs_signed_url_hosts entry `{0}` must be a host name without scheme, port, path or wildcard"
    )]
    SignedUrlHost(String),
    /// A value that must be positive is zero.
    #[error("{0} must be positive")]
    Zero(&'static str),
    /// Leases would lapse between renewals.
    #[error("lease_renew_interval_ms must be less than half of lease_ttl_ms")]
    RenewInterval,
    /// The backoff cap is below the first backoff.
    #[error("max_retry_backoff_ms must not be less than retry_backoff_ms")]
    RetryBackoff,
    /// No model and no default route is configured.
    #[error("routing must configure at least one route")]
    NoRoutes,
    /// A route or the result route names an empty queue.
    #[error("queue names must not be empty")]
    EmptyQueue,
    /// The spill prefix is empty or not a valid object path.
    #[error("results.spill_prefix must be a non-empty object path")]
    SpillPrefix,
}

/// The worker options whose value follows [`Compat`] when the
/// configuration leaves them unset, resolved.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WorkerCompatOptions {
    /// `max_concurrent_batches`.
    pub max_concurrent_batches: u32,
    /// `claim_interval_ms`.
    pub claim_interval_ms: u64,
    /// `lease_ttl_ms`.
    pub lease_ttl_ms: u64,
    /// `lease_renew_interval_ms`.
    pub lease_renew_interval_ms: u64,
    /// `batch_notifications`.
    pub batch_notifications: bool,
    /// `dispatch.trace_context_headers`.
    pub trace_context_headers: bool,
    /// `routing.fairness_id_from_tenant`.
    pub fairness_id_from_tenant: bool,
    /// `ingest.max_recorded_errors`.
    pub max_recorded_errors: usize,
}

impl WorkerCompatOptions {
    /// The value every option takes under `compat` when it is unset.
    #[must_use]
    pub const fn preset(compat: Compat) -> Self {
        match compat {
            Compat::Native => Self {
                max_concurrent_batches: 4,
                claim_interval_ms: 1_000,
                lease_ttl_ms: 60_000,
                lease_renew_interval_ms: 15_000,
                batch_notifications: true,
                trace_context_headers: true,
                fairness_id_from_tenant: true,
                max_recorded_errors: 100,
            },
            Compat::Go => Self {
                max_concurrent_batches: 5,
                claim_interval_ms: 5_000,
                lease_ttl_ms: 300_000,
                lease_renew_interval_ms: 120_000,
                batch_notifications: false,
                trace_context_headers: false,
                fairness_id_from_tenant: false,
                max_recorded_errors: 1,
            },
        }
    }
}

/// A worker configuration checked and resolved for one [`Compat`].
#[derive(Clone, Debug)]
pub struct ValidatedWorker {
    /// The configuration.
    config: WorkerConfig,
    /// Its compat-dependent options, resolved.
    options: WorkerCompatOptions,
    /// Its timing and limits.
    settings: Settings,
}

impl ValidatedWorker {
    /// The configuration it was validated from.
    #[must_use]
    pub const fn config(&self) -> &WorkerConfig {
        &self.config
    }

    /// The compat-dependent options, resolved.
    #[must_use]
    pub const fn options(&self) -> &WorkerCompatOptions {
        &self.options
    }

    /// The timing and limits.
    pub(crate) const fn settings(&self) -> &Settings {
        &self.settings
    }
}

/// Validated input limits.
#[derive(Clone, Debug)]
pub(crate) struct IngestLimits {
    /// Most request lines.
    pub(crate) max_lines: u64,
    /// Most bytes in one line.
    pub(crate) max_line_bytes: usize,
    /// Most recorded validation errors.
    pub(crate) max_recorded_errors: usize,
    /// Lines per ledger insert.
    pub(crate) insert_chunk: usize,
}

/// Validated timing and limits.
#[derive(Clone, Debug)]
pub(crate) struct Settings {
    /// Batches processed at a time.
    pub(crate) max_concurrent_batches: NonZeroUsize,
    /// Pause between claims.
    pub(crate) claim_interval: Duration,
    /// Lease lifetime.
    pub(crate) lease_ttl: Duration,
    /// Pause between renewals.
    pub(crate) renew_interval: Duration,
    /// Pause between progress checks.
    pub(crate) poll_interval: Duration,
    /// Pause before retrying a failed step.
    pub(crate) retry_backoff: Duration,
    /// Longest pause between retries.
    pub(crate) max_retry_backoff: Duration,
    /// How long steps may keep failing before the batch fails.
    pub(crate) step_retry_budget: Duration,
    /// Input limits.
    pub(crate) ingest: IngestLimits,
    /// Lines per dispatch round.
    pub(crate) chunk_size: u32,
    /// Tokens per line.
    pub(crate) max_submit_attempts: u32,
    /// Body bytes per dispatch round.
    pub(crate) max_chunk_bytes: usize,
    /// Body bytes cached per batch between rounds.
    pub(crate) body_cache_bytes: usize,
    /// Copy the trace context into request headers.
    pub(crate) trace_context_headers: bool,
    /// Metadata attribute carrying the authenticated tenant.
    pub(crate) tenant_metadata_key: Option<String>,
    /// Hosts signed GCS URLs may name.
    pub(crate) gcs_signed_url_hosts: Vec<String>,
    /// Send the tenant as fairness ID.
    pub(crate) fairness_id_from_tenant: bool,
    /// Receive loops.
    pub(crate) collectors: u32,
    /// Results per receive.
    pub(crate) receive_batch: NonZeroUsize,
    /// Receive wait.
    pub(crate) receive_wait: Duration,
    /// Spill threshold.
    pub(crate) spill_threshold: usize,
    /// Default output expiration; `None` never expires.
    pub(crate) output_expiration: Option<Duration>,
    /// Ledger lines per output page.
    pub(crate) page_size: u32,
    /// Inline bytes per output page.
    pub(crate) page_bytes: u64,
    /// Lease of a received result.
    pub(crate) result_lease: Duration,
}

/// `value` if it is positive.
fn positive<T: Default + PartialEq>(value: T, name: &'static str) -> Result<T, ConfigError> {
    if value == T::default() {
        Err(ConfigError::Zero(name))
    } else {
        Ok(value)
    }
}

impl WorkerConfig {
    /// The compat-dependent options: each one's configured value, or the
    /// `compat` preset when it is unset.
    #[must_use]
    pub fn compat_options(&self, compat: Compat) -> WorkerCompatOptions {
        let preset = WorkerCompatOptions::preset(compat);
        WorkerCompatOptions {
            max_concurrent_batches: self
                .max_concurrent_batches
                .unwrap_or(preset.max_concurrent_batches),
            claim_interval_ms: self.claim_interval_ms.unwrap_or(preset.claim_interval_ms),
            lease_ttl_ms: self.lease_ttl_ms.unwrap_or(preset.lease_ttl_ms),
            lease_renew_interval_ms: self
                .lease_renew_interval_ms
                .unwrap_or(preset.lease_renew_interval_ms),
            batch_notifications: self
                .batch_notifications
                .unwrap_or(preset.batch_notifications),
            trace_context_headers: self
                .dispatch
                .trace_context_headers
                .unwrap_or(preset.trace_context_headers),
            fairness_id_from_tenant: self
                .routing
                .fairness_id_from_tenant
                .unwrap_or(preset.fairness_id_from_tenant),
            max_recorded_errors: self
                .ingest
                .max_recorded_errors
                .unwrap_or(preset.max_recorded_errors),
        }
    }

    /// Resolve the compat-dependent options for `compat` and check every
    /// setting without opening anything.
    ///
    /// # Errors
    ///
    /// Returns the first unusable setting as a [`ConfigError`].
    pub fn validate(&self, compat: Compat) -> Result<ValidatedWorker, ConfigError> {
        let options = self.compat_options(compat);
        Ok(ValidatedWorker {
            settings: self.settings(&options)?,
            options,
            config: self.clone(),
        })
    }

    /// Validate the timing and limits with the compat-dependent options
    /// resolved to `options`.
    fn settings(&self, options: &WorkerCompatOptions) -> Result<Settings, ConfigError> {
        if let Some(key) = &self.dispatch.tenant_metadata_key
            && (key.is_empty()
                || !key
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
                || ["traceparent", "tracestate", "baggage"]
                    .iter()
                    .any(|reserved| key.eq_ignore_ascii_case(reserved)))
        {
            return Err(ConfigError::TenantMetadataKey);
        }
        let lease_ttl = Duration::from_millis(positive(options.lease_ttl_ms, "lease_ttl_ms")?);
        let renew_interval = Duration::from_millis(positive(
            options.lease_renew_interval_ms,
            "lease_renew_interval_ms",
        )?);
        if renew_interval.saturating_mul(2) >= lease_ttl {
            return Err(ConfigError::RenewInterval);
        }
        let retry_backoff =
            Duration::from_millis(positive(self.retry_backoff_ms, "retry_backoff_ms")?);
        let max_retry_backoff = Duration::from_millis(self.max_retry_backoff_ms);
        if max_retry_backoff < retry_backoff {
            return Err(ConfigError::RetryBackoff);
        }
        positive(self.ingest.max_lines, "ingest.max_lines")?;
        positive(self.ingest.max_line_bytes, "ingest.max_line_bytes")?;
        positive(options.max_recorded_errors, "ingest.max_recorded_errors")?;
        positive(self.ingest.insert_chunk, "ingest.insert_chunk")?;
        positive(
            self.results.spill_threshold_bytes,
            "results.spill_threshold_bytes",
        )?;
        if self.routing.models.is_empty() && self.routing.default_route.is_none() {
            return Err(ConfigError::NoRoutes);
        }
        if self
            .routing
            .default_route
            .iter()
            .chain(self.routing.models.values())
            .any(|route| route.queue.is_empty())
        {
            return Err(ConfigError::EmptyQueue);
        }
        let mut providers = self
            .routing
            .default_route
            .iter()
            .chain(self.routing.models.values())
            .filter_map(|route| route.provider.as_deref())
            .peekable();
        if providers.peek().is_some()
            && self
                .dispatch
                .tenant_metadata_key
                .as_deref()
                .is_some_and(|key| key.eq_ignore_ascii_case(PROVIDER_METADATA_KEY))
        {
            return Err(ConfigError::ProviderMetadataKey);
        }
        if providers.any(str::is_empty) {
            return Err(ConfigError::EmptyProvider);
        }
        if let Some(host) = self.dispatch.gcs_signed_url_hosts.iter().find(|host| {
            host.is_empty()
                || !host
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
        }) {
            return Err(ConfigError::SignedUrlHost(host.clone()));
        }
        let (result_queue, result_lease_ms) = match &self.transport {
            TransportConfig::Redis(redis) => (&redis.result_queue, redis.result_lease_ms),
            TransportConfig::Sql(sql) => (&sql.result_queue, sql.result_lease_ms),
        };
        if result_queue.is_empty() {
            return Err(ConfigError::EmptyQueue);
        }
        parse_prefix(&self.results.spill_prefix)?;
        let non_zero = |value: u32, name: &'static str| {
            usize::try_from(positive(value, name)?)
                .ok()
                .and_then(NonZeroUsize::new)
                .ok_or(ConfigError::Zero(name))
        };
        Ok(Settings {
            max_concurrent_batches: non_zero(
                options.max_concurrent_batches,
                "max_concurrent_batches",
            )?,
            claim_interval: Duration::from_millis(positive(
                options.claim_interval_ms,
                "claim_interval_ms",
            )?),
            lease_ttl,
            renew_interval,
            poll_interval: Duration::from_millis(positive(
                self.poll_interval_ms,
                "poll_interval_ms",
            )?),
            retry_backoff,
            max_retry_backoff,
            step_retry_budget: Duration::from_millis(positive(
                self.step_retry_budget_ms,
                "step_retry_budget_ms",
            )?),
            ingest: IngestLimits {
                max_lines: self.ingest.max_lines,
                max_line_bytes: self.ingest.max_line_bytes,
                max_recorded_errors: options.max_recorded_errors,
                insert_chunk: self.ingest.insert_chunk,
            },
            chunk_size: positive(self.dispatch.chunk_size, "dispatch.chunk_size")?,
            max_submit_attempts: positive(
                self.dispatch.max_submit_attempts,
                "dispatch.max_submit_attempts",
            )?,
            max_chunk_bytes: positive(self.dispatch.max_chunk_bytes, "dispatch.max_chunk_bytes")?,
            body_cache_bytes: self.dispatch.body_cache_bytes,
            trace_context_headers: options.trace_context_headers,
            tenant_metadata_key: self.dispatch.tenant_metadata_key.clone(),
            gcs_signed_url_hosts: self.dispatch.gcs_signed_url_hosts.clone(),
            fairness_id_from_tenant: options.fairness_id_from_tenant,
            collectors: positive(self.results.collectors, "results.collectors")?,
            receive_batch: non_zero(self.results.receive_batch, "results.receive_batch")?,
            receive_wait: Duration::from_millis(positive(
                self.results.receive_wait_ms,
                "results.receive_wait_ms",
            )?),
            spill_threshold: self.results.spill_threshold_bytes,
            output_expiration: configured_lifetime(self.output.default_expires_after_seconds),
            page_size: positive(self.output.page_size, "output.page_size")?,
            page_bytes: positive(self.output.page_bytes, "output.page_bytes")?,
            result_lease: Duration::from_millis(positive(
                result_lease_ms,
                "transport.result_lease_ms",
            )?),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use batch_gateway_core::compat::Compat;

    use crate::config::{
        ConfigError, Settings, TransportConfig, WorkerCompatOptions, WorkerConfig,
    };

    fn parse(yaml_json: serde_json::Value) -> Result<WorkerConfig, serde_json::Error> {
        serde_json::from_value(yaml_json)
    }

    fn settings_of(config: &WorkerConfig, compat: Compat) -> Result<Settings, ConfigError> {
        config
            .validate(compat)
            .map(|validated| validated.settings().clone())
    }

    fn minimal() -> serde_json::Value {
        serde_json::json!({
            "routing": {"models": {"m": {"queue": "q"}}},
            "transport": {"kind": "redis", "url": "redis://h/0", "result_queue": "r"},
        })
    }

    #[test]
    fn defaults_apply_and_validate() {
        let config = parse(minimal()).unwrap();
        let settings = settings_of(&config, Compat::Native).unwrap();
        assert_eq!(settings.max_concurrent_batches.get(), 4);
        assert_eq!(settings.lease_ttl, Duration::from_secs(60));
        assert_eq!(settings.renew_interval, Duration::from_secs(15));
        assert_eq!(settings.claim_interval, Duration::from_secs(1));
        assert_eq!(settings.poll_interval, Duration::from_secs(1));
        assert_eq!(settings.retry_backoff, Duration::from_secs(1));
        assert_eq!(settings.max_retry_backoff, Duration::from_secs(60));
        assert_eq!(settings.step_retry_budget, Duration::from_secs(1_800));
        assert_eq!(settings.max_chunk_bytes, 16 << 20);
        assert_eq!(settings.body_cache_bytes, 32 << 20);
        assert_eq!(settings.page_bytes, 16 << 20);
        assert_eq!(settings.ingest.max_lines, 50_000);
        assert_eq!(settings.ingest.max_line_bytes, 8 << 20);
        assert_eq!(settings.ingest.max_recorded_errors, 100);
        assert_eq!(settings.chunk_size, 500);
        assert_eq!(settings.max_submit_attempts, 5);
        assert!(settings.trace_context_headers);
        assert!(settings.fairness_id_from_tenant);
        assert_eq!(settings.collectors, 1);
        assert_eq!(settings.receive_batch.get(), 100);
        assert_eq!(settings.spill_threshold, 256 << 10);
        assert_eq!(
            settings.output_expiration,
            Some(Duration::from_secs(7_776_000))
        );
        for never in [0, -1] {
            let mut value = minimal();
            value["output"] = serde_json::json!({"default_expires_after_seconds": never});
            let settings = settings_of(&parse(value).unwrap(), Compat::Native).unwrap();
            assert_eq!(settings.output_expiration, None, "{never}");
        }
        assert_eq!(config.routing.fairness_id_from_tenant, None);
        assert_eq!(config.batch_notifications, None);
        let validated = config.validate(Compat::Native).unwrap();
        assert!(validated.options().batch_notifications);
        assert!(validated.options().fairness_id_from_tenant);
        let mut value = minimal();
        value["transport"] =
            serde_json::json!({"kind": "sql", "url": "postgres://h/db", "result_queue": "r"});
        let TransportConfig::Sql(sql) = parse(value.clone()).unwrap().transport else {
            panic!("sql transport");
        };
        assert!(!sql.result_notifications);
        value["transport"]["result_notifications"] = true.into();
        let TransportConfig::Sql(sql) = parse(value).unwrap().transport else {
            panic!("sql transport");
        };
        assert!(sql.result_notifications);
        let TransportConfig::Redis(redis) = &config.transport else {
            panic!("redis transport");
        };
        assert_eq!(redis.result_lease_ms, 300_000);
        assert_eq!(redis.url.expose(), "redis://h/0");
        assert!(!format!("{config:?}").contains("redis://h/0"));
    }

    #[test]
    fn providers_and_signed_url_hosts_are_validated() {
        let with = |provider: &str, key: &str, hosts: &[&str]| {
            let mut value = minimal();
            value["routing"]["models"]["m"]["provider"] = provider.into();
            value["dispatch"] =
                serde_json::json!({"tenant_metadata_key": key, "gcs_signed_url_hosts": hosts});
            settings_of(&parse(value).unwrap(), Compat::Native)
        };
        assert_eq!(
            settings_of(&parse(minimal()).unwrap(), Compat::Native)
                .unwrap()
                .gcs_signed_url_hosts,
            ["storage.googleapis.com"]
        );
        let hosts = ["bkt.storage.googleapis.com"];
        assert_eq!(
            with("whisper", "userid", &hosts)
                .unwrap()
                .gcs_signed_url_hosts,
            hosts
        );
        assert!(with("whisper", "userid", &[]).is_ok());
        assert!(matches!(
            with("", "userid", &hosts),
            Err(ConfigError::EmptyProvider)
        ));
        assert!(matches!(
            with("whisper", "Provider", &hosts),
            Err(ConfigError::ProviderMetadataKey)
        ));
        for host in ["", "https://h", "h:443", "h/b", "*.h", "h h", "h?x", "u@h"] {
            assert!(
                matches!(with("whisper", "userid", &[host]), Err(ConfigError::SignedUrlHost(bad)) if bad == host),
                "{host}"
            );
        }
    }

    #[test]
    fn compat_presets_the_unset_options_and_explicit_values_win() {
        let native = WorkerCompatOptions {
            max_concurrent_batches: 4,
            claim_interval_ms: 1_000,
            lease_ttl_ms: 60_000,
            lease_renew_interval_ms: 15_000,
            batch_notifications: true,
            trace_context_headers: true,
            fairness_id_from_tenant: true,
            max_recorded_errors: 100,
        };
        let go = WorkerCompatOptions {
            max_concurrent_batches: 5,
            claim_interval_ms: 5_000,
            lease_ttl_ms: 300_000,
            lease_renew_interval_ms: 120_000,
            batch_notifications: false,
            trace_context_headers: false,
            fairness_id_from_tenant: false,
            max_recorded_errors: 1,
        };
        assert_eq!(WorkerCompatOptions::preset(Compat::Native), native);
        assert_eq!(WorkerCompatOptions::preset(Compat::Go), go);
        let unset = parse(minimal()).unwrap();
        for (compat, expected) in [(Compat::Native, native), (Compat::Go, go)] {
            assert_eq!(unset.compat_options(compat), expected);
            let validated = unset.validate(compat).unwrap();
            assert_eq!(*validated.options(), expected);
            let settings = validated.settings();
            assert_eq!(
                settings.max_concurrent_batches.get(),
                usize::try_from(expected.max_concurrent_batches).unwrap()
            );
            assert_eq!(
                settings.claim_interval,
                Duration::from_millis(expected.claim_interval_ms)
            );
            assert_eq!(
                settings.lease_ttl,
                Duration::from_millis(expected.lease_ttl_ms)
            );
            assert_eq!(
                settings.renew_interval,
                Duration::from_millis(expected.lease_renew_interval_ms)
            );
            assert_eq!(
                settings.trace_context_headers,
                expected.trace_context_headers
            );
            assert_eq!(
                settings.fairness_id_from_tenant,
                expected.fairness_id_from_tenant
            );
            assert_eq!(
                settings.ingest.max_recorded_errors,
                expected.max_recorded_errors
            );
        }

        let mut value = minimal();
        value["max_concurrent_batches"] = 2.into();
        value["claim_interval_ms"] = 700.into();
        value["lease_ttl_ms"] = 40_000.into();
        value["lease_renew_interval_ms"] = 9_000.into();
        value["batch_notifications"] = true.into();
        value["dispatch"] = serde_json::json!({"trace_context_headers": true});
        value["routing"]["fairness_id_from_tenant"] = true.into();
        value["ingest"] = serde_json::json!({"max_recorded_errors": 7});
        let explicit = WorkerCompatOptions {
            max_concurrent_batches: 2,
            claim_interval_ms: 700,
            lease_ttl_ms: 40_000,
            lease_renew_interval_ms: 9_000,
            batch_notifications: true,
            trace_context_headers: true,
            fairness_id_from_tenant: true,
            max_recorded_errors: 7,
        };
        let set = parse(value).unwrap();
        for compat in [Compat::Native, Compat::Go] {
            assert_eq!(set.compat_options(compat), explicit, "{compat}");
            assert_eq!(*set.validate(compat).unwrap().options(), explicit);
        }

        let mut value = minimal();
        value["batch_notifications"] = false.into();
        value["dispatch"] = serde_json::json!({"trace_context_headers": false});
        value["routing"]["fairness_id_from_tenant"] = false.into();
        let off = parse(value).unwrap().compat_options(Compat::Native);
        assert_eq!(
            off,
            WorkerCompatOptions {
                batch_notifications: false,
                trace_context_headers: false,
                fairness_id_from_tenant: false,
                ..native
            }
        );

        let mut value = minimal();
        value["lease_ttl_ms"] = 200_000.into();
        let error = parse(value).unwrap().validate(Compat::Go).unwrap_err();
        assert!(
            matches!(error, ConfigError::RenewInterval),
            "the go renewal interval is checked against an explicit lease: {error}"
        );
        let mut value = minimal();
        value["ingest"] = serde_json::json!({"max_recorded_errors": 0});
        let error = parse(value).unwrap().validate(Compat::Go).unwrap_err();
        assert!(error.to_string().contains("max_recorded_errors"), "{error}");
    }

    #[test]
    fn unknown_fields_are_rejected() {
        let mut value = minimal();
        value["lease_ttl"] = 5.into();
        assert!(parse(value).is_err());
        let mut value = minimal();
        value["ingest"] = serde_json::json!({"max_lines": 1, "bogus": 1});
        assert!(parse(value).is_err());
        let mut value = minimal();
        value["transport"]["bogus"] = 1.into();
        assert!(parse(value).is_err());
        let mut value = minimal();
        value["routing"]["models"]["m"]["bogus"] = 1.into();
        assert!(parse(value).is_err());
        let mut value = minimal();
        value["transport"]["kind"] = "kafka".into();
        assert!(parse(value).is_err());
    }

    #[test]
    fn tenant_metadata_keys_are_validated() {
        for compat in [Compat::Native, Compat::Go] {
            let defaults = settings_of(&parse(minimal()).unwrap(), compat).unwrap();
            assert_eq!(defaults.tenant_metadata_key.as_deref(), Some("userid"));
            for key in [serde_json::Value::Null, serde_json::json!("tenant.id-1")] {
                let mut value = minimal();
                value["dispatch"] = serde_json::json!({"tenant_metadata_key": key});
                let settings = settings_of(&parse(value).unwrap(), compat).unwrap();
                assert_eq!(settings.tenant_metadata_key.as_deref(), key.as_str());
            }
        }
        for key in [
            "",
            "tenant id",
            "tenant\n",
            "租户",
            "traceparent",
            "TraceState",
            "baggage",
        ] {
            let mut value = minimal();
            value["dispatch"] = serde_json::json!({"tenant_metadata_key": key});
            assert!(
                matches!(
                    settings_of(&parse(value).unwrap(), Compat::Native),
                    Err(ConfigError::TenantMetadataKey)
                ),
                "{key:?}"
            );
        }
    }

    #[test]
    fn invalid_values_are_rejected() {
        let cases: [(&str, serde_json::Value, &str); 11] = [
            ("lease_ttl_ms", 0.into(), "lease_ttl_ms must be positive"),
            ("max_retry_backoff_ms", 10.into(), "max_retry_backoff_ms"),
            ("step_retry_budget_ms", 0.into(), "step_retry_budget_ms"),
            (
                "dispatch",
                serde_json::json!({"max_chunk_bytes": 0}),
                "max_chunk_bytes",
            ),
            ("output", serde_json::json!({"page_bytes": 0}), "page_bytes"),
            ("lease_renew_interval_ms", 30_000.into(), "less than half"),
            ("max_concurrent_batches", 0.into(), "max_concurrent_batches"),
            ("poll_interval_ms", 0.into(), "poll_interval_ms"),
            ("routing", serde_json::json!({}), "at least one route"),
            (
                "routing",
                serde_json::json!({"default_route": {"queue": ""}}),
                "queue names",
            ),
            (
                "dispatch",
                serde_json::json!({"chunk_size": 0}),
                "chunk_size",
            ),
        ];
        for (field, value, message) in cases {
            let mut config = minimal();
            config[field] = value;
            let error: ConfigError =
                settings_of(&parse(config).unwrap(), Compat::Native).unwrap_err();
            assert!(error.to_string().contains(message), "{field}: {error}");
        }
    }

    #[test]
    fn validate_checks_the_transport_and_spill_settings() {
        parse(minimal()).unwrap().validate(Compat::Native).unwrap();
        let cases = [
            (
                serde_json::json!({"result_queue": ""}),
                serde_json::Value::Null,
                "queue names",
            ),
            (
                serde_json::json!({"result_lease_ms": 0}),
                serde_json::Value::Null,
                "transport.result_lease_ms must be positive",
            ),
            (
                serde_json::json!({}),
                serde_json::json!({"spill_prefix": ""}),
                "spill_prefix",
            ),
            (
                serde_json::json!({}),
                serde_json::json!({"spill_prefix": "a//b"}),
                "spill_prefix",
            ),
        ];
        for (transport, results, message) in cases {
            let mut config = minimal();
            for (key, value) in transport.as_object().unwrap() {
                config["transport"][key] = value.clone();
            }
            if !results.is_null() {
                config["results"] = results;
            }
            let error = parse(config).unwrap().validate(Compat::Native).unwrap_err();
            assert!(error.to_string().contains(message), "{message}: {error}");
        }
    }

    #[test]
    fn sql_transport_parses() {
        let mut value = minimal();
        value["transport"] = serde_json::json!({
            "kind": "sql",
            "url": "postgres://u:p@h/db",
            "result_queue": "r",
            "max_connections": 2,
        });
        let config = parse(value).unwrap();
        let TransportConfig::Sql(sql) = &config.transport else {
            panic!("sql transport");
        };
        assert_eq!(sql.max_connections, 2);
        assert_eq!(sql.poll_interval_ms, 1_000);
    }
}
