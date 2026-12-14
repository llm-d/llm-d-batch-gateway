//! The YAML configuration file: schema and defaults, secret overrides from
//! the environment, and validation into typed settings.
//!
//! The `tenancy`, `postgres`, `store`, `files`, `batches` and `sealing`
//! sections and the `api` request limits are the ones of
//! [`batch_gateway_config`], shared with the praxis filters.
//!
//! Secrets can stay out of the file: the variables of
//! [`batch_gateway_config::secrets`] replace the shared secret settings, and
//! these replace the worker transport URL. The proxy token of the api role
//! has no setting: it is read only from `BATCH_GATEWAY_PROXY_TOKEN` or its
//! `_FILE` form. The `_FILE` form names a file
//! whose content is the secret, with one trailing newline removed. Setting
//! both forms of one variable is an error, and an override of a
//! `worker.transport` secret requires the matching kind in the file.
//!
//! | Variable | Setting |
//! |---|---|
//! | `BATCH_GATEWAY_WORKER_REDIS_URL` | `worker.transport.url` of kind `redis` |
//! | `BATCH_GATEWAY_WORKER_SQL_URL` | `worker.transport.url` of kind `sql` |

use std::{
    collections::BTreeSet,
    net::SocketAddr,
    path::{Path, PathBuf},
    time::Duration,
};

use batch_gateway_config::{
    secrets::{self, PROXY_TOKEN_VARIABLE, SHARED_SECRET_OVERRIDES, SecretError, SecretOverride},
    sections::{self, ApiLimits, SharedConfig, SharedConfigError, SharedSettings},
};
use batch_gateway_core::{api::owner::Tenancy, compat::Compat};
use batch_gateway_worker::config::{
    ConfigError as WorkerConfigError, ValidatedWorker, WorkerConfig,
};
use serde::Deserialize;
use serde_yaml::Value;

/// A process role.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    /// Serve the Files and Batch HTTP API.
    Api,
    /// Process batches.
    Worker,
    /// Run the garbage collection sweeps.
    Gc,
}

impl Role {
    /// The role name as written in the configuration.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Api => "api",
            Self::Worker => "worker",
            Self::Gc => "gc",
        }
    }
}

/// The whole configuration file.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Roles this process runs; at least one.
    pub roles: BTreeSet<Role>,
    /// The API listener.
    #[serde(default)]
    pub api: ApiConfig,
    /// The health, readiness and metrics listener.
    #[serde(default)]
    pub observability: ObservabilityConfig,
    /// The garbage collection role.
    #[serde(default)]
    pub gc: GcConfig,
    /// The worker role, and the worker sweeps of the gc role. Required by
    /// the worker role.
    #[serde(default)]
    pub worker: Option<WorkerConfig>,
    /// Log output.
    #[serde(default)]
    pub logging: LoggingConfig,
    /// Trace export.
    #[serde(default)]
    pub tracing: TracingConfig,
    /// The `tenancy`, `postgres`, `store`, `files`, `batches` and `sealing`
    /// sections.
    #[serde(flatten)]
    pub shared: SharedConfig,
}

/// Settings of the API listener.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields, default)]
pub struct ApiConfig {
    /// Listen address.
    pub listen: SocketAddr,
    /// Seconds between a shutdown signal and the listeners closing, while
    /// `/ready` reports not ready and requests are still accepted.
    #[serde(with = "batch_gateway_config::seconds")]
    pub shutdown_delay: Duration,
    /// Seconds in-flight requests may take to finish after a shutdown
    /// signal.
    #[serde(with = "batch_gateway_config::seconds")]
    pub shutdown_timeout: Duration,
    /// Connection handling.
    pub connections: ConnectionsConfig,
    /// TLS; plaintext when unset.
    pub tls: Option<TlsConfig>,
    /// Request timeout and JSON body limit.
    #[serde(flatten)]
    pub limits: ApiLimits,
}

impl Default for ApiConfig {
    fn default() -> Self {
        Self {
            listen: SocketAddr::from(([0, 0, 0, 0], 8000)),
            shutdown_delay: Duration::from_secs(5),
            shutdown_timeout: Duration::from_secs(30),
            connections: ConnectionsConfig::default(),
            tls: None,
            limits: ApiLimits::default(),
        }
    }
}

/// Connection handling of a listener. Durations are seconds.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields, default)]
pub struct ConnectionsConfig {
    /// Time a client has to send a complete request head, counted from the
    /// connection opening and, on a kept-alive HTTP/1 connection, from the
    /// end of the previous response; the connection is closed past it.
    #[serde(with = "batch_gateway_config::seconds")]
    pub header_read_timeout: Duration,
    /// Connections served at once; further connections wait in the accept
    /// backlog.
    pub max_connections: u32,
    /// Time between HTTP/2 keep-alive pings on an idle connection; 0
    /// disables them.
    #[serde(with = "batch_gateway_config::seconds")]
    pub http2_keep_alive_interval: Duration,
    /// Time to wait for the answer to an HTTP/2 keep-alive ping before
    /// closing the connection.
    #[serde(with = "batch_gateway_config::seconds")]
    pub http2_keep_alive_timeout: Duration,
}

impl Default for ConnectionsConfig {
    fn default() -> Self {
        Self {
            header_read_timeout: Duration::from_secs(30),
            max_connections: 1024,
            http2_keep_alive_interval: Duration::from_secs(20),
            http2_keep_alive_timeout: Duration::from_secs(20),
        }
    }
}

/// TLS of a listener.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct TlsConfig {
    /// PEM certificate chain, leaf first.
    pub cert_file: PathBuf,
    /// PEM private key of the leaf certificate.
    pub key_file: PathBuf,
    /// Oldest accepted protocol version.
    #[serde(default)]
    pub min_version: TlsVersion,
    /// PEM CA bundle; when set, clients must present a certificate it
    /// verifies.
    #[serde(default)]
    pub client_ca_file: Option<PathBuf>,
    /// Seconds a client has to complete the handshake.
    #[serde(
        default = "default_handshake_timeout",
        with = "batch_gateway_config::seconds"
    )]
    pub handshake_timeout: Duration,
}

/// Seconds a TLS handshake may take unless configured.
const fn default_handshake_timeout() -> Duration {
    Duration::from_secs(10)
}

/// A TLS protocol version.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
pub enum TlsVersion {
    /// TLS 1.2.
    #[default]
    #[serde(rename = "1.2")]
    Tls12,
    /// TLS 1.3.
    #[serde(rename = "1.3")]
    Tls13,
}

/// Settings of the observability listener.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields, default)]
pub struct ObservabilityConfig {
    /// Listen address of `/health`, `/ready` and `/metrics`.
    pub listen: SocketAddr,
    /// Seconds the readiness probe waits for Postgres.
    #[serde(with = "batch_gateway_config::seconds")]
    pub readiness_timeout: Duration,
    /// Cached durable progress collection, run only by a GC role.
    pub progress: ProgressConfig,
    /// Connection handling.
    pub connections: ConnectionsConfig,
    /// TLS; plaintext when unset.
    pub tls: Option<TlsConfig>,
}

impl Default for ObservabilityConfig {
    fn default() -> Self {
        Self {
            listen: SocketAddr::from(([0, 0, 0, 0], 9090)),
            readiness_timeout: Duration::from_secs(2),
            progress: ProgressConfig::default(),
            connections: ConnectionsConfig::default(),
            tls: None,
        }
    }
}

/// Settings of the independent, read-only progress collector.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields, default)]
pub struct ProgressConfig {
    /// Collect on processes running GC; other roles never query progress.
    pub enabled: bool,
    /// Seconds between snapshots.
    #[serde(with = "batch_gateway_config::seconds")]
    pub interval: Duration,
    /// Seconds allowed for acquisition and collection; SQL also has a 5 s limit.
    #[serde(with = "batch_gateway_config::seconds")]
    pub timeout: Duration,
}

impl Default for ProgressConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            interval: Duration::from_secs(30),
            timeout: Duration::from_secs(10),
        }
    }
}

/// Settings of the garbage collection role.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields, default)]
pub struct GcConfig {
    /// Seconds between sweep passes; unset follows `compat`.
    #[serde(with = "batch_gateway_config::seconds::option")]
    pub interval: Option<Duration>,
    /// Seconds a batch finalization attempt is left alone before the output
    /// and error files it wrote that the batch does not reference are
    /// deleted; greater than `files.system_write_timeout`.
    #[serde(with = "batch_gateway_config::seconds")]
    pub orphaned_output_grace: Duration,
    /// Terminal batches and finalization attempts each worker sweep handles
    /// per pass.
    pub worker_sweep_limit: u32,
}

impl Default for GcConfig {
    fn default() -> Self {
        Self {
            interval: None,
            orphaned_output_grace: Duration::from_secs(7_200),
            worker_sweep_limit: 100,
        }
    }
}

/// Log line format.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum LogFormat {
    /// One JSON object per line.
    #[default]
    Json,
    /// Human-readable text.
    Text,
}

/// Log output settings.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields, default)]
pub struct LoggingConfig {
    /// Line format.
    pub format: LogFormat,
    /// `tracing_subscriber` filter directive such as `info` or
    /// `batch_gateway=debug,info`; `RUST_LOG` replaces it when set.
    pub level: String,
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            format: LogFormat::Json,
            level: "info".to_owned(),
        }
    }
}

/// Trace export settings.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields, default)]
pub struct TracingConfig {
    /// OTLP gRPC endpoint such as `http://collector:4317`; spans are not
    /// exported when unset.
    pub otlp_endpoint: Option<String>,
    /// `service.name` resource attribute of exported spans.
    pub service_name: String,
    /// Which spans are recorded and exported.
    pub sampler: SamplerConfig,
}

impl Default for TracingConfig {
    fn default() -> Self {
        Self {
            otlp_endpoint: None,
            service_name: "batch-gateway".to_owned(),
            sampler: SamplerConfig::AlwaysOn {},
        }
    }
}

/// The span sampler. Whatever it decides, trace context still propagates:
/// a span that is not sampled passes on its trace ID with the sampled flag
/// cleared.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SamplerConfig {
    /// Sample every span, whatever the sampled flag of a client's
    /// `traceparent`. The default.
    AlwaysOn {},
    /// Follow the sampled flag of a remote parent; sample a share `ratio`
    /// of traces this process starts.
    ParentBasedRatio {
        /// Share of new traces sampled.
        ratio: SampleRatio,
    },
    /// Sample a share `ratio` of traces by trace ID, whatever the parent
    /// decided.
    Ratio {
        /// Share of traces sampled.
        ratio: SampleRatio,
    },
}

/// A sampling ratio from 0 to 1.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, PartialOrd)]
#[serde(try_from = "f64")]
pub struct SampleRatio(f64);

impl SampleRatio {
    /// The ratio.
    #[must_use]
    pub const fn get(self) -> f64 {
        self.0
    }
}

impl TryFrom<f64> for SampleRatio {
    type Error = InvalidSampleRatio;

    fn try_from(ratio: f64) -> Result<Self, Self::Error> {
        if (0.0..=1.0).contains(&ratio) {
            Ok(Self(ratio))
        } else {
            Err(InvalidSampleRatio(ratio))
        }
    }
}

/// A sampling ratio is outside 0 to 1, or not a number.
#[derive(Clone, Copy, Debug, PartialEq, thiserror::Error)]
#[error("sampling ratio {0} is not between 0 and 1")]
pub struct InvalidSampleRatio(f64);

/// `gc.interval` when it is unset, by [`Compat`].
#[must_use]
pub const fn gc_interval_preset(compat: Compat) -> Duration {
    match compat {
        Compat::Native => Duration::from_secs(60),
        Compat::Go => Duration::from_secs(3_600),
    }
}

/// Values derived from a [`Config`] during validation.
#[derive(Clone, Debug)]
pub struct Validated {
    /// The shared settings, with the configured compat mode.
    pub shared: SharedSettings,
    /// Time between gc sweep passes.
    pub gc_interval: Duration,
    /// Owner resolution, when the api role runs.
    pub tenancy: Option<Tenancy>,
    /// The worker settings, when the worker role runs.
    pub worker: Option<ValidatedWorker>,
    /// The worker sweeps, when the gc role runs and a worker is configured.
    pub worker_gc: Option<WorkerGcSettings>,
}

/// Settings of the gc role's sweeps of what batch workers leave behind.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WorkerGcSettings {
    /// Byte-store prefix of spilled response bodies.
    pub spill_prefix: String,
    /// Age of a finalization attempt before its files are examined.
    pub orphaned_output_grace: Duration,
    /// Items each sweep handles per pass.
    pub limit: u32,
}

/// The configuration could not be loaded or is invalid.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    /// The file could not be read.
    #[error("read {path}")]
    Read {
        /// The configuration file.
        path: PathBuf,
        /// Why it could not be read.
        #[source]
        source: std::io::Error,
    },
    /// The YAML does not match the schema.
    #[error("parse configuration")]
    Parse(#[source] serde_yaml::Error),
    /// A secret override could not be applied.
    #[error(transparent)]
    Secret(SecretError),
    /// A shared setting is invalid.
    #[error(transparent)]
    Shared(SharedConfigError),
    /// No role is configured.
    #[error("roles must name at least one of api, worker, gc")]
    NoRoles,
    /// The API and observability listeners share a fixed address.
    #[error("api.listen and observability.listen are both {0}")]
    ListenerConflict(SocketAddr),
    /// A duration that must be positive is zero.
    #[error("{0} must be greater than zero")]
    ZeroDuration(&'static str),
    /// A listener duration or limit that must be positive is zero.
    #[error("{listener}.{setting} must be greater than zero")]
    ListenerSetting {
        /// The listener section.
        listener: &'static str,
        /// The setting within it.
        setting: &'static str,
    },
    /// A size that must be positive is zero.
    #[error("{0} must be greater than zero")]
    ZeroSize(&'static str),
    /// The worker role is configured without a `worker` section.
    #[error("roles include worker but the configuration has no `worker` section")]
    WorkerMissing,
    /// The worker settings are invalid.
    #[error("invalid worker settings")]
    Worker(#[source] WorkerConfigError),
    /// Orphaned outputs could be deleted while their batch still writes
    /// them.
    #[error(
        "gc.orphaned_output_grace ({grace}s) must exceed files.system_write_timeout ({system_write_timeout}s)"
    )]
    OrphanedOutputGrace {
        /// `gc.orphaned_output_grace` in seconds.
        grace: u64,
        /// `files.system_write_timeout` in seconds.
        system_write_timeout: u64,
    },
    /// The log filter does not parse.
    #[error("invalid logging.level `{level}`")]
    LogLevel {
        /// The directive.
        level: String,
        /// Why it does not parse.
        #[source]
        source: tracing_subscriber::filter::ParseError,
    },
}

/// The worker transport secret overrides, applied after the shared ones.
const WORKER_SECRET_OVERRIDES: [SecretOverride; 2] = [
    SecretOverride {
        variable: "BATCH_GATEWAY_WORKER_REDIS_URL",
        path: &["worker", "transport", "url"],
        kind: Some("redis"),
    },
    SecretOverride {
        variable: "BATCH_GATEWAY_WORKER_SQL_URL",
        path: &["worker", "transport", "url"],
        kind: Some("sql"),
    },
];

impl Config {
    /// Read the file at `path` and apply the secret overrides found through
    /// `env`.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError`] when the file cannot be read or parsed, or a
    /// secret override is invalid.
    pub fn load(path: &Path, env: impl Fn(&str) -> Option<String>) -> Result<Self, ConfigError> {
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
            path: path.to_owned(),
            source,
        })?;
        Self::parse(&text, env)
    }

    /// Parse a YAML document and apply the secret overrides found through
    /// `env`.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError`] when the document does not match the schema or
    /// a secret override is invalid.
    pub fn parse(text: &str, env: impl Fn(&str) -> Option<String>) -> Result<Self, ConfigError> {
        let mut document: Value = serde_yaml::from_str(text).map_err(ConfigError::Parse)?;
        let overrides = SHARED_SECRET_OVERRIDES
            .iter()
            .chain(&WORKER_SECRET_OVERRIDES);
        let mut config: Self =
            if secrets::apply(&mut document, overrides, &env).map_err(ConfigError::Secret)? {
                serde_yaml::from_value(document).map_err(ConfigError::Parse)?
            } else {
                sections::from_str(text).map_err(ConfigError::Parse)?
            };
        config.shared.tenancy.proxy_token =
            secrets::read(PROXY_TOKEN_VARIABLE, &env).map_err(ConfigError::Secret)?;
        Ok(config)
    }

    /// Check every setting and derive the typed values the roles use.
    ///
    /// # Errors
    ///
    /// Returns the first invalid setting as a [`ConfigError`].
    pub fn validate(&self) -> Result<Validated, ConfigError> {
        if self.roles.is_empty() {
            return Err(ConfigError::NoRoles);
        }
        if self.api.listen == self.observability.listen && self.api.listen.port() != 0 {
            return Err(ConfigError::ListenerConflict(self.api.listen));
        }
        let compat = self.shared.compat;
        let gc_interval = self
            .gc
            .interval
            .unwrap_or_else(|| gc_interval_preset(compat));
        for (field, duration) in [
            ("api.shutdown_timeout", self.api.shutdown_timeout),
            (
                "observability.readiness_timeout",
                self.observability.readiness_timeout,
            ),
            ("gc.interval", gc_interval),
            (
                "observability.progress.interval",
                self.observability.progress.interval,
            ),
            (
                "observability.progress.timeout",
                self.observability.progress.timeout,
            ),
        ] {
            if duration.is_zero() {
                return Err(ConfigError::ZeroDuration(field));
            }
        }
        validate_listener("api", &self.api.connections, self.api.tls.as_ref())?;
        validate_listener(
            "observability",
            &self.observability.connections,
            self.observability.tls.as_ref(),
        )?;
        tracing_subscriber::EnvFilter::try_new(&self.logging.level).map_err(|source| {
            ConfigError::LogLevel {
                level: self.logging.level.clone(),
                source,
            }
        })?;
        let shared = self
            .shared
            .validate(&self.api.limits)
            .map_err(ConfigError::Shared)?;
        let tenancy = self
            .roles
            .contains(&Role::Api)
            .then(|| self.shared.tenancy.validate(&shared.pass_through_headers))
            .transpose()
            .map_err(ConfigError::Shared)?;
        let validated_worker = self
            .worker
            .as_ref()
            .map(|worker| worker.validate(compat))
            .transpose()
            .map_err(ConfigError::Worker)?;
        let worker_gc = self.worker_gc()?;
        let worker = if self.roles.contains(&Role::Worker) {
            Some(validated_worker.ok_or(ConfigError::WorkerMissing)?)
        } else {
            None
        };
        Ok(Validated {
            shared,
            gc_interval,
            tenancy,
            worker,
            worker_gc,
        })
    }

    /// Check the worker sweep settings, and return the sweeps the gc role
    /// runs.
    fn worker_gc(&self) -> Result<Option<WorkerGcSettings>, ConfigError> {
        let Some(worker) = &self.worker else {
            return Ok(None);
        };
        if self.gc.worker_sweep_limit == 0 {
            return Err(ConfigError::ZeroSize("gc.worker_sweep_limit"));
        }
        let system_write_timeout = self.shared.files.system_write_timeout;
        if self.gc.orphaned_output_grace <= system_write_timeout {
            return Err(ConfigError::OrphanedOutputGrace {
                grace: self.gc.orphaned_output_grace.as_secs(),
                system_write_timeout: system_write_timeout.as_secs(),
            });
        }
        Ok(self.roles.contains(&Role::Gc).then(|| WorkerGcSettings {
            spill_prefix: worker.results.spill_prefix.clone(),
            orphaned_output_grace: self.gc.orphaned_output_grace,
            limit: self.gc.worker_sweep_limit,
        }))
    }
}

impl Validated {
    /// Log the compat mode and the resolved value of every compat-dependent
    /// option of the roles this process runs.
    pub fn log_compat(&self) {
        let shared = &self.shared.compat_options;
        tracing::info!(
            compat = %self.shared.compat,
            files.enforce_tenant_quota = shared.enforce_tenant_quota,
            batches.notifications = shared.batch_notifications,
            gc.interval_s = self.gc_interval.as_secs(),
            "compat options"
        );
        if let Some(worker) = &self.worker {
            let options = worker.options();
            tracing::info!(
                compat = %self.shared.compat,
                worker.max_concurrent_batches = options.max_concurrent_batches,
                worker.claim_interval_ms = options.claim_interval_ms,
                worker.lease_ttl_ms = options.lease_ttl_ms,
                worker.lease_renew_interval_ms = options.lease_renew_interval_ms,
                worker.batch_notifications = options.batch_notifications,
                worker.dispatch.trace_context_headers = options.trace_context_headers,
                worker.routing.fairness_id_from_tenant = options.fairness_id_from_tenant,
                worker.ingest.max_recorded_errors = options.max_recorded_errors,
                "worker compat options"
            );
        }
    }
}

/// Check the connection and TLS settings of the listener `name`.
fn validate_listener(
    name: &'static str,
    connections: &ConnectionsConfig,
    tls: Option<&TlsConfig>,
) -> Result<(), ConfigError> {
    let zero = |setting: &'static str| ConfigError::ListenerSetting {
        listener: name,
        setting,
    };
    if connections.header_read_timeout.is_zero() {
        return Err(zero("connections.header_read_timeout"));
    }
    if connections.max_connections == 0 {
        return Err(zero("connections.max_connections"));
    }
    if connections.http2_keep_alive_timeout.is_zero() {
        return Err(zero("connections.http2_keep_alive_timeout"));
    }
    if tls.is_some_and(|tls| tls.handshake_timeout.is_zero()) {
        return Err(zero("tls.handshake_timeout"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{BTreeMap, BTreeSet},
        net::SocketAddr,
        time::Duration,
    };

    use batch_gateway_config::{
        secrets::SecretError,
        sections::{BatchesConfig, FilesConfig, SharedConfigError, StoreConfig, TenancyConfig},
    };
    use batch_gateway_core::{
        api::owner::TenancyError, compat::Compat, files::store::cloud::CloudStoreError,
    };
    use batch_gateway_worker::config::{
        ConfigError as WorkerConfigError, TransportConfig, WorkerCompatOptions,
    };

    use crate::config::{
        Config, ConfigError, LogFormat, Role, SamplerConfig, WorkerGcSettings, gc_interval_preset,
    };

    const MINIMAL: &str = "
roles: [api]
postgres:
  url: postgres://u:p@db/x
store:
  filesystem:
    root: /tmp/files
";

    const WORKER: &str = "worker:
  routing:
    models:
      m: {queue: q}
  transport:
    kind: redis
    url: redis://r/0
    result_queue: results
";

    /// An environment holding only the proxy token.
    fn token_env(name: &str) -> Option<String> {
        (name == "BATCH_GATEWAY_PROXY_TOKEN").then(|| "proxy-token".to_owned())
    }

    /// An environment holding `pairs` and the proxy token.
    fn env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: BTreeMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        move |name| map.get(name).cloned().or_else(|| token_env(name))
    }

    #[test]
    fn a_minimal_file_gets_defaults() {
        let config = Config::parse(MINIMAL, token_env).unwrap();
        assert_eq!(
            config.roles.iter().copied().collect::<Vec<_>>(),
            [Role::Api]
        );
        assert_eq!(config.api.listen, SocketAddr::from(([0, 0, 0, 0], 8000)));
        assert_eq!(config.api.shutdown_delay, Duration::from_secs(5));
        assert_eq!(
            config.observability.listen,
            SocketAddr::from(([0, 0, 0, 0], 9090))
        );
        assert_eq!(config.shared.tenancy.header, "X-MaaS-Username");
        assert_eq!(config.shared.tenancy.proxy_token_header, "X-Gateway-Token");
        assert!(config.shared.tenancy.proxy_token.is_some());
        assert_eq!(config.shared.files.max_file_bytes, 200 * 1024 * 1024);
        assert_eq!(config.shared.files.table, "batch_gateway_files");
        assert_eq!(config.shared.batches.table, "batch_gateway_batches");
        assert_eq!(config.gc.interval, None);
        assert_eq!(config.gc.orphaned_output_grace, Duration::from_secs(7_200));
        assert_eq!(config.gc.worker_sweep_limit, 100);
        assert!(config.worker.is_none());
        assert_eq!(config.logging.format, LogFormat::Json);
        assert!(config.tracing.otlp_endpoint.is_none());
        assert_eq!(config.tracing.sampler, SamplerConfig::AlwaysOn {});
        let validated = config.validate().unwrap();
        assert_eq!(validated.gc_interval, Duration::from_secs(60));
        assert_eq!(validated.shared.compat, Compat::Native);
        assert!(validated.worker.is_none());
        assert!(validated.worker_gc.is_none());
        assert_eq!(
            validated.shared.limits.upload_body_limit,
            200 * 1024 * 1024 + 64 * 1024
        );
        let tenancy = validated.tenancy.as_ref().unwrap();
        assert_eq!(tenancy.header(), "x-maas-username");
        assert_eq!(tenancy.proxy_token_header(), Some("x-gateway-token"));
        assert!(
            tenancy
                .resolve(&[
                    ("x-maas-username", b"acme".as_slice()),
                    ("x-gateway-token", b"proxy-token".as_slice()),
                ])
                .is_ok()
        );
        let anonymous = Config::parse(MINIMAL, |_name| None).unwrap();
        assert!(matches!(
            anonymous.validate(),
            Err(ConfigError::Shared(SharedConfigError::Tenancy(
                TenancyError::ProxyTokenRequired
            )))
        ));
        let background = Config::parse(
            &format!(
                "{}{WORKER}",
                MINIMAL.replace("roles: [api]", "roles: [worker, gc]")
            ),
            |_name| None,
        )
        .unwrap()
        .validate()
        .unwrap();
        assert!(
            background.tenancy.is_none(),
            "roles without the api need no proxy token"
        );
        assert_eq!(
            validated.shared.services.api.default_file_expiration,
            Some(Duration::from_secs(90 * 86_400))
        );
    }

    #[test]
    fn unknown_fields_and_bad_shapes_are_rejected() {
        for text in [
            format!("{MINIMAL}typo: 1\n"),
            format!("{MINIMAL}api:\n  listen: 0.0.0.0:1\n  extra: 2\n"),
            format!("{MINIMAL}files:\n  max_file_bytes: -1\n"),
            MINIMAL.replace("[api]", "[api, scheduler]"),
            MINIMAL.replace("filesystem:", "azure:"),
            "roles: [api]\nstore:\n  filesystem:\n    root: /x\n".to_owned(),
            "not: [valid".to_owned(),
            format!("{MINIMAL}tracing:\n  sampler: {{kind: ratio, ratio: 1.5}}\n"),
            format!("{MINIMAL}tracing:\n  sampler: {{kind: ratio, ratio: -0.1}}\n"),
            format!("{MINIMAL}tracing:\n  sampler: {{kind: ratio, ratio: .nan}}\n"),
            format!("{MINIMAL}tracing:\n  sampler: {{kind: ratio}}\n"),
            format!("{MINIMAL}tracing:\n  sampler: {{kind: always_off}}\n"),
            format!("{MINIMAL}tracing:\n  sampler: {{kind: always_on, ratio: 1}}\n"),
        ] {
            assert!(
                matches!(Config::parse(&text, token_env), Err(ConfigError::Parse(_))),
                "{text}"
            );
        }
    }

    #[test]
    fn parse_errors_name_the_setting_and_its_line() {
        for (text, setting, line) in [
            (
                format!("{MINIMAL}files:\n  max_file_bytes: -1\n"),
                "files.max_file_bytes: ",
                "line 9",
            ),
            (
                MINIMAL.replace("root: /tmp/files", "root: /tmp/files\n    bogus: 1"),
                "store.filesystem: ",
                "line 8",
            ),
            (
                format!("{MINIMAL}api:\n  listen: 0.0.0.0:1\n  request_timeout: soon\n"),
                "api: ",
                "line 9",
            ),
            (
                format!("{MINIMAL}gc:\n  interval: soon\n"),
                "gc.interval: ",
                "line 9",
            ),
        ] {
            let Err(ConfigError::Parse(error)) = Config::parse(&text, token_env) else {
                panic!("{text}");
            };
            let message = error.to_string();
            assert!(
                message.starts_with(setting) && message.contains(line),
                "{text}: {message}"
            );
        }
    }

    #[test]
    fn validation_reports_typed_errors() {
        type Expected = fn(&ConfigError) -> bool;
        let cases: Vec<(String, Expected)> = vec![
            (MINIMAL.replace("[api]", "[]"), |e| {
                matches!(e, ConfigError::NoRoles)
            }),
            (format!("{MINIMAL}api:\n  listen: 0.0.0.0:9090\n"), |e| {
                matches!(e, ConfigError::ListenerConflict(_))
            }),
            (
                format!("{MINIMAL}api:\n  connections:\n    max_connections: 0\n"),
                |e| {
                    matches!(
                        e,
                        ConfigError::ListenerSetting {
                            listener: "api",
                            setting: "connections.max_connections"
                        }
                    )
                },
            ),
            (
                format!("{MINIMAL}observability:\n  connections:\n    header_read_timeout: 0\n"),
                |e| {
                    matches!(
                        e,
                        ConfigError::ListenerSetting {
                            listener: "observability",
                            setting: "connections.header_read_timeout"
                        }
                    )
                },
            ),
            (
                format!("{MINIMAL}api:\n  connections:\n    http2_keep_alive_timeout: 0\n"),
                |e| matches!(e, ConfigError::ListenerSetting { .. }),
            ),
            (
                format!(
                    "{MINIMAL}api:\n  tls:\n    cert_file: c\n    key_file: k\n    handshake_timeout: 0\n"
                ),
                |e| {
                    matches!(
                        e,
                        ConfigError::ListenerSetting {
                            setting: "tls.handshake_timeout",
                            ..
                        }
                    )
                },
            ),
            (format!("{MINIMAL}gc:\n  interval: 0\n"), |e| {
                matches!(e, ConfigError::ZeroDuration("gc.interval"))
            }),
            (format!("{MINIMAL}api:\n  max_json_body_bytes: 0\n"), |e| {
                matches!(
                    e,
                    ConfigError::Shared(SharedConfigError::ZeroSize("api.max_json_body_bytes"))
                )
            }),
            (
                format!("{MINIMAL}tenancy:\n  header: \"bad header\"\n"),
                |e| matches!(e, ConfigError::Shared(SharedConfigError::Tenancy(_))),
            ),
            (format!("{MINIMAL}files:\n  table: Bad-Name\n"), |e| {
                matches!(e, ConfigError::Shared(SharedConfigError::FilesTable(_)))
            }),
            (format!("{MINIMAL}batches:\n  table: \"1x\"\n"), |e| {
                matches!(e, ConfigError::Shared(SharedConfigError::BatchesTable(_)))
            }),
            (format!("{MINIMAL}files:\n  max_file_bytes: 0\n"), |e| {
                matches!(e, ConfigError::Shared(SharedConfigError::Files(_)))
            }),
            (format!("{MINIMAL}files:\n  abandon_after: 1\n"), |e| {
                matches!(e, ConfigError::Shared(SharedConfigError::Files(_)))
            }),
            (
                format!("{MINIMAL}files:\n  tenant_quota_bytes: 18446744073709551615\n"),
                |e| {
                    matches!(
                        e,
                        ConfigError::Shared(SharedConfigError::TenantQuotaTooLarge(_))
                    )
                },
            ),
            (
                format!(
                    "{MINIMAL}tenancy:\n  proxy_token_header: X-Proxy-Auth\nbatches:\n  pass_through_headers: [x-proxy-auth]\n"
                ),
                |e| {
                    matches!(
                        e,
                        ConfigError::Shared(SharedConfigError::ProxyTokenPassThrough)
                    )
                },
            ),
            (
                format!("{MINIMAL}batches:\n  extra_endpoints: [\"v1/x\"]\n"),
                |e| matches!(e, ConfigError::Shared(SharedConfigError::ExtraEndpoint(_))),
            ),
            (
                format!(
                    "{MINIMAL}batches:\n  min_completion_window: 100\n  max_completion_window: 10\n"
                ),
                |e| {
                    matches!(
                        e,
                        ConfigError::Shared(SharedConfigError::CompletionWindow(_))
                    )
                },
            ),
            (
                format!("{MINIMAL}batches:\n  pass_through_headers: [\"x y\"]\n"),
                |e| matches!(e, ConfigError::Shared(SharedConfigError::Api(_))),
            ),
            (format!("{MINIMAL}files:\n  upload_timeout: 0\n"), |e| {
                matches!(e, ConfigError::Shared(SharedConfigError::Files(_)))
            }),
            (format!("{MINIMAL}logging:\n  level: \"=[\"\n"), |e| {
                matches!(e, ConfigError::LogLevel { .. })
            }),
            (MINIMAL.replace("[api]", "[api, worker]"), |e| {
                matches!(e, ConfigError::WorkerMissing)
            }),
            (
                format!("{MINIMAL}{}", WORKER.replace("queue: q", "queue: \"\"")),
                |e| matches!(e, ConfigError::Worker(WorkerConfigError::EmptyQueue)),
            ),
            (
                format!("{MINIMAL}{WORKER}  lease_ttl_ms: 1000\n  lease_renew_interval_ms: 500\n"),
                |e| matches!(e, ConfigError::Worker(WorkerConfigError::RenewInterval)),
            ),
            (
                format!("{MINIMAL}{WORKER}gc:\n  orphaned_output_grace: 3600\n"),
                |e| {
                    matches!(
                        e,
                        ConfigError::OrphanedOutputGrace {
                            grace: 3600,
                            system_write_timeout: 3600
                        }
                    )
                },
            ),
            (
                format!(
                    "{MINIMAL}{WORKER}files:\n  system_write_timeout: 10000\n  abandon_after: 20000\n"
                ),
                |e| matches!(e, ConfigError::OrphanedOutputGrace { .. }),
            ),
            (
                format!("{MINIMAL}{WORKER}gc:\n  worker_sweep_limit: 0\n"),
                |e| matches!(e, ConfigError::ZeroSize("gc.worker_sweep_limit")),
            ),
            (
                MINIMAL.replace("filesystem:\n    root: /tmp/files", "s3:\n    bucket: \"\""),
                |e| {
                    matches!(
                        e,
                        ConfigError::Shared(SharedConfigError::Store(
                            CloudStoreError::InvalidSetting { .. }
                        ))
                    )
                },
            ),
        ];
        for (text, expected) in cases {
            let error = Config::parse(&text, token_env)
                .unwrap()
                .validate()
                .unwrap_err();
            assert!(expected(&error), "{text}: {error:?}");
        }
    }

    #[test]
    fn the_commented_tls_example_parses() {
        let example = include_str!("../config.example.yaml");
        let tls: String = example
            .lines()
            .skip_while(|line| *line != "  # tls:")
            .take_while(|line| line.starts_with("  #"))
            .filter(|line| !line.starts_with("  #   #"))
            .map(|line| format!("{}\n", line.replacen("  # ", "  ", 1)))
            .collect();
        assert!(tls.contains("client_ca_file"), "{tls}");
        let config = Config::parse(&format!("{MINIMAL}api:\n{tls}"), token_env).unwrap();
        config.validate().unwrap();
        let tls = config.api.tls.unwrap();
        assert_eq!(tls.min_version, crate::config::TlsVersion::Tls12);
        assert_eq!(tls.handshake_timeout, Duration::from_secs(10));
        assert!(tls.client_ca_file.is_some());
    }

    #[test]
    fn the_example_file_is_valid() {
        let config = Config::parse(include_str!("../config.example.yaml"), token_env).unwrap();
        let validated = config.validate().unwrap();
        assert_eq!(config.roles.len(), 3);
        assert_eq!(config.api, crate::config::ApiConfig::default());
        assert_eq!(
            config.observability,
            crate::config::ObservabilityConfig::default()
        );
        assert_eq!(
            config.shared.tenancy,
            TenancyConfig {
                proxy_token: config.shared.tenancy.proxy_token.clone(),
                ..TenancyConfig::default()
            }
        );
        assert_eq!(config.shared.files, FilesConfig::default());
        assert_eq!(config.shared.batches, BatchesConfig::default());
        assert_eq!(config.gc, crate::config::GcConfig::default());
        assert_eq!(config.logging, crate::config::LoggingConfig::default());
        assert_eq!(config.tracing, crate::config::TracingConfig::default());
        assert!(config.shared.sealing.enabled);
        assert_eq!(
            validated.shared.services.file_service,
            batch_gateway_core::files::service::default::FileServiceConfig::default()
        );
        let defaults: batch_gateway_worker::config::WorkerConfig = serde_yaml::from_str(
            "routing: {models: {m: {queue: q}}}\ntransport: {kind: redis, url: redis://r, result_queue: r}\n",
        )
        .unwrap();
        let example = validated.worker.unwrap();
        assert_eq!(
            *example.options(),
            WorkerCompatOptions::preset(Compat::Native)
        );
        let example = example.config();
        assert_eq!(
            format!(
                "{:?}",
                (
                    example.max_concurrent_batches,
                    example.claim_interval_ms,
                    example.lease_ttl_ms,
                    example.lease_renew_interval_ms,
                    example.poll_interval_ms,
                    (
                        example.retry_backoff_ms,
                        example.max_retry_backoff_ms,
                        example.step_retry_budget_ms,
                    ),
                    &example.ingest,
                    &example.dispatch,
                    &example.results,
                    &example.output,
                    example.routing.fairness_id_from_tenant,
                    example.routing.default_route.is_none(),
                )
            ),
            format!(
                "{:?}",
                (
                    defaults.max_concurrent_batches,
                    defaults.claim_interval_ms,
                    defaults.lease_ttl_ms,
                    defaults.lease_renew_interval_ms,
                    defaults.poll_interval_ms,
                    (
                        defaults.retry_backoff_ms,
                        defaults.max_retry_backoff_ms,
                        defaults.step_retry_budget_ms,
                    ),
                    &defaults.ingest,
                    &defaults.dispatch,
                    &defaults.results,
                    &defaults.output,
                    defaults.routing.fairness_id_from_tenant,
                    defaults.routing.default_route.is_none(),
                )
            ),
        );
        let (TransportConfig::Redis(example), TransportConfig::Redis(defaults)) =
            (&example.transport, &defaults.transport)
        else {
            panic!("redis transports expected");
        };
        assert_eq!(
            (
                example.result_lease_ms,
                example.reclaim_interval_ms,
                example.response_timeout_ms
            ),
            (
                defaults.result_lease_ms,
                defaults.reclaim_interval_ms,
                defaults.response_timeout_ms
            )
        );
        assert_eq!(
            validated.worker_gc,
            Some(WorkerGcSettings {
                spill_prefix: "batch-results".to_owned(),
                orphaned_output_grace: std::time::Duration::from_secs(7_200),
                limit: 100,
            })
        );
    }

    /// Field names in a derived `Debug` rendering: the identifiers
    /// followed by `: `.
    fn debug_fields(debug: &str) -> BTreeSet<String> {
        debug
            .match_indices(": ")
            .filter_map(|(end, _)| {
                let name: String = debug[..end]
                    .chars()
                    .rev()
                    .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
                    .collect::<Vec<_>>()
                    .into_iter()
                    .rev()
                    .collect();
                name.starts_with(|c: char| c.is_ascii_lowercase())
                    .then_some(name)
            })
            .collect()
    }

    #[test]
    fn the_example_file_shows_every_worker_key() {
        let example = include_str!("../config.example.yaml");
        let section: Vec<&str> = example
            .lines()
            .skip_while(|line| *line != "worker:")
            .skip(1)
            .take_while(|line| line.is_empty() || line.starts_with([' ', '#']))
            .collect();
        let shown: BTreeSet<String> = section
            .iter()
            .filter_map(|line| {
                let key = line.trim_start_matches([' ', '#']);
                key.split_once(':').map(|(key, _)| key.to_owned())
            })
            .collect();
        let mut fields = BTreeSet::new();
        for transport in [
            "{kind: redis, url: redis://r, result_queue: r}",
            "{kind: sql, url: postgres://p, result_queue: r}",
        ] {
            let defaults: batch_gateway_worker::config::WorkerConfig =
                serde_yaml::from_str(&format!(
                    "routing: {{models: {{m: {{queue: q}}}}, default_route: {{queue: q}}}}\n\
                     transport: {transport}\n"
                ))
                .unwrap();
            fields.extend(debug_fields(&format!("{defaults:?}")));
        }
        for key in [
            "max_retry_backoff_ms",
            "step_retry_budget_ms",
            "max_chunk_bytes",
            "body_cache_bytes",
            "page_bytes",
            "max_connections",
            "inference_objective",
        ] {
            assert!(
                fields.contains(key),
                "{key} is not read from Debug: {fields:?}"
            );
        }
        let missing: Vec<&String> = fields.difference(&shown).collect();
        assert!(
            missing.is_empty(),
            "keys missing from the example: {missing:?}"
        );
    }

    #[test]
    fn every_section_parses() {
        let text = "
roles: [api, gc, worker]
api:
  listen: 127.0.0.1:1
  request_timeout: 5
  shutdown_delay: 0
  shutdown_timeout: 6
  max_json_body_bytes: 7
  connections:
    header_read_timeout: 8
    max_connections: 9
    http2_keep_alive_interval: 0
    http2_keep_alive_timeout: 11
  tls:
    cert_file: /etc/tls/api.pem
    key_file: /etc/tls/api-key.pem
    min_version: \"1.3\"
    client_ca_file: /etc/tls/ca.pem
    handshake_timeout: 12
observability:
  listen: 127.0.0.1:2
  readiness_timeout: 3
tenancy:
  header: X-MaaS-Username
  default_tenant: anonymous
postgres:
  url: postgres://db/x
  ssl_mode: disable
store:
  s3:
    bucket: b
    endpoint: http://s3:8333
    allow_http: true
    access_key_id: id
    secret_access_key: key
files:
  table: f
  max_file_bytes: 1048576
  tenant_quota_bytes: 2097152
  max_form_overhead_bytes: 1024
  upload_timeout: 10
  reconciliation_timeout: 0
  abandon_after: 20
  abandon_margin: 5
  system_write_timeout: 30
  cleanup_lease: 40
  reap_batch_size: 50
  default_expires_after: 86400
batches:
  table: b
  extra_endpoints: [/v1/rerank]
  min_completion_window: 60
  max_completion_window: 86400
  pass_through_headers: [Authorization]
gc:
  interval: 9
  orphaned_output_grace: 31
  worker_sweep_limit: 7
worker:
  max_concurrent_batches: 2
  routing:
    models:
      m: {queue: q, inference_objective: o}
    default_route: {queue: d}
    fairness_id_from_tenant: false
  results:
    spill_prefix: spill/here
  transport:
    kind: sql
    url: postgres://u:p@h/async
    result_queue: r
    max_connections: 3
logging:
  format: text
  level: debug
tracing:
  otlp_endpoint: http://collector:4317
  service_name: gw
  sampler: {kind: parent_based_ratio, ratio: 0.25}
";
        let config = Config::parse(text, token_env).unwrap();
        let validated = config.validate().unwrap();
        assert_eq!(config.roles.len(), 3);
        assert!(config.api.shutdown_delay.is_zero());
        assert_eq!(config.api.connections.max_connections, 9);
        assert!(config.api.connections.http2_keep_alive_interval.is_zero());
        let tls = config.api.tls.as_ref().unwrap();
        assert_eq!(tls.min_version, crate::config::TlsVersion::Tls13);
        assert_eq!(tls.handshake_timeout, Duration::from_secs(12));
        assert!(config.observability.tls.is_none());
        assert!(matches!(config.shared.store, StoreConfig::S3(_)));
        assert_eq!(validated.shared.limits.upload_body_limit, 1_048_576 + 1_024);
        assert_eq!(
            validated.shared.services.api.default_file_expiration,
            Some(Duration::from_secs(86_400))
        );
        assert_eq!(
            validated.shared.services.api.pass_through_headers,
            ["Authorization"]
        );
        assert_eq!(validated.shared.services.file_service.reap_batch_size, 50);
        assert_eq!(validated.shared.services.tables.files.as_str(), "f");
        assert_eq!(config.logging.format, LogFormat::Text);
        assert_eq!(config.tracing.service_name, "gw");
        assert_eq!(
            config.tracing.sampler,
            crate::config::SamplerConfig::ParentBasedRatio {
                ratio: 0.25.try_into().unwrap()
            }
        );
        assert!(!format!("{config:?}").contains("key\""));
        assert!(!format!("{config:?}").contains("u:p@h"));
        let worker = validated.worker.unwrap();
        assert_eq!(worker.options().max_concurrent_batches, 2);
        assert!(!worker.options().fairness_id_from_tenant);
        assert_eq!(validated.gc_interval, Duration::from_secs(9));
        let TransportConfig::Sql(sql) = &worker.config().transport else {
            panic!("sql transport expected");
        };
        assert_eq!(sql.max_connections, 3);
        assert_eq!(
            validated.worker_gc,
            Some(WorkerGcSettings {
                spill_prefix: "spill/here".to_owned(),
                orphaned_output_grace: Duration::from_secs(31),
                limit: 7,
            })
        );
    }

    #[test]
    fn secrets_come_from_the_environment_or_files() {
        let config = Config::parse(
            "roles: [api]\nstore:\n  s3:\n    bucket: b\n    access_key_id: id\n",
            env(&[
                ("BATCH_GATEWAY_POSTGRES_URL", "postgres://from-env/db"),
                ("BATCH_GATEWAY_S3_SECRET_ACCESS_KEY", "s3-secret"),
            ]),
        )
        .unwrap();
        assert_eq!(
            config.shared.postgres.url.expose(),
            "postgres://from-env/db"
        );
        let StoreConfig::S3(s3) = &config.shared.store else {
            panic!("s3 store expected");
        };
        assert_eq!(s3.secret_access_key.as_ref().unwrap().expose(), "s3-secret");

        let dir = std::env::temp_dir().join(format!("bg-config-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("url");
        std::fs::write(&file, "postgres://from-file/db\n").unwrap();
        let path = file.to_string_lossy().into_owned();
        let config = Config::parse(
            MINIMAL,
            env(&[("BATCH_GATEWAY_POSTGRES_URL_FILE", path.as_str())]),
        )
        .unwrap();
        assert_eq!(
            config.shared.postgres.url.expose(),
            "postgres://from-file/db"
        );

        assert!(matches!(
            Config::parse(
                MINIMAL,
                env(&[
                    ("BATCH_GATEWAY_POSTGRES_URL", "a"),
                    ("BATCH_GATEWAY_POSTGRES_URL_FILE", path.as_str())
                ])
            ),
            Err(ConfigError::Secret(SecretError::Ambiguous { .. }))
        ));
        assert!(matches!(
            Config::parse(
                MINIMAL,
                env(&[("BATCH_GATEWAY_POSTGRES_URL_FILE", "/nonexistent/secret")])
            ),
            Err(ConfigError::Secret(SecretError::File { .. }))
        ));
        match Config::parse(MINIMAL, env(&[("BATCH_GATEWAY_S3_SECRET_ACCESS_KEY", "x")])) {
            Err(ConfigError::Secret(SecretError::TargetMissing { section, .. })) => {
                assert_eq!(section, "store.s3");
            }
            other => panic!("{other:?}"),
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn worker_transport_urls_come_from_the_environment() {
        let redis = format!("{MINIMAL}{WORKER}");
        let sql = redis.replace("kind: redis", "kind: sql");
        let url = |config: Config| match config.worker.unwrap().transport {
            TransportConfig::Direct(_) => panic!("expected queued transport"),
            TransportConfig::Redis(redis) => ("redis", redis.url.expose().to_owned()),
            TransportConfig::Sql(sql) => ("sql", sql.url.expose().to_owned()),
        };
        assert_eq!(
            url(Config::parse(
                &redis,
                env(&[("BATCH_GATEWAY_WORKER_REDIS_URL", "rediss://secret@r/1")])
            )
            .unwrap()),
            ("redis", "rediss://secret@r/1".to_owned())
        );
        assert_eq!(
            url(Config::parse(
                &sql,
                env(&[("BATCH_GATEWAY_WORKER_SQL_URL", "postgres://secret@p/a")])
            )
            .unwrap()),
            ("sql", "postgres://secret@p/a".to_owned())
        );
        assert_eq!(
            url(Config::parse(&redis, token_env).unwrap()).1,
            "redis://r/0"
        );

        for (text, variable, kind) in [
            (&redis, "BATCH_GATEWAY_WORKER_SQL_URL", "sql"),
            (&sql, "BATCH_GATEWAY_WORKER_REDIS_URL", "redis"),
        ] {
            match Config::parse(text, env(&[(variable, "x")])) {
                Err(ConfigError::Secret(SecretError::KindMismatch {
                    variable: reported,
                    section,
                    kind: expected,
                })) => {
                    assert_eq!(
                        (reported, section.as_str(), expected),
                        (variable, "worker.transport", kind)
                    );
                }
                other => panic!("{other:?}"),
            }
        }
        match Config::parse(MINIMAL, env(&[("BATCH_GATEWAY_WORKER_REDIS_URL", "x")])) {
            Err(ConfigError::Secret(SecretError::TargetMissing { section, .. })) => {
                assert_eq!(section, "worker.transport");
            }
            other => panic!("{other:?}"),
        }
        assert!(matches!(
            Config::parse(
                &redis,
                env(&[
                    ("BATCH_GATEWAY_WORKER_REDIS_URL", "a"),
                    ("BATCH_GATEWAY_WORKER_REDIS_URL_FILE", "/x")
                ])
            ),
            Err(ConfigError::Secret(SecretError::Ambiguous { .. }))
        ));
    }

    #[test]
    fn compat_presets_gc_and_worker_options_and_explicit_values_win() {
        assert_eq!(gc_interval_preset(Compat::Native), Duration::from_secs(60));
        assert_eq!(gc_interval_preset(Compat::Go), Duration::from_secs(3_600));
        let with_worker = format!("{}{WORKER}", MINIMAL.replace("[api]", "[api, worker, gc]"));
        for (compat, prefix) in [
            (Compat::Native, ""),
            (Compat::Native, "compat: native\n"),
            (Compat::Go, "compat: go\n"),
        ] {
            let validated = Config::parse(&format!("{prefix}{with_worker}"), token_env)
                .unwrap()
                .validate()
                .unwrap();
            assert_eq!(validated.shared.compat, compat, "{prefix}");
            assert_eq!(validated.gc_interval, gc_interval_preset(compat));
            assert_eq!(
                *validated.worker.unwrap().options(),
                WorkerCompatOptions::preset(compat),
                "{prefix}"
            );
        }
        let explicit = Config::parse(
            &format!("compat: go\n{with_worker}  lease_ttl_ms: 4000\n  lease_renew_interval_ms: 500\ngc: {{interval: 9}}\n"),
            token_env,
        )
        .unwrap()
        .validate()
        .unwrap();
        assert_eq!(explicit.gc_interval, Duration::from_secs(9));
        let options = *explicit.worker.unwrap().options();
        assert_eq!(
            (options.lease_ttl_ms, options.lease_renew_interval_ms),
            (4_000, 500)
        );
        assert_eq!(
            options.max_concurrent_batches,
            WorkerCompatOptions::preset(Compat::Go).max_concurrent_batches
        );
        assert!(matches!(
            Config::parse(
                &format!("compat: go\n{with_worker}gc: {{interval: 0}}\n"),
                token_env
            )
            .unwrap()
            .validate(),
            Err(ConfigError::ZeroDuration("gc.interval"))
        ));
        assert!(matches!(
            Config::parse(
                &format!("compat: go\n{with_worker}  lease_ttl_ms: 100000\n"),
                token_env
            )
            .unwrap()
            .validate(),
            Err(ConfigError::Worker(WorkerConfigError::RenewInterval))
        ));
        assert!(Config::parse(&format!("compat: fast\n{with_worker}"), token_env).is_err());
    }

    #[test]
    fn worker_sweeps_run_only_in_the_gc_role() {
        let only_worker = format!("{}{WORKER}", MINIMAL.replace("[api]", "[worker]"));
        let validated = Config::parse(&only_worker, token_env)
            .unwrap()
            .validate()
            .unwrap();
        assert!(validated.worker.is_some());
        assert!(validated.worker_gc.is_none());
        let gc_only = format!("{}{WORKER}", MINIMAL.replace("[api]", "[gc]"));
        let validated = Config::parse(&gc_only, token_env)
            .unwrap()
            .validate()
            .unwrap();
        assert!(validated.worker.is_none());
        assert_eq!(
            validated.worker_gc.map(|gc| gc.spill_prefix),
            Some("batch-results".to_owned())
        );
        let gc_without_worker = MINIMAL.replace("[api]", "[gc]");
        let validated = Config::parse(&gc_without_worker, token_env)
            .unwrap()
            .validate()
            .unwrap();
        assert!(validated.worker_gc.is_none());
    }
}
