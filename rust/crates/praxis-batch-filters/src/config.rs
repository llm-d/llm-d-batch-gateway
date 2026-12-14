//! The configuration of a filter entry: an `api` section of request limits
//! and the shared sections of the `batch-gateway` configuration file, with
//! the same keys, defaults and secret overrides (see
//! [`batch_gateway_config::secrets`]), validated into [`FilterSettings`].

use std::time::Duration;

use crate::identity::{OwnerResolver, PolicyIdentity};
use batch_gateway_config::{
    secrets::{self, PROXY_TOKEN_VARIABLE, SHARED_SECRET_OVERRIDES, SecretError},
    sections::{ApiLimits, ServiceSettings, SharedConfig, SharedConfigError},
};
use batch_gateway_core::sealing::{SealingConfigError, sealer::EnvelopeSealer};
use batch_gateway_postgres::batches::quota::BatchQuota;
use serde::Deserialize;
use serde_yaml::{Mapping, Value};

/// Keys of a filter chain entry that belong to praxis, not to the filter.
const STRUCTURAL_KEYS: [&str; 6] = [
    "branch_chains",
    "conditions",
    "failure_mode",
    "filter",
    "name",
    "response_conditions",
];

/// The YAML of one filter entry.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct FilterConfig {
    /// Request limits.
    #[serde(default)]
    api: ApiLimits,
    /// Durable batch token budget, enforced only at admission.
    #[serde(default)]
    batch_quota: Option<BatchQuota>,
    #[serde(default)]
    policy_identity: Option<PolicyIdentity>,
    /// The shared sections.
    #[serde(flatten)]
    shared: SharedConfig,
}

/// Validated settings of one filter entry.
#[derive(Debug)]
pub(crate) struct FilterSettings {
    /// Owner resolution.
    pub(crate) tenancy: OwnerResolver,
    pub(crate) batch_quota: Option<BatchQuota>,
    /// Request limits.
    pub(crate) limits: RequestLimits,
    /// What the shared services are built from.
    pub(crate) services: ServiceSettings,
    /// The pass-through header sealer.
    pub(crate) sealer: EnvelopeSealer,
}

/// Request limits of the filter.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RequestLimits {
    /// Deadline for producing the response of a non-upload request.
    pub(crate) request_timeout: Duration,
    /// Largest JSON body in bytes.
    pub(crate) max_json_body_bytes: usize,
    /// Largest upload request body in bytes.
    pub(crate) upload_body_limit: usize,
}

/// The configuration of a filter entry is invalid.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ConfigError {
    #[error("{0}")]
    Identity(&'static str),
    /// The YAML does not match the schema.
    #[error("parse configuration")]
    Parse(#[source] serde_yaml::Error),
    /// A secret override could not be applied.
    #[error(transparent)]
    Secret(SecretError),
    /// A shared setting is invalid.
    #[error(transparent)]
    Shared(SharedConfigError),
    /// A size does not fit this platform's address space.
    #[error("{0} is too large")]
    SizeTooLarge(&'static str),
    /// The sealing settings are unusable.
    #[error("invalid sealing settings")]
    Sealing(#[source] SealingConfigError),
}

/// A filter entry could not be built. The message names the filter and
/// every cause, since praxis reports only the message.
#[derive(Debug, thiserror::Error)]
#[error("{filter}: {}", causes(.error))]
pub(crate) struct InvalidConfig {
    /// The registered filter name.
    filter: &'static str,
    /// What is invalid.
    error: ConfigError,
}

impl InvalidConfig {
    /// The failure to build `filter` because of `error`.
    pub(crate) const fn new(filter: &'static str, error: ConfigError) -> Self {
        Self { filter, error }
    }
}

/// `error` and its sources, separated by `: `.
fn causes(error: &ConfigError) -> String {
    let mut message = error.to_string();
    let mut source = std::error::Error::source(error);
    while let Some(cause) = source {
        message.push_str(": ");
        message.push_str(&cause.to_string());
        source = cause.source();
    }
    message
}

impl FilterSettings {
    /// Parse a filter entry, apply the secret overrides found through `env`,
    /// validate every setting and build the header sealer.
    ///
    /// # Errors
    ///
    /// Returns the first invalid setting as a [`ConfigError`].
    pub(crate) fn parse(
        entry: &Value,
        env: impl Fn(&str) -> Option<String>,
    ) -> Result<Self, ConfigError> {
        let mut document = without_structural_keys(entry);
        secrets::apply(&mut document, &SHARED_SECRET_OVERRIDES, &env)
            .map_err(ConfigError::Secret)?;
        let mut config: FilterConfig =
            serde_yaml::from_value(document).map_err(ConfigError::Parse)?;
        config.shared.tenancy.proxy_token =
            secrets::read(PROXY_TOKEN_VARIABLE, &env).map_err(ConfigError::Secret)?;
        config.validate()
    }
}

impl FilterConfig {
    /// Check every setting and derive the typed settings.
    fn validate(self) -> Result<FilterSettings, ConfigError> {
        let shared = self
            .shared
            .validate(&self.api)
            .map_err(ConfigError::Shared)?;
        let sealer = shared
            .services
            .sealing
            .build()
            .map_err(ConfigError::Sealing)?;
        let limits = RequestLimits {
            request_timeout: shared.limits.request_timeout,
            max_json_body_bytes: usize::try_from(shared.limits.max_json_body_bytes)
                .map_err(|_overflow| ConfigError::SizeTooLarge("api.max_json_body_bytes"))?,
            upload_body_limit: usize::try_from(shared.limits.upload_body_limit)
                .map_err(|_overflow| ConfigError::SizeTooLarge("files.max_file_bytes"))?,
        };
        let tenancy = match self.policy_identity {
            Some(identity) => {
                identity.validate().map_err(ConfigError::Identity)?;
                if self.shared.tenancy.default_tenant.is_some() {
                    return Err(ConfigError::Identity(
                        "policy_identity cannot be combined with a default tenant",
                    ));
                }
                OwnerResolver::Policy(identity)
            }
            None => OwnerResolver::Header(
                self.shared
                    .tenancy
                    .validate(&shared.pass_through_headers)
                    .map_err(ConfigError::Shared)?,
            ),
        };
        Ok(FilterSettings {
            batch_quota: self.batch_quota,
            tenancy,
            limits,
            services: shared.services,
            sealer,
        })
    }
}

/// The entry without the keys praxis consumes. A null entry is an empty
/// mapping.
fn without_structural_keys(entry: &Value) -> Value {
    match entry {
        Value::Null => Value::Mapping(Mapping::new()),
        Value::Mapping(mapping) => Value::Mapping(
            mapping
                .iter()
                .filter(|(key, _value)| {
                    key.as_str()
                        .is_none_or(|key| !STRUCTURAL_KEYS.contains(&key))
                })
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
        ),
        other => other.clone(),
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, time::Duration};

    use batch_gateway_config::{
        secrets::SecretError,
        sections::{FilesystemStoreConfig, SharedConfigError, StoreConfig},
    };
    use batch_gateway_core::{
        api::owner::TenancyError, files::service::default::FileServiceConfig,
    };
    use serde_yaml::Value;

    use crate::config::{ConfigError, FilterSettings, InvalidConfig};

    const MINIMAL: &str = "
postgres: {url: 'postgres://u:p@db/batch'}
store: {filesystem: {root: /var/lib/bg}}
sealing: {enabled: false}
";

    fn parse(yaml: &str) -> Result<FilterSettings, ConfigError> {
        parse_with_env(yaml, &[])
    }

    /// Parse `yaml` with the environment `env`, which holds a proxy token
    /// unless it names one.
    fn parse_with_env(yaml: &str, env: &[(&str, &str)]) -> Result<FilterSettings, ConfigError> {
        let mut env: HashMap<String, String> = env
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect();
        if !env
            .keys()
            .any(|key| key.starts_with("BATCH_GATEWAY_PROXY_TOKEN"))
        {
            env.insert(
                "BATCH_GATEWAY_PROXY_TOKEN".to_owned(),
                "proxy-token".to_owned(),
            );
        }
        parse_with_exact_env(yaml, &env)
    }

    fn parse_with_exact_env(
        yaml: &str,
        env: &HashMap<String, String>,
    ) -> Result<FilterSettings, ConfigError> {
        let entry: Value = serde_yaml::from_str(yaml).unwrap();
        FilterSettings::parse(&entry, |variable| env.get(variable).cloned())
    }

    #[test]
    fn policy_identity_and_quota_are_validated_without_a_proxy_token() {
        for (name, extra, valid) in [
            ("subject", "policy_identity: {issuer: issuer-a}", true),
            (
                "tenant",
                "policy_identity: {issuer: issuer-a, tenant_claim: tenant_id}\nbatch_quota: {capacity: 100, reserved_tokens: 60, window_seconds: 60}",
                true,
            ),
            ("empty issuer", "policy_identity: {issuer: ''}", false),
            (
                "empty claim",
                "policy_identity: {issuer: issuer-a, tenant_claim: ''}",
                false,
            ),
            (
                "default tenant",
                "policy_identity: {issuer: issuer-a}\ntenancy: {default_tenant: fallback}",
                false,
            ),
            (
                "zero reservation",
                "policy_identity: {issuer: issuer-a}\nbatch_quota: {capacity: 100, reserved_tokens: 0, window_seconds: 60}",
                false,
            ),
            (
                "reservation above capacity",
                "policy_identity: {issuer: issuer-a}\nbatch_quota: {capacity: 10, reserved_tokens: 60, window_seconds: 60}",
                false,
            ),
            (
                "unknown quota key",
                "policy_identity: {issuer: issuer-a}\nbatch_quota: {capacity: 100, reserved_tokens: 60, window_seconds: 60, typo: true}",
                false,
            ),
        ] {
            let result = parse_with_exact_env(&format!("{MINIMAL}{extra}"), &HashMap::new());
            assert_eq!(result.is_ok(), valid, "{name}: {result:?}");
        }
    }

    #[test]
    fn defaults_match_the_batch_gateway_binary() {
        let settings = parse(MINIMAL).unwrap();
        assert_eq!(settings.limits.request_timeout, Duration::from_secs(60));
        assert_eq!(settings.limits.max_json_body_bytes, 1024 * 1024);
        let file_service = FileServiceConfig::default();
        assert_eq!(
            settings.limits.upload_body_limit,
            usize::try_from(file_service.max_file_bytes + 64 * 1024).unwrap()
        );
        assert_eq!(settings.services.file_service, file_service);
        assert_eq!(
            settings.services.tables.files.to_string(),
            "batch_gateway_files"
        );
        assert_eq!(
            settings.services.tables.batches.to_string(),
            "batch_gateway_batches"
        );
        assert_eq!(
            settings.services.tenant_quota_bytes,
            10 * 1024 * 1024 * 1024
        );
        assert!(settings.services.api.pass_through_headers.is_empty());
        assert_eq!(
            settings.services.api.default_file_expiration,
            Some(Duration::from_secs(90 * 86_400))
        );
        assert_eq!(
            settings.services.store,
            StoreConfig::Filesystem(FilesystemStoreConfig {
                root: "/var/lib/bg".into()
            })
        );
        assert!(
            settings
                .tenancy
                .resolve(&[("x-maas-username", b"acme".as_slice())])
                .is_err(),
            "the proxy token is required"
        );
        assert!(
            settings
                .tenancy
                .resolve(&[
                    ("x-maas-username", b"acme".as_slice()),
                    ("x-gateway-token", b"proxy-token".as_slice()),
                ])
                .is_ok()
        );
        assert!(settings.tenancy.resolve(&[]).is_err());
        let error = parse_with_exact_env(MINIMAL, &HashMap::new()).unwrap_err();
        assert!(
            matches!(
                error,
                ConfigError::Shared(SharedConfigError::Tenancy(TenancyError::ProxyTokenRequired))
            ),
            "{error:?}"
        );
    }

    #[test]
    fn every_section_is_read() {
        let settings = parse(
            "
api: {request_timeout: 5, max_json_body_bytes: 2048}
tenancy: {header: X-MaaS-Username, default_tenant: default}
postgres: {url: 'postgres://u:p@db/batch', ssl_mode: disable, max_connections: 3}
store: {filesystem: {root: /data}}
files:
  table: f_table
  max_file_bytes: 1000
  max_form_overhead_bytes: 24
  tenant_quota_bytes: 5000
  default_expires_after: 86400
batches:
  table: b_table
  extra_endpoints: [/v1/rerank]
  pass_through_headers: [X-Trace]
sealing: {enabled: false}
",
        )
        .unwrap();
        assert_eq!(settings.limits.request_timeout, Duration::from_secs(5));
        assert_eq!(settings.limits.max_json_body_bytes, 2048);
        assert_eq!(settings.limits.upload_body_limit, 1024);
        assert_eq!(settings.services.tables.files.to_string(), "f_table");
        assert_eq!(settings.services.tables.batches.to_string(), "b_table");
        assert_eq!(settings.services.tenant_quota_bytes, 5000);
        assert_eq!(settings.services.file_service.max_file_bytes, 1000);
        assert_eq!(settings.services.postgres.max_connections, 3);
        assert!(settings.services.api.default_file_expiration.is_some());
        assert_eq!(settings.services.api.pass_through_headers, ["X-Trace"]);
        let owner = settings.tenancy.resolve(&[]).unwrap();
        assert_eq!(owner.tenant_id(), "default");
    }

    #[test]
    fn praxis_entry_keys_are_ignored_and_null_is_empty() {
        let entry = format!(
            "filter: batch_gateway_files\nname: files\nconditions: [{{when: {{path_prefix: /v1/files}}}}]\nfailure_mode: closed\n{MINIMAL}"
        );
        assert!(parse(&entry).is_ok());
        let missing = FilterSettings::parse(&Value::Null, |_variable| None).unwrap_err();
        assert!(matches!(missing, ConfigError::Parse(_)), "{missing:?}");
    }

    #[test]
    fn invalid_settings_are_rejected() {
        type Check = fn(&ConfigError) -> bool;
        let cases: [(&str, Check); 13] = [
            ("unknown: 1", |e| matches!(e, ConfigError::Parse(_))),
            ("api: {bogus: 1}", |e| matches!(e, ConfigError::Parse(_))),
            ("api: {request_timeout: 0}", |e| {
                matches!(
                    e,
                    ConfigError::Shared(SharedConfigError::ZeroDuration("api.request_timeout"))
                )
            }),
            ("api: {max_json_body_bytes: 0}", |e| {
                matches!(
                    e,
                    ConfigError::Shared(SharedConfigError::ZeroSize("api.max_json_body_bytes"))
                )
            }),
            ("tenancy: {header: 'bad header'}", |e| {
                matches!(e, ConfigError::Shared(SharedConfigError::Tenancy(_)))
            }),
            ("files: {table: 'drop table'}", |e| {
                matches!(e, ConfigError::Shared(SharedConfigError::FilesTable(_)))
            }),
            ("batches: {table: 'x;y'}", |e| {
                matches!(e, ConfigError::Shared(SharedConfigError::BatchesTable(_)))
            }),
            ("files: {upload_timeout: 0}", |e| {
                matches!(e, ConfigError::Shared(SharedConfigError::Files(_)))
            }),
            ("files: {tenant_quota_bytes: 18446744073709551615}", |e| {
                matches!(
                    e,
                    ConfigError::Shared(SharedConfigError::TenantQuotaTooLarge(_))
                )
            }),
            (
                "tenancy: {proxy_token_header: X-Proxy-Auth}\nbatches: {pass_through_headers: [x-proxy-auth]}",
                |e| {
                    matches!(
                        e,
                        ConfigError::Shared(SharedConfigError::ProxyTokenPassThrough)
                    )
                },
            ),
            ("batches: {extra_endpoints: [nope]}", |e| {
                matches!(e, ConfigError::Shared(SharedConfigError::ExtraEndpoint(_)))
            }),
            (
                "batches: {min_completion_window: 10, max_completion_window: 5}",
                |e| {
                    matches!(
                        e,
                        ConfigError::Shared(SharedConfigError::CompletionWindow(_))
                    )
                },
            ),
            ("batches: {pass_through_headers: ['bad header']}", |e| {
                matches!(e, ConfigError::Shared(SharedConfigError::Api(_)))
            }),
        ];
        for (extra, expected) in cases {
            let error = parse(&format!("{MINIMAL}{extra}")).unwrap_err();
            assert!(expected(&error), "{extra}: {error:?}");
        }
        let error = parse(
            "postgres: {url: 'postgres://db'}\nstore: {filesystem: {root: /d}}\nsealing: {enabled: true}",
        )
        .unwrap_err();
        assert!(matches!(error, ConfigError::Sealing(_)), "{error:?}");
        let error = parse(
            "postgres: {url: 'postgres://db'}\nstore: {s3: {bucket: ''}}\nsealing: {enabled: false}",
        )
        .unwrap_err();
        assert!(
            matches!(error, ConfigError::Shared(SharedConfigError::Store(_))),
            "{error:?}"
        );
    }

    #[test]
    fn secrets_come_from_the_environment_or_a_file() {
        let settings = parse_with_env(
            "store: {filesystem: {root: /d}}\nsealing: {enabled: false}",
            &[("BATCH_GATEWAY_POSTGRES_URL", "postgres://env@db/batch")],
        )
        .unwrap();
        assert_eq!(
            settings.services.postgres.url.expose(),
            "postgres://env@db/batch"
        );

        let dir = std::env::temp_dir().join(format!("praxis-batch-filters-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("url");
        std::fs::write(&file, "postgres://file@db/batch\n").unwrap();
        let settings = parse_with_env(
            MINIMAL,
            &[("BATCH_GATEWAY_POSTGRES_URL_FILE", file.to_str().unwrap())],
        )
        .unwrap();
        assert_eq!(
            settings.services.postgres.url.expose(),
            "postgres://file@db/batch"
        );
        std::fs::remove_dir_all(&dir).unwrap();

        let error = parse_with_env(
            MINIMAL,
            &[
                ("BATCH_GATEWAY_POSTGRES_URL", "a"),
                ("BATCH_GATEWAY_POSTGRES_URL_FILE", "b"),
            ],
        )
        .unwrap_err();
        assert!(
            matches!(error, ConfigError::Secret(SecretError::Ambiguous { .. })),
            "{error:?}"
        );

        let error = parse_with_env(
            MINIMAL,
            &[("BATCH_GATEWAY_POSTGRES_URL_FILE", "/nonexistent/url")],
        )
        .unwrap_err();
        assert!(
            matches!(error, ConfigError::Secret(SecretError::File { .. })),
            "{error:?}"
        );

        let error =
            parse_with_env(MINIMAL, &[("BATCH_GATEWAY_S3_SESSION_TOKEN", "t")]).unwrap_err();
        assert!(
            matches!(
                error,
                ConfigError::Secret(SecretError::TargetMissing { .. })
            ),
            "{error:?}"
        );
    }

    #[test]
    fn build_errors_name_the_filter_and_every_cause() {
        let error = parse(&format!("{MINIMAL}files: {{table: 'drop table'}}")).unwrap_err();
        let message = InvalidConfig::new("batch_gateway_files", error).to_string();
        assert!(
            message.starts_with("batch_gateway_files: invalid files.table: "),
            "{message}"
        );
        assert!(message.matches(": ").count() >= 3, "{message}");
    }
}
