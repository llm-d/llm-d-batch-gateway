//! Filter configuration parsed from Envoy's `filter_config` bytes (YAML or JSON).

use std::time::Duration;

use batch_gateway_config::{
    secrets::{self, PROXY_TOKEN_VARIABLE, SHARED_SECRET_OVERRIDES, SecretError},
    sections::{ApiLimits, ServiceSettings, SharedConfig, SharedConfigError},
};
use batch_gateway_core::{
    api::owner::Tenancy,
    sealing::{SealingConfigError, sealer::EnvelopeSealer},
};
use serde::Deserialize;

/// Request size and timeout limits enforced by the Envoy filter.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Limits {
    pub(crate) request_timeout: Duration,
    pub(crate) max_json_body_bytes: usize,
    pub(crate) upload_body_limit: usize,
}

/// Raw YAML/JSON filter config schema (mirrors `praxis-batch-filters`).
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawFilterConfig {
    #[serde(default)]
    api: ApiLimits,
    #[serde(flatten)]
    shared: SharedConfig,
}

/// Validated configuration of [`crate::filter::BatchGatewayFilterConfig`].
pub(crate) struct FilterConfig {
    pub(crate) settings: ServiceSettings,
    pub(crate) tenancy: Tenancy,
    pub(crate) sealer: EnvelopeSealer,
    pub(crate) limits: Limits,
}

/// Filter configuration error.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ConfigError {
    #[error("filter config is not valid UTF-8: {0}")]
    Utf8(#[from] std::str::Utf8Error),
    #[error("failed to parse filter config: {0}")]
    Parse(#[from] serde_yaml::Error),
    #[error("invalid secret configuration: {0}")]
    Secret(#[from] SecretError),
    #[error("invalid shared config: {0}")]
    Shared(#[from] SharedConfigError),
    #[error("invalid sealing settings: {0}")]
    Sealing(#[from] SealingConfigError),
}

impl FilterConfig {
    /// Parse and validate YAML or JSON filter configuration.
    pub(crate) fn from_slice(bytes: &[u8]) -> Result<Self, ConfigError> {
        Self::parse(bytes, |name| std::env::var(name).ok())
    }

    fn parse(bytes: &[u8], env: impl Fn(&str) -> Option<String>) -> Result<Self, ConfigError> {
        let text = std::str::from_utf8(bytes)?;
        let mut document = serde_yaml::from_str(text)?;
        secrets::apply(&mut document, &SHARED_SECRET_OVERRIDES, &env)?;
        let mut raw: RawFilterConfig = serde_yaml::from_value(document)?;
        raw.shared.tenancy.proxy_token = secrets::read(PROXY_TOKEN_VARIABLE, &env)?;
        let shared = raw.shared.validate(&raw.api)?;
        let tenancy = raw.shared.tenancy.validate(&shared.pass_through_headers)?;
        let sealer = shared.services.sealing.build()?;
        let limits = Limits {
            request_timeout: shared.limits.request_timeout,
            max_json_body_bytes: usize::try_from(shared.limits.max_json_body_bytes)
                .unwrap_or(usize::MAX),
            upload_body_limit: usize::try_from(shared.limits.upload_body_limit)
                .unwrap_or(usize::MAX),
        };
        Ok(Self {
            settings: shared.services,
            tenancy,
            sealer,
            limits,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{ConfigError, FilterConfig};
    use batch_gateway_config::secrets::SecretError;
    use std::collections::HashMap;

    const CONFIG: &[u8] = b"postgres: {ssl_mode: disable}\nstore: {filesystem: {root: /tmp/envoy-test}}\nsealing: {enabled: false}\ntenancy: {header: x-tenant-id}\n";

    #[test]
    fn secret_overrides_and_proxy_authentication() {
        let dir = std::env::temp_dir().join(format!("envoy-config-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let url_file = dir.join("url");
        let token_file = dir.join("token");
        std::fs::write(&url_file, "postgres://file@db/batch\n").unwrap();
        std::fs::write(&token_file, "proxy-token\n").unwrap();
        for from_file in [false, true] {
            let env = if from_file {
                HashMap::from([
                    (
                        "BATCH_GATEWAY_POSTGRES_URL_FILE",
                        url_file.to_str().unwrap(),
                    ),
                    (
                        "BATCH_GATEWAY_PROXY_TOKEN_FILE",
                        token_file.to_str().unwrap(),
                    ),
                ])
            } else {
                HashMap::from([
                    ("BATCH_GATEWAY_POSTGRES_URL", "postgres://env@db/batch"),
                    ("BATCH_GATEWAY_PROXY_TOKEN", "proxy-token"),
                ])
            };
            let config =
                FilterConfig::parse(CONFIG, |name| env.get(name).map(|s| (*s).to_owned())).unwrap();
            assert_eq!(
                config.settings.postgres.url.expose(),
                if from_file {
                    "postgres://file@db/batch"
                } else {
                    "postgres://env@db/batch"
                }
            );
            assert!(
                config
                    .tenancy
                    .resolve(&[("x-tenant-id", b"tenant".as_slice())])
                    .is_err()
            );
            assert!(
                config
                    .tenancy
                    .resolve(&[
                        ("x-tenant-id", b"tenant".as_slice()),
                        ("x-gateway-token", b"wrong".as_slice())
                    ])
                    .is_err()
            );
            assert!(
                config
                    .tenancy
                    .resolve(&[
                        ("x-tenant-id", b"tenant".as_slice()),
                        ("x-gateway-token", b"proxy-token".as_slice())
                    ])
                    .is_ok()
            );
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn conflicting_secret_sources_fail_closed() {
        let error = FilterConfig::parse(CONFIG, |name| match name {
            "BATCH_GATEWAY_POSTGRES_URL" => Some("postgres://db/batch".to_owned()),
            "BATCH_GATEWAY_POSTGRES_URL_FILE" => Some("/unused".to_owned()),
            _ => None,
        });
        assert!(matches!(
            error,
            Err(ConfigError::Secret(SecretError::Ambiguous { .. }))
        ));
    }
}
