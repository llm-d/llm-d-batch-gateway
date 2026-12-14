//! Direct-dispatch settings. Defaults mirror Go concurrency and HTTP defaults.
use crate::config::RoutingConfig;
use batch_gateway_core::secret::Secret;
use serde::Deserialize;
use std::{collections::BTreeMap, path::PathBuf};

/// Direct HTTP destinations and concurrency limits.
#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DirectConfig {
    /// Destinations referenced by routing `destination` (alias of `queue`).
    pub endpoints: BTreeMap<String, EndpointConfig>,
    /// Total requests in flight per batch pipeline, as in Go.
    pub global_concurrency: usize,
    /// Initial and maximum requests in flight per distinct endpoint configuration.
    pub per_endpoint_concurrency: usize,
    /// Adaptive concurrency settings; fixed limits still apply when disabled.
    pub aimd: AimdConfig,
}
impl Default for DirectConfig {
    fn default() -> Self {
        Self {
            endpoints: BTreeMap::new(),
            global_concurrency: 100,
            per_endpoint_concurrency: 10,
            aimd: AimdConfig::default(),
        }
    }
}
/// Go's additive-increase/multiplicative-decrease controller.
#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AimdConfig {
    /// Adjust limits from final response and capacity-retry signals.
    pub enabled: bool,
    /// Minimum concurrency.
    pub min: usize,
    /// Fraction retained on overload.
    pub backoff_factor: f64,
    /// Slots added after a full window of consecutive successes.
    pub additive_increase: usize,
}
impl Default for AimdConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            min: 5,
            backoff_factor: 0.5,
            additive_increase: 1,
        }
    }
}
/// A fully specified HTTP backend; no inheritance between destinations.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct EndpointConfig {
    /// Base URL, optionally with a path prefix. Credentials belong in `api_key`.
    pub url: String,
    /// Bearer credential, redacted in diagnostics.
    pub api_key: Option<Secret>,
    /// Mounted bearer credential file; mutually exclusive with `api_key`.
    pub api_key_file: Option<PathBuf>,
    /// Per-attempt timeout, including reading the body.
    pub timeout_ms: u64,
    /// Retries after the initial attempt; zero disables retries, as in Go's HTTP client.
    pub max_retries: u32,
    /// Initial backoff and minimum retry delay.
    pub initial_backoff_ms: u64,
    /// Maximum retry delay, including server Retry-After values.
    pub max_backoff_ms: u64,
    /// Maximum response bytes retained before spilling/checkpointing.
    pub max_response_bytes: usize,
    /// Private CA bundle; replaces system roots when supplied, as in Go.
    pub ca_cert_file: Option<PathBuf>,
    /// PEM client certificate for mutual TLS.
    pub client_cert_file: Option<PathBuf>,
    /// PEM PKCS#8 private key for mutual TLS.
    pub client_key_file: Option<PathBuf>,
    /// Disable TLS verification for test installations.
    pub insecure_skip_verify: bool,
}
impl Default for EndpointConfig {
    fn default() -> Self {
        Self {
            url: String::new(),
            api_key: None,
            api_key_file: None,
            timeout_ms: 300_000,
            max_retries: 0,
            initial_backoff_ms: 1_000,
            max_backoff_ms: 60_000,
            max_response_bytes: 64 << 20,
            ca_cert_file: None,
            client_cert_file: None,
            client_key_file: None,
            insecure_skip_verify: false,
        }
    }
}
impl DirectConfig {
    pub(crate) fn validate(&self, routing: &RoutingConfig) -> Result<(), String> {
        if self.global_concurrency == 0 || self.per_endpoint_concurrency == 0 {
            return Err("concurrency limits must be positive".into());
        }
        if self.per_endpoint_concurrency > self.global_concurrency {
            return Err(
                "per-endpoint concurrency must not exceed global concurrency, as in Go".into(),
            );
        }
        let a = &self.aimd;
        if a.enabled
            && (a.min == 0
                || a.min > self.per_endpoint_concurrency
                || a.additive_increase == 0
                || !a.backoff_factor.is_finite()
                || a.backoff_factor <= 0.0
                || a.backoff_factor >= 1.0)
        {
            return Err("invalid AIMD bounds or factors".into());
        }
        if routing.default_route.is_some() && !routing.models.is_empty() {
            return Err(
                "direct routing uses either one default destination or explicit models, as in Go"
                    .into(),
            );
        }
        for route in routing.models.values().chain(routing.default_route.iter()) {
            if !self.endpoints.contains_key(&route.queue) {
                return Err(format!("missing destination {}", route.queue));
            }
        }
        for endpoint in self.endpoints.values() {
            let url = reqwest::Url::parse(&endpoint.url).map_err(|_| "invalid destination URL")?;
            if !matches!(url.scheme(), "http" | "https")
                || url.host_str().is_none()
                || !url.username().is_empty()
                || url.password().is_some()
                || url.query().is_some()
                || url.fragment().is_some()
            {
                return Err(
                    "destination must be HTTP(S), without URL credentials, query or fragment"
                        .into(),
                );
            }
            if endpoint.timeout_ms == 0
                || endpoint.max_response_bytes == 0
                || endpoint.initial_backoff_ms == 0
                || endpoint.max_backoff_ms < endpoint.initial_backoff_ms
            {
                return Err("invalid HTTP timeout, body limit or retry bounds".into());
            }
            if endpoint.client_cert_file.is_some() != endpoint.client_key_file.is_some() {
                return Err("client certificate and key must be configured together".into());
            }
            if endpoint.api_key.is_some() && endpoint.api_key_file.is_some() {
                return Err("configure api_key or api_key_file, not both".into());
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn direct_configuration_rejects_ambiguous_or_unsafe_destinations() {
        let route: RoutingConfig =
            serde_json::from_value(json!({"default_route":{"destination":"server"}})).unwrap();
        let base = json!({"endpoints":{"server":{"url":"http://localhost:8000"}}});
        let valid: DirectConfig = serde_json::from_value(base.clone()).unwrap();
        assert!(valid.validate(&route).is_ok());
        for (field, value) in [
            ("url", json!("http://user:secret@localhost")),
            ("url", json!("http://localhost?key=secret")),
            ("url", json!("file:///tmp/model")),
            ("timeout_ms", json!(0)),
            ("max_response_bytes", json!(0)),
            ("max_backoff_ms", json!(1)),
            ("client_key_file", json!("/tmp/key")),
        ] {
            let mut input = base.clone();
            input["endpoints"]["server"][field] = value;
            let config: DirectConfig = serde_json::from_value(input).unwrap();
            assert!(config.validate(&route).is_err(), "{field}");
        }
        for patch in [
            json!({"global_concurrency":0}),
            json!({"global_concurrency":5}),
            json!({"per_endpoint_concurrency":1}),
            json!({"aimd":{"min":0}}),
            json!({"aimd":{"backoff_factor":1}}),
            json!({"aimd":{"additive_increase":0}}),
        ] {
            let mut input = base.clone();
            input
                .as_object_mut()
                .unwrap()
                .extend(patch.as_object().unwrap().clone());
            let config: DirectConfig = serde_json::from_value(input).unwrap();
            assert!(config.validate(&route).is_err());
        }
        for routing in [
            json!({"default_route":{"destination":"missing"}}),
            json!({"default_route":{"destination":"server"},"models":{"model":{"destination":"server"}}}),
        ] {
            assert!(
                valid
                    .validate(&serde_json::from_value(routing).unwrap())
                    .is_err()
            );
        }
    }
}
