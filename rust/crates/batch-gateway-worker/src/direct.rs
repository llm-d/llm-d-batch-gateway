//! Direct HTTP dispatch. Algorithm references: Go's dispatcher_aimd.go,
//! internal/util/semaphore/aimd.go, and pkg/clients/http/http_client.go.
mod config;
mod limits;
mod retry;
pub use config::{AimdConfig, DirectConfig, EndpointConfig};

use crate::metrics::{Counter, WorkerMetrics};
use batch_gateway_core::{
    batches::ledger::{LineOutcome, ResponseBody},
    ids::{OpensslRandom, RandomSource as _},
};
use bytes::Bytes;
use futures::StreamExt as _;
use limits::Limit;
use llm_d_async_producer::wire::Request;
use reqwest::{
    Client,
    header::{HeaderMap, HeaderName, HeaderValue},
};
use std::{
    sync::Arc,
    time::{Duration, SystemTime},
};

/// A direct HTTP client could not be constructed. Secrets are never formatted.
#[derive(Debug, thiserror::Error)]
pub enum OpenError {
    /// An endpoint alias has no configuration.
    #[error("missing direct destination")]
    Destination,
    /// A mounted credential or certificate could not be read.
    #[error("read direct HTTP credential/certificate")]
    File(#[from] std::io::Error),
    /// Invalid TLS, headers, or client configuration.
    #[error("configure direct HTTP client")]
    Http(#[from] reqwest::Error),
    /// A bearer token is not a valid HTTP header value.
    #[error("invalid direct HTTP credential")]
    Credential,
}
struct Endpoint {
    name: String,
    adaptive: bool,
    authorization: Option<HeaderValue>,
    config: EndpointConfig,
    client: Client,
    limit: Limit,
}
/// Process-wide HTTP connection pools and concurrency controllers.
pub(crate) struct Direct {
    endpoints: Vec<Arc<Endpoint>>,
    global_concurrency: usize,
    metrics: WorkerMetrics,
}
impl Direct {
    pub(crate) async fn open(
        config: &DirectConfig,
        destinations: &[String],
        metrics: WorkerMetrics,
    ) -> Result<Self, OpenError> {
        let mut pooled: Vec<Arc<Endpoint>> = Vec::new();
        let mut endpoints = Vec::new();
        for name in destinations {
            let settings = config.endpoints.get(name).ok_or(OpenError::Destination)?;
            if let Some(endpoint) = pooled.iter().find(|e| &e.config == settings) {
                endpoints.push(Arc::clone(endpoint));
                continue;
            }
            let mut headers = HeaderMap::new();
            let key = match &settings.api_key_file {
                Some(path) => Some(std::fs::read_to_string(path)?.trim().to_owned()),
                None => settings.api_key.as_ref().map(|s| s.expose().to_owned()),
            };
            if let Some(key) = key.filter(|key| !key.is_empty()) {
                let mut value = HeaderValue::from_str(&format!("Bearer {key}"))
                    .map_err(|_| OpenError::Credential)?;
                value.set_sensitive(true);
                headers.insert(reqwest::header::AUTHORIZATION, value);
            }
            let authorization = headers.get(reqwest::header::AUTHORIZATION).cloned();
            let mut client = Client::builder().default_headers(headers).retry(reqwest::retry::never())
                .timeout(Duration::from_millis(settings.timeout_ms))
                .connect_timeout(Duration::from_secs(30))
                .pool_idle_timeout(Duration::from_secs(90)).pool_max_idle_per_host(100)
                .min_tls_version(reqwest::tls::Version::TLS_1_2)
                .danger_accept_invalid_certs(settings.insecure_skip_verify)
                // Redirects could move authenticated POSTs to a different destination.
                .redirect(reqwest::redirect::Policy::none());
            if let Some(path) = &settings.ca_cert_file {
                client = client.tls_certs_only(reqwest::Certificate::from_pem_bundle(
                    &std::fs::read(path)?,
                )?);
            }
            if let (Some(cert), Some(key)) = (&settings.client_cert_file, &settings.client_key_file)
            {
                client = client.identity(reqwest::Identity::from_pkcs8_pem(
                    &std::fs::read(cert)?,
                    &std::fs::read(key)?,
                )?);
            }
            let endpoint = Arc::new(Endpoint {
                name: name.clone(),
                adaptive: config.aimd.enabled,
                authorization,
                config: settings.clone(),
                client: client.build()?,
                limit: Limit::new(
                    config.per_endpoint_concurrency,
                    config.aimd.enabled.then(|| config.aimd.clone()),
                ),
            });
            if config.aimd.enabled {
                metrics.aimd(
                    name,
                    config.per_endpoint_concurrency,
                    config.per_endpoint_concurrency,
                    None,
                );
            }
            endpoints.push(Arc::clone(&endpoint));
            pooled.push(endpoint);
        }
        Ok(Self {
            endpoints,
            global_concurrency: config.global_concurrency,
            metrics,
        })
    }
    /// Go constructs the global semaphore per batch pipeline, while endpoint
    /// controllers live on the process-wide resolver. A chunk drains before the
    /// next starts, so the batch's fixed limit may be recreated between chunks.
    pub(crate) fn batch_limit(&self) -> Limit {
        Limit::new(self.global_concurrency, None)
    }
    pub(crate) async fn execute(
        &self,
        global: &Limit,
        destination: usize,
        request: &Request,
        started: impl FnOnce(),
    ) -> LineOutcome {
        let Some(endpoint) = self.endpoints.get(destination) else {
            return error("model_not_found", "model has no direct destination");
        };
        // Acquire endpoint before global, as Go does. Both permits cover all
        // retries and are returned on cancellation when the future is dropped.
        let endpoint_permit = endpoint.limit.acquire().await;
        let global_permit = global.acquire().await;
        self.metrics.add(Counter::DirectRequests, 1);
        started();
        let (outcome, capacity) = endpoint.execute(request).await;
        drop(endpoint_permit);
        let old = endpoint.limit.current();
        endpoint.limit.signal(capacity);
        if endpoint.adaptive {
            let reason = capacity.filter(|v| *v).map(|_| match &outcome {
                LineOutcome::Response {
                    status_code: 429, ..
                } => "429",
                LineOutcome::Response {
                    status_code: 500..=599,
                    ..
                } => "5xx",
                _ => "capacity_retry",
            });
            self.metrics
                .aimd(&endpoint.name, old, endpoint.limit.current(), reason);
        }
        drop(global_permit);
        outcome
    }
}
impl Endpoint {
    async fn execute(&self, request: &Request) -> (LineOutcome, Option<bool>) {
        let Some(path) = &request.endpoint else {
            return (error("INVALID_REQ", "endpoint cannot be empty"), None);
        };
        let Some(payload) = &request.payload else {
            return (error("INVALID_REQ", "request cannot be empty"), None);
        };
        let url = format!(
            "{}/{}",
            self.config.url.trim_end_matches('/'),
            path.trim_start_matches('/')
        );
        let mut headers = HeaderMap::new();
        for (name, value) in &request.headers {
            let (Ok(name), Ok(value)) = (
                HeaderName::from_bytes(name.as_bytes()),
                HeaderValue::from_str(value),
            ) else {
                return (error("INVALID_REQ", "invalid request header"), None);
            };
            headers.insert(name, value);
        }
        // Resty's configured bearer token wins over request-level headers.
        if let Some(value) = &self.authorization {
            headers.insert(reqwest::header::AUTHORIZATION, value.clone());
        }
        let mut had_capacity_retry = false;
        for attempt in 0..=self.config.max_retries {
            let sent = self
                .client
                .post(&url)
                .header("content-type", "application/json")
                .header("x-request-id", request.id.as_str())
                .headers(headers.clone())
                .body(payload.get().to_owned())
                .send()
                .await;
            let mut retry_status = Some(0);
            let mut retry_header = None;
            let response = match sent {
                Ok(response) => {
                    let status = response.status().as_u16();
                    let dropped = response
                        .headers()
                        .get("x-llm-d-request-dropped-reason")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or_default()
                        .to_owned();
                    let retry_after = response
                        .headers()
                        .get("retry-after")
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_owned);
                    retry_status = Some(status);
                    retry_header = retry_after.clone();
                    let mut bytes = Vec::new();
                    let mut stream = response.bytes_stream();
                    let mut read_error = false;
                    while let Some(chunk) = stream.next().await {
                        match chunk {
                            Ok(chunk) => {
                                if bytes.len().saturating_add(chunk.len())
                                    > self.config.max_response_bytes
                                {
                                    return (
                                        error(
                                            "PARSE_ERROR",
                                            "inference response exceeds configured byte limit",
                                        ),
                                        None,
                                    );
                                }
                                bytes.extend_from_slice(&chunk);
                            }
                            Err(_) => {
                                read_error = true;
                                break;
                            }
                        }
                    }
                    if read_error {
                        None
                    } else {
                        Some((status, dropped, retry_after, bytes))
                    }
                }
                Err(_) => None,
            };
            let should_retry = response
                .as_ref()
                .is_none_or(|(s, d, _, _)| retry::retryable(*s, d));
            if attempt < self.config.max_retries && should_retry {
                let status = response.as_ref().map(|r| r.0);
                had_capacity_retry |= status.is_some_and(|s| s == 429 || s >= 500);
                let mut random = [0_u8; 4];
                if OpensslRandom.fill(&mut random).is_err() {
                    return (error("SERVER_ERROR", "retry randomness unavailable"), None);
                }
                let jitter = f64::from(u32::from_be_bytes(random)) / f64::from(u32::MAX);
                // Resty retains a response wrapper with status zero on network
                // errors, so these use the normal exponential attempt number.
                let delay = retry::delay(
                    &self.config,
                    retry_status,
                    attempt.saturating_add(1),
                    retry_header.as_deref(),
                    SystemTime::now(),
                    jitter,
                );
                tokio::time::sleep(delay).await;
                continue;
            }
            return match response {
                None => (
                    error("SERVER_ERROR", "failed to execute inference request"),
                    None,
                ),
                Some((status, dropped, _, body)) => {
                    let outcome = response_outcome(status, &dropped, &body, request.id.as_str());
                    let signal = matches!(outcome, LineOutcome::Response { .. }).then_some(
                        status == 429 || status >= 500 || (status == 200 && had_capacity_retry),
                    );
                    (outcome, signal)
                }
            };
        }
        (error("SERVER_ERROR", "inference attempts exhausted"), None)
    }
}
fn error(code: &str, message: &str) -> LineOutcome {
    LineOutcome::Error {
        code: code.to_owned(),
        message: message.to_owned(),
    }
}
/// Go returns request-level errors for TTL shedding and malformed success JSON.
/// Non-200 responses retain their status and an OpenAI-shaped JSON object.
fn response_outcome(status: u16, dropped: &str, body: &[u8], request_id: &str) -> LineOutcome {
    if status != 200 && dropped == "rejected-ttl-expired" {
        return error(
            batch_gateway_core::batches::ledger::BATCH_EXPIRED,
            crate::codes::BATCH_EXPIRED_MESSAGE,
        );
    }
    let parsed = if body.is_empty() {
        Some(if status == 200 {
            serde_json::Value::Null
        } else {
            serde_json::json!({})
        })
    } else {
        serde_json::from_slice::<serde_json::Value>(body)
            .ok()
            .filter(|v| v.is_object() || v.is_null())
    };
    let body = match parsed {
        Some(body) => body,
        None if status == 200 => return error("PARSE_ERROR", "response body could not be parsed"),
        None => {
            let kind = match status {
                400 => "invalid_request_error",
                401 | 403 => "authentication_error",
                429 => "rate_limit_error",
                500..=599 => "server_error",
                _ => "unknown_error",
            };
            serde_json::json!({"error":{"message":String::from_utf8_lossy(body),"type":kind}})
        }
    };
    LineOutcome::Response {
        status_code: status,
        request_id: request_id.to_owned(),
        body: ResponseBody::Inline(Bytes::from(body.to_string())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn go_response_shapes() {
        for (status, input, expected) in [
            (200, "", serde_json::Value::Null),
            (400, "", serde_json::json!({})),
            (400, "null", serde_json::Value::Null),
            (
                400,
                "bad request",
                serde_json::json!({"error":{"message":"bad request","type":"invalid_request_error"}}),
            ),
            (
                503,
                "[]",
                serde_json::json!({"error":{"message":"[]","type":"server_error"}}),
            ),
            (200, "{\"ok\":true}", serde_json::json!({"ok":true})),
        ] {
            let LineOutcome::Response {
                body: ResponseBody::Inline(body),
                request_id,
                status_code,
            } = response_outcome(status, "", input.as_bytes(), "submitted-id")
            else {
                panic!("expected HTTP response")
            };
            assert_eq!(status_code, status);
            assert_eq!(request_id, "submitted-id");
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
                expected
            );
        }
        for body in ["[]", "true", "malformed"] {
            assert!(
                matches!(response_outcome(200, "", body.as_bytes(), "id"), LineOutcome::Error {code, ..} if code == "PARSE_ERROR")
            );
        }
    }
}
