//! Prometheus metrics of the process, in one registry passed to every role.
//!
//! The families without a `batch_gateway_` prefix carry the names, labels,
//! label values and buckets of the API server and file storage client the
//! gateway replaces; `rust/docs/metrics.md` maps every family.

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::http::StatusCode;

use batch_gateway_core::files::store::observed::{
    StoreComponent, StoreObserver, StoreOperation, StoreStatus,
};
use prometheus::{
    Encoder as _, HistogramOpts, HistogramVec, IntCounter, IntCounterVec, IntGaugeVec, Opts,
    Registry, TextEncoder,
};

/// Path label of requests outside the route table: the pattern of the
/// catch-all route.
pub const UNMATCHED_ROUTE: &str = "/";

/// Every metric family of the process.
#[derive(Clone, Debug)]
pub struct Metrics {
    /// Shared metric handles.
    inner: Arc<MetricsInner>,
}

/// Shared storage for [`Metrics`].
#[derive(Debug)]
struct MetricsInner {
    /// Registry the families are registered in.
    registry: Registry,
    /// Completed HTTP requests by method, path and status.
    http_requests: IntCounterVec,
    /// HTTP request duration until the response body ended, by method,
    /// path and status.
    http_duration: HistogramVec,
    /// HTTP requests in progress by method and path.
    http_in_flight: IntGaugeVec,
    /// Byte store operations by operation, component and status.
    file_storage: IntCounterVec,
    /// File bytes received in uploads.
    upload_bytes: IntCounter,
    /// File bytes sent in downloads.
    download_bytes: IntCounter,
    /// Requests whose owner is the configured default tenant.
    default_tenant_requests: IntCounter,
    /// Garbage collection passes by sweep and result.
    gc_runs: IntCounterVec,
    /// Items handled by garbage collection, by sweep and outcome.
    gc_items: IntCounterVec,
    /// Last successful pass per registered GC sweep.
    gc_last_success: IntGaugeVec,
}

/// A metric family could not be created or registered.
#[derive(Debug, thiserror::Error)]
#[error("register metrics")]
pub struct MetricsError(#[source] pub prometheus::Error);

/// Encoding the exposition failed.
#[derive(Debug, thiserror::Error)]
#[error("encode metrics")]
pub struct EncodeError(#[source] prometheus::Error);

impl Metrics {
    /// Create and register every family in a new registry.
    ///
    /// # Errors
    ///
    /// Returns [`MetricsError`] if a family is invalid or registered twice.
    pub fn new() -> Result<Self, MetricsError> {
        use batch_gateway_core::api::metrics as names;
        let registry = Registry::new();
        let http_requests = IntCounterVec::new(
            Opts::new(names::HTTP_REQUESTS_TOTAL, names::HTTP_REQUESTS_TOTAL_HELP),
            &["method", "path", "status"],
        )
        .map_err(MetricsError)?;
        let http_duration = HistogramVec::new(
            HistogramOpts::new(
                names::HTTP_REQUEST_DURATION_SECONDS,
                names::HTTP_REQUEST_DURATION_SECONDS_HELP,
            ),
            &["method", "path", "status"],
        )
        .map_err(MetricsError)?;
        let http_in_flight = IntGaugeVec::new(
            Opts::new(
                names::HTTP_REQUESTS_IN_FLIGHT,
                names::HTTP_REQUESTS_IN_FLIGHT_HELP,
            ),
            &["method", "path"],
        )
        .map_err(MetricsError)?;
        let file_storage = IntCounterVec::new(
            Opts::new(
                names::FILE_STORAGE_OPERATIONS_TOTAL,
                names::FILE_STORAGE_OPERATIONS_TOTAL_HELP,
            ),
            &["operation", "component", "status"],
        )
        .map_err(MetricsError)?;
        let upload_bytes = IntCounter::new(
            names::FILE_UPLOAD_BYTES_TOTAL,
            names::FILE_UPLOAD_BYTES_TOTAL_HELP,
        )
        .map_err(MetricsError)?;
        let download_bytes = IntCounter::new(
            names::FILE_DOWNLOAD_BYTES_TOTAL,
            names::FILE_DOWNLOAD_BYTES_TOTAL_HELP,
        )
        .map_err(MetricsError)?;
        let default_tenant_requests = IntCounter::new(
            names::DEFAULT_TENANT_REQUESTS_TOTAL,
            names::DEFAULT_TENANT_REQUESTS_TOTAL_HELP,
        )
        .map_err(MetricsError)?;
        let gc_runs = IntCounterVec::new(
            Opts::new("batch_gateway_gc_runs_total", "Garbage collection passes."),
            &["sweep", "result"],
        )
        .map_err(MetricsError)?;
        let gc_items = IntCounterVec::new(
            Opts::new(
                "batch_gateway_gc_items_total",
                "Items handled by garbage collection.",
            ),
            &["sweep", "outcome"],
        )
        .map_err(MetricsError)?;
        let gc_last_success = IntGaugeVec::new(
            Opts::new(
                "batch_gateway_gc_last_success_timestamp_seconds",
                "Unix timestamp of the last successful GC pass; zero before the first success.",
            ),
            &["sweep"],
        )
        .map_err(MetricsError)?;
        for collector in [
            Box::new(http_requests.clone()) as Box<dyn prometheus::core::Collector>,
            Box::new(http_duration.clone()),
            Box::new(http_in_flight.clone()),
            Box::new(file_storage.clone()),
            Box::new(upload_bytes.clone()),
            Box::new(download_bytes.clone()),
            Box::new(default_tenant_requests.clone()),
            Box::new(gc_runs.clone()),
            Box::new(gc_items.clone()),
            Box::new(gc_last_success.clone()),
        ] {
            registry.register(collector).map_err(MetricsError)?;
        }
        Ok(Self {
            inner: Arc::new(MetricsInner {
                registry,
                http_requests,
                http_duration,
                http_in_flight,
                file_storage,
                upload_bytes,
                download_bytes,
                default_tenant_requests,
                gc_runs,
                gc_items,
                gc_last_success,
            }),
        })
    }

    /// The registry, for roles that register families of their own.
    #[must_use]
    pub fn registry(&self) -> &Registry {
        &self.inner.registry
    }

    /// Count a request as started; the returned guard counts it as finished
    /// with the status it is given when dropped.
    #[must_use]
    pub fn request_started(&self, method: &'static str, path: &'static str) -> RequestGuard {
        let in_flight = self.inner.http_in_flight.with_label_values(&[method, path]);
        in_flight.inc();
        RequestGuard {
            metrics: self.clone(),
            method,
            path,
            status: None,
            started: Instant::now(),
            in_flight,
        }
    }

    /// Record a completed request.
    fn request_finished(&self, method: &str, path: &str, status: u16, elapsed: Duration) {
        let parsed = StatusCode::from_u16(status);
        let owned;
        let status_label = match &parsed {
            Ok(code) => code.as_str(),
            Err(_) => {
                owned = status.to_string();
                owned.as_str()
            }
        };
        let labels = [method, path, status_label];
        self.inner.http_requests.with_label_values(&labels).inc();
        self.inner
            .http_duration
            .with_label_values(&labels)
            .observe(elapsed.as_secs_f64());
    }

    /// Count received upload bytes.
    pub fn uploaded(&self, bytes: usize) {
        self.inner
            .upload_bytes
            .inc_by(u64::try_from(bytes).unwrap_or(u64::MAX));
    }

    /// Count sent download bytes.
    pub fn downloaded(&self, bytes: usize) {
        self.inner
            .download_bytes
            .inc_by(u64::try_from(bytes).unwrap_or(u64::MAX));
    }

    /// Count a request served as the default tenant.
    pub fn default_tenant_request(&self) {
        self.inner.default_tenant_requests.inc();
    }

    /// Record a successful garbage collection pass and the items it
    /// handled, as `(outcome, count)` pairs.
    pub fn gc_succeeded(&self, sweep: &str, items: &[(&'static str, u64)]) {
        self.inner.gc_runs.with_label_values(&[sweep, "ok"]).inc();
        self.inner
            .gc_last_success
            .with_label_values(&[sweep])
            .set(crate::progress::unix_seconds());
        for (outcome, count) in items {
            self.inner
                .gc_items
                .with_label_values(&[sweep, outcome])
                .inc_by(*count);
        }
    }

    /// Expose a registered sweep even if its first pass hangs or fails.
    pub fn gc_registered(&self, sweep: &str) {
        self.inner
            .gc_last_success
            .with_label_values(&[sweep])
            .set(0);
        for result in ["ok", "error"] {
            self.inner.gc_runs.with_label_values(&[sweep, result]);
        }
    }

    /// Record a failed garbage collection pass.
    pub fn gc_failed(&self, sweep: &str) {
        self.inner
            .gc_runs
            .with_label_values(&[sweep, "error"])
            .inc();
    }

    /// The Prometheus text exposition of every family.
    ///
    /// # Errors
    ///
    /// Returns [`EncodeError`] if encoding fails.
    pub fn encode(&self) -> Result<Vec<u8>, EncodeError> {
        let mut buffer = Vec::new();
        TextEncoder::new()
            .encode(&self.inner.registry.gather(), &mut buffer)
            .map_err(EncodeError)?;
        Ok(buffer)
    }
}

impl StoreObserver for Metrics {
    fn file_storage(
        &self,
        operation: StoreOperation,
        component: StoreComponent,
        status: StoreStatus,
    ) {
        self.inner
            .file_storage
            .with_label_values(&[operation.as_str(), component.as_str(), status.as_str()])
            .inc();
    }
}

/// An HTTP request in progress. Dropping it decrements the in-flight gauge
/// and, once a status is set, counts the request and records its duration,
/// so a request whose response body is streamed is finished when the body
/// ends or the client goes away.
#[derive(Debug)]
pub struct RequestGuard {
    /// Where to record.
    metrics: Metrics,
    /// Method label.
    method: &'static str,
    /// Path label.
    path: &'static str,
    /// Response status, once known.
    status: Option<u16>,
    /// When the request started.
    started: Instant,
    /// The in-flight series of the request.
    in_flight: prometheus::IntGauge,
}

impl RequestGuard {
    /// Set the response status.
    pub const fn respond(&mut self, status: u16) {
        self.status = Some(status);
    }

    /// Time since the request started.
    #[must_use]
    pub fn elapsed(&self) -> Duration {
        self.started.elapsed()
    }
}

impl Drop for RequestGuard {
    fn drop(&mut self) {
        self.in_flight.dec();
        if let Some(status) = self.status {
            self.metrics
                .request_finished(self.method, self.path, status, self.started.elapsed());
        }
    }
}

#[cfg(test)]
mod tests {
    use batch_gateway_core::files::store::observed::{
        StoreComponent, StoreObserver as _, StoreOperation, StoreStatus,
    };

    use crate::metrics::Metrics;

    fn exposition(metrics: &Metrics) -> String {
        String::from_utf8(metrics.encode().unwrap()).unwrap()
    }

    #[test]
    fn requests_are_counted_when_the_guard_drops() {
        let metrics = Metrics::new().unwrap();
        let mut guard = metrics.request_started("GET", "/v1/files");
        assert!(
            exposition(&metrics)
                .contains("http_requests_in_flight{method=\"GET\",path=\"/v1/files\"} 1")
        );
        guard.respond(200);
        assert!(!exposition(&metrics).contains("http_requests_total"));
        drop(guard);
        let text = exposition(&metrics);
        assert!(text.contains("http_requests_in_flight{method=\"GET\",path=\"/v1/files\"} 0"));
        assert!(
            text.contains(
                "http_requests_total{method=\"GET\",path=\"/v1/files\",status=\"200\"} 1"
            )
        );
        assert!(text.contains(
            "http_request_duration_seconds_count{method=\"GET\",path=\"/v1/files\",status=\"200\"} 1"
        ));
        for bound in [
            "0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "10", "+Inf",
        ] {
            assert!(
                text.contains(&format!(
                    "http_request_duration_seconds_bucket{{method=\"GET\",path=\"/v1/files\",status=\"200\",le=\"{bound}\"}}"
                )),
                "{bound}\n{text}"
            );
        }
        assert_eq!(
            text.matches("http_request_duration_seconds_bucket{")
                .count(),
            12
        );

        let abandoned = metrics.request_started("POST", "/v1/files");
        drop(abandoned);
        let text = exposition(&metrics);
        assert!(text.contains("http_requests_in_flight{method=\"POST\",path=\"/v1/files\"} 0"));
        assert!(
            !text.contains("http_requests_total{method=\"POST\""),
            "{text}"
        );
    }

    #[test]
    fn file_storage_operations_carry_role_labels() {
        let metrics = Metrics::new().unwrap();
        metrics.file_storage(
            StoreOperation::Store,
            StoreComponent::Apiserver,
            StoreStatus::Success,
        );
        metrics.file_storage(
            StoreOperation::Retrieve,
            StoreComponent::Processor,
            StoreStatus::Exhausted,
        );
        metrics.file_storage(
            StoreOperation::Delete,
            StoreComponent::GarbageCollector,
            StoreStatus::Success,
        );
        let text = exposition(&metrics);
        for line in [
            "file_storage_operations_total{component=\"apiserver\",operation=\"store\",status=\"success\"} 1",
            "file_storage_operations_total{component=\"processor\",operation=\"retrieve\",status=\"exhausted\"} 1",
            "file_storage_operations_total{component=\"garbage-collector\",operation=\"delete\",status=\"success\"} 1",
        ] {
            assert!(text.contains(line), "{line}\n{text}");
        }
    }

    #[test]
    fn file_and_gc_counters() {
        let metrics = Metrics::new().unwrap();
        metrics.uploaded(10);
        metrics.downloaded(4);
        metrics.default_tenant_request();
        metrics.gc_succeeded("files", &[("purged", 2), ("expired", 0)]);
        metrics.gc_failed("files");
        let text = exposition(&metrics);
        assert!(text.contains("batch_gateway_file_upload_bytes_total 10"));
        assert!(text.contains("batch_gateway_file_download_bytes_total 4"));
        assert!(text.contains("batch_gateway_default_tenant_requests_total 1"));
        assert!(text.contains("batch_gateway_gc_runs_total{result=\"ok\",sweep=\"files\"} 1"));
        assert!(text.contains("batch_gateway_gc_runs_total{result=\"error\",sweep=\"files\"} 1"));
        assert!(
            text.contains("batch_gateway_gc_items_total{outcome=\"purged\",sweep=\"files\"} 2")
        );
    }

    #[test]
    fn roles_register_in_the_shared_registry() {
        let metrics = Metrics::new().unwrap();
        batch_gateway_worker::metrics::WorkerMetrics::new(metrics.registry()).unwrap();
        let text = exposition(&metrics);
        assert!(text.contains("# TYPE total_workers gauge"), "{text}");
        assert!(text.contains("batch_gateway_worker_batches_claimed_total 0"));
        assert!(batch_gateway_worker::metrics::WorkerMetrics::new(metrics.registry()).is_err());
    }
}
