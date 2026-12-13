//! An independent GC-role task publishes cached catalog snapshots. Scraping is
//! never coupled to database latency. Failed reads retain the last good values
//! and their timestamp, allowing alerts to reject stale observations.

use std::time::{SystemTime, UNIX_EPOCH};

use batch_gateway_postgres::{
    migrations::SchemaTables,
    pool::Database,
    progress::{self, ProgressRow},
};
use prometheus::{IntCounter, IntGauge, IntGaugeVec, Opts, Registry};

use crate::{config::ProgressConfig, metrics::MetricsError, shutdown::Shutdown};

/// Seconds since the Unix epoch, or zero if the system clock is invalid.
pub(crate) fn unix_seconds() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |time| i64::try_from(time.as_secs()).unwrap_or(i64::MAX))
}

/// Snapshot metrics. Series have only four batch statuses or three file reasons.
pub struct ProgressMetrics {
    batches: IntGaugeVec,
    age: IntGaugeVec,
    requests: IntGaugeVec,
    unowned: IntGaugeVec,
    unowned_age: IntGaugeVec,
    overdue: IntGaugeVec,
    files: IntGaugeVec,
    file_age: IntGaugeVec,
    success: IntGauge,
    last_success: IntGauge,
    errors: IntCounter,
}

impl ProgressMetrics {
    /// Register with this process's existing registry.
    ///
    /// # Errors
    /// Returns a registration error, including duplicate collection.
    pub fn new(registry: &Registry) -> Result<Self, MetricsError> {
        let gauge = |name, help, label| IntGaugeVec::new(Opts::new(name, help), &[label]);
        let metrics = Self {
            batches: gauge("batch_gateway_active_batches", "Nonterminal batches in the shared catalog.", "status").map_err(MetricsError)?,
            age: gauge("batch_gateway_oldest_progress_age_seconds", "Oldest time since a nonterminal batch advanced its status or request counts.", "status").map_err(MetricsError)?,
            requests: gauge("batch_gateway_pending_requests", "Known unfinished requests in nonterminal batches; ingest may not yet know the total.", "status").map_err(MetricsError)?,
            unowned: gauge("batch_gateway_unowned_batches", "Nonterminal batches without a live ownership lease.", "status").map_err(MetricsError)?,
            unowned_age: gauge("batch_gateway_oldest_unowned_age_seconds", "Oldest time since a nonterminal batch became claimable.", "status").map_err(MetricsError)?,
            overdue: gauge("batch_gateway_overdue_batches", "Nonterminal batches past their completion deadline.", "status").map_err(MetricsError)?,
            files: gauge("batch_gateway_cleanup_pending_files", "Files awaiting abandoned-upload, expiry or deletion cleanup, including leased work.", "reason").map_err(MetricsError)?,
            file_age: gauge("batch_gateway_oldest_cleanup_age_seconds", "Oldest time since file cleanup became due; cleanup retries do not reset it.", "reason").map_err(MetricsError)?,
            success: IntGauge::new("batch_gateway_progress_collection_success", "Whether the last catalog snapshot succeeded; zero before the first success.").map_err(MetricsError)?,
            last_success: IntGauge::new("batch_gateway_progress_last_success_timestamp_seconds", "Unix timestamp of the last complete catalog snapshot; zero before the first success.").map_err(MetricsError)?,
            errors: IntCounter::new("batch_gateway_progress_collection_errors_total", "Failed or timed-out catalog snapshots.").map_err(MetricsError)?,
        };
        for collector in [
            Box::new(metrics.batches.clone()) as Box<dyn prometheus::core::Collector>,
            Box::new(metrics.age.clone()),
            Box::new(metrics.requests.clone()),
            Box::new(metrics.unowned.clone()),
            Box::new(metrics.unowned_age.clone()),
            Box::new(metrics.overdue.clone()),
            Box::new(metrics.files.clone()),
            Box::new(metrics.file_age.clone()),
            Box::new(metrics.success.clone()),
            Box::new(metrics.last_success.clone()),
            Box::new(metrics.errors.clone()),
        ] {
            registry.register(collector).map_err(MetricsError)?;
        }
        Ok(metrics)
    }

    fn record(&self, rows: &[ProgressRow]) {
        // The SQL always returns all seven categories, including their zeros.
        // Publish freshness last, after every value belongs to the new snapshot.
        for row in rows {
            let labels = [row.state.as_str()];
            if row.kind == "batch" {
                self.batches.with_label_values(&labels).set(row.items);
                self.age.with_label_values(&labels).set(row.oldest_age);
                self.requests
                    .with_label_values(&labels)
                    .set(row.pending_requests);
                self.unowned.with_label_values(&labels).set(row.unowned);
                self.unowned_age
                    .with_label_values(&labels)
                    .set(row.unowned_age);
                self.overdue.with_label_values(&labels).set(row.overdue);
            } else {
                self.files.with_label_values(&labels).set(row.items);
                self.file_age.with_label_values(&labels).set(row.oldest_age);
            }
        }
        self.success.set(1);
        self.last_success.set(unix_seconds());
    }

    fn failed(&self) {
        self.success.set(0);
        self.errors.inc();
    }

    /// Collect until shutdown. Each read and the whole task are bounded, and
    /// missed ticks never create concurrent queries or a catch-up burst.
    pub async fn run(
        self,
        db: Database,
        tables: SchemaTables,
        config: ProgressConfig,
        mut shutdown: Shutdown,
    ) {
        let mut ticks = tokio::time::interval(config.interval);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                () = shutdown.signalled() => break,
                _ = ticks.tick() => {},
            }
            let result = tokio::select! {
                () = shutdown.signalled() => break,
                result = tokio::time::timeout(config.timeout, progress::snapshot(&db, &tables)) => result,
            };
            match result {
                Ok(Ok(rows)) => self.record(&rows),
                Ok(Err(error)) => {
                    self.failed();
                    tracing::warn!(%error, "progress snapshot failed");
                }
                Err(_) => {
                    self.failed();
                    tracing::warn!("progress snapshot timed out");
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prometheus::Encoder as _;

    #[test]
    fn failed_snapshots_preserve_values_and_freshness() {
        let registry = Registry::new();
        let metrics = ProgressMetrics::new(&registry).unwrap();
        assert_eq!(metrics.last_success.get(), 0);
        metrics.record(&[ProgressRow {
            kind: "batch".into(),
            state: "in_progress".into(),
            items: 2,
            oldest_age: 900,
            pending_requests: 3,
            unowned: 1,
            unowned_age: 70,
            overdue: 0,
        }]);
        let stamp = metrics.last_success.get();
        metrics.failed();
        assert_eq!(metrics.success.get(), 0);
        assert_eq!(metrics.last_success.get(), stamp);
        assert_eq!(metrics.age.with_label_values(&["in_progress"]).get(), 900);
        let mut encoded = Vec::new();
        prometheus::TextEncoder::new()
            .encode(&registry.gather(), &mut encoded)
            .unwrap();
        let text = String::from_utf8(encoded).unwrap();
        assert!(text.contains("batch_gateway_progress_collection_errors_total 1"));
        assert!(!text.contains("tenant") && !text.contains("batch_id"));
    }
}
