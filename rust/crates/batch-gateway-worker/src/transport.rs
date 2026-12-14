//! The llm-d-async producers of a worker: one per request queue, all
//! receiving from the same result route.

use std::time::Duration;

use llm_d_async_producer::{
    clock::{OpensslTokens, SystemClock},
    producer::Producer,
    redis_sortedset::{self, RedisConfig, RedisProducer},
    sql::{self, SqlConfig, SqlProducer},
    wire::QueueName,
};
use tokio::sync::watch;

use crate::config::{ConfigError, TransportConfig};

/// Opening a producer failed.
#[derive(Debug, thiserror::Error)]
pub enum TransportError {
    /// Direct HTTP clients could not be constructed.
    #[error("open direct dispatch")]
    Direct(#[from] crate::direct::OpenError),
    /// The transport configuration is unusable.
    #[error("invalid transport configuration")]
    Config(#[from] ConfigError),
    /// A Redis producer could not be opened.
    #[error("open redis producer")]
    Redis(#[from] redis_sortedset::OpenError),
    /// A Postgres producer could not be opened.
    #[error("open sql producer")]
    Sql(#[from] sql::OpenError),
}

/// The producers of a worker.
pub(crate) struct Transports {
    /// Producer of the first request queue, also used to receive, cancel
    /// and acknowledge.
    results: Option<Box<dyn Producer>>,
    /// Direct HTTP backend, without a result queue.
    pub(crate) direct: Option<crate::direct::Direct>,
    /// Producers of the other request queues, in router queue order.
    others: Vec<Box<dyn Producer>>,
    /// Result-notification listener liveness, when supported by the transport.
    result_listener: Option<watch::Receiver<bool>>,
}

impl std::fmt::Debug for Transports {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Transports")
            .field("queues", &self.others.len().saturating_add(1))
            .finish_non_exhaustive()
    }
}

/// A queue name, rejecting the empty string.
fn queue(name: &str) -> Result<QueueName, ConfigError> {
    QueueName::new(name).map_err(|_empty| ConfigError::EmptyQueue)
}

impl Transports {
    /// Open one producer per queue in `queues`.
    pub(crate) async fn open(
        config: &TransportConfig,
        queues: &[String],
        metrics: crate::metrics::WorkerMetrics,
    ) -> Result<Self, TransportError> {
        if let TransportConfig::Direct(config) = config {
            return Ok(Self {
                results: None,
                others: Vec::new(),
                result_listener: None,
                direct: Some(crate::direct::Direct::open(config, queues, metrics).await?),
            });
        }
        let mut producers: Vec<Box<dyn Producer>> = Vec::with_capacity(queues.len());
        let mut result_listener = None;
        for name in queues {
            let producer: Box<dyn Producer> = match config {
                TransportConfig::Direct(_) => return Err(ConfigError::NoRoutes.into()),
                TransportConfig::Redis(redis) => {
                    let mut settings =
                        RedisConfig::new(redis.url.expose(), queue(&redis.result_queue)?);
                    settings.request_queue = queue(name)?;
                    settings.lease_ttl = Duration::from_millis(redis.result_lease_ms);
                    settings.reclaim_interval = Duration::from_millis(redis.reclaim_interval_ms);
                    settings.response_timeout = Duration::from_millis(redis.response_timeout_ms);
                    Box::new(RedisProducer::open(settings, SystemClock, OpensslTokens).await?)
                }
                TransportConfig::Sql(postgres) => {
                    let mut settings =
                        SqlConfig::new(postgres.url.expose(), queue(&postgres.result_queue)?);
                    settings.request_queue = queue(name)?;
                    settings.lease_ttl = Duration::from_millis(postgres.result_lease_ms);
                    settings.poll_interval = Duration::from_millis(postgres.poll_interval_ms);
                    settings.max_connections = postgres.max_connections;
                    settings.result_notifications =
                        postgres.result_notifications && producers.is_empty();
                    let sql = SqlProducer::open(settings, SystemClock, OpensslTokens).await?;
                    if producers.is_empty() {
                        result_listener = sql.result_listener_connected();
                    }
                    Box::new(sql)
                }
            };
            producers.push(producer);
        }
        let mut producers = producers.into_iter();
        let results = producers.next().ok_or(ConfigError::NoRoutes)?;
        Ok(Self {
            results: Some(results),
            direct: None,
            others: producers.collect(),
            result_listener,
        })
    }

    /// The producer of queue `index`.
    pub(crate) fn queue(&self, index: usize) -> Option<&dyn Producer> {
        match index.checked_sub(1) {
            None => self.results.as_deref(),
            Some(other) => self.others.get(other).map(Box::as_ref),
        }
    }

    /// The producer that receives, cancels and acknowledges.
    pub(crate) fn results(&self) -> Option<&dyn Producer> {
        self.results.as_deref()
    }

    /// Whether the result listener has a live session; `None` without
    /// result notifications.
    pub(crate) fn result_listener_connected(&self) -> Option<watch::Receiver<bool>> {
        self.result_listener.clone()
    }

    /// Close every producer.
    pub(crate) async fn close(&self) {
        for producer in self.results.iter().chain(&self.others) {
            if let Err(error) = producer.close().await {
                tracing::warn!(error = %error, "closing llm-d-async producer failed");
            }
        }
    }
}
