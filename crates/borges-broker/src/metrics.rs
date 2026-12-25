//! Zero-dependency HTTP observability server exposing Prometheus `/metrics`
//! (with lock-free P50/P99/P999 latency histograms and flusher backpressure gauges)
//! and Kubernetes `/healthz` & `/readyz` probes.

use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::time::Duration;

use anyhow::Result;
use borges_storage::{ClusterMeta, StorageManager};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tracing::{debug, info};

const LATENCY_BUCKETS_US: [u64; 12] = [
    500,       // 0.5ms
    1_000,     // 1ms
    2_000,     // 2ms
    5_000,     // 5ms
    10_000,    // 10ms
    25_000,    // 25ms
    50_000,    // 50ms
    100_000,   // 100ms
    250_000,   // 250ms
    500_000,   // 500ms
    1_000_000, // 1s
    5_000_000, // 5s
];

const LATENCY_BUCKET_LABELS: [&str; 12] = [
    "0.0005", "0.001", "0.002", "0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "5",
];

/// Lock-free Prometheus histogram storing microsecond observations in fixed exponential buckets.
pub struct LatencyHistogram {
    buckets: [AtomicU64; 12],
    count: AtomicU64,
    sum_us: AtomicU64,
}

impl Default for LatencyHistogram {
    fn default() -> Self {
        Self {
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            count: AtomicU64::new(0),
            sum_us: AtomicU64::new(0),
        }
    }
}

impl LatencyHistogram {
    pub fn observe(&self, d: Duration) {
        let us = u64::try_from(d.as_micros()).unwrap_or(u64::MAX);
        for (i, &bound) in LATENCY_BUCKETS_US.iter().enumerate() {
            if us <= bound {
                self.buckets[i].fetch_add(1, Ordering::Relaxed);
            }
        }
        self.count.fetch_add(1, Ordering::Relaxed);
        self.sum_us.fetch_add(us, Ordering::Relaxed);
    }

    fn render_prometheus(&self, out: &mut String, name: &str, help: &str) {
        let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} histogram");
        for (i, label) in LATENCY_BUCKET_LABELS.iter().enumerate() {
            let v = self.buckets[i].load(Ordering::Relaxed);
            let _ = writeln!(out, "{name}_bucket{{le=\"{label}\"}} {v}");
        }
        let total = self.count.load(Ordering::Relaxed);
        let sum_secs = (self.sum_us.load(Ordering::Relaxed) as f64) / 1_000_000.0;
        let _ = writeln!(out, "{name}_bucket{{le=\"+Inf\"}} {total}");
        let _ = writeln!(out, "{name}_sum {sum_secs:.6}");
        let _ = writeln!(out, "{name}_count {total}");
    }
}

/// Lock-free broker counters & latency histograms updated on the Kafka TCP hot path.
#[derive(Default)]
pub struct BrokerMetrics {
    pub active_connections: AtomicI64,
    pub produce_requests_total: AtomicU64,
    pub produce_errors_total: AtomicU64,
    pub produce_bytes_total: AtomicU64,
    pub fetch_requests_total: AtomicU64,
    pub fetch_errors_total: AtomicU64,
    pub fetch_bytes_total: AtomicU64,
    pub produce_latency: LatencyHistogram,
    pub fetch_latency: LatencyHistogram,
    draining: AtomicBool,
}

impl BrokerMetrics {
    pub fn set_draining(&self, draining: bool) {
        self.draining.store(draining, Ordering::SeqCst);
    }

    pub fn is_draining(&self) -> bool {
        self.draining.load(Ordering::SeqCst)
    }

    pub fn render_prometheus(&self, cluster: Option<&dyn ClusterMeta>) -> String {
        self.render_prometheus_with_storage(cluster, None)
    }

    pub fn render_prometheus_with_storage(
        &self,
        cluster: Option<&dyn ClusterMeta>,
        storage: Option<&StorageManager>,
    ) -> String {
        let mut out = String::with_capacity(4096);
        let _ = writeln!(
            out,
            "# HELP borges_active_connections Current open Kafka TCP client connections.\n\
             # TYPE borges_active_connections gauge\n\
             borges_active_connections {}",
            self.active_connections.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP borges_draining 1 if this broker is currently draining for graceful shutdown.\n\
             # TYPE borges_draining gauge\n\
             borges_draining {}",
            i32::from(self.is_draining())
        );
        let _ = writeln!(
            out,
            "# HELP borges_produce_requests_total Total Kafka Produce requests handled.\n\
             # TYPE borges_produce_requests_total counter\n\
             borges_produce_requests_total {}",
            self.produce_requests_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP borges_produce_errors_total Total Kafka Produce requests returning protocol/transport errors.\n\
             # TYPE borges_produce_errors_total counter\n\
             borges_produce_errors_total {}",
            self.produce_errors_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP borges_produce_bytes_total Total Kafka Produce request body bytes received.\n\
             # TYPE borges_produce_bytes_total counter\n\
             borges_produce_bytes_total {}",
            self.produce_bytes_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP borges_fetch_requests_total Total Kafka Fetch requests handled.\n\
             # TYPE borges_fetch_requests_total counter\n\
             borges_fetch_requests_total {}",
            self.fetch_requests_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP borges_fetch_errors_total Total Kafka Fetch requests returning protocol/transport errors.\n\
             # TYPE borges_fetch_errors_total counter\n\
             borges_fetch_errors_total {}",
            self.fetch_errors_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP borges_fetch_bytes_total Total Kafka Fetch response frame bytes sent.\n\
             # TYPE borges_fetch_bytes_total counter\n\
             borges_fetch_bytes_total {}",
            self.fetch_bytes_total.load(Ordering::Relaxed)
        );

        self.produce_latency.render_prometheus(
            &mut out,
            "borges_produce_duration_seconds",
            "End-to-end Kafka Produce request latency in seconds.",
        );
        self.fetch_latency.render_prometheus(
            &mut out,
            "borges_fetch_duration_seconds",
            "End-to-end Kafka Fetch request latency in seconds.",
        );

        let (flusher_bytes, bp_rejects) = match storage {
            Some(s) => (
                s.flusher_buffered_bytes(),
                s.flusher_backpressure_rejects_total(),
            ),
            None => (0, 0),
        };
        let _ = writeln!(
            out,
            "# HELP borges_flusher_buffered_bytes Current bytes held across StreamsetFlusher queue, pending buffer, and in-flight S3 PUTs.\n\
             # TYPE borges_flusher_buffered_bytes gauge\n\
             borges_flusher_buffered_bytes {flusher_bytes}"
        );
        let _ = writeln!(
            out,
            "# HELP borges_flusher_backpressure_rejects_total Total StreamsetFlusher enqueue rejections due to byte-budget exhaustion.\n\
             # TYPE borges_flusher_backpressure_rejects_total counter\n\
             borges_flusher_backpressure_rejects_total {bp_rejects}"
        );

        let (broker_id, lease_valid, is_leader, alive_brokers) = match cluster {
            Some(c) => (
                c.broker_id(),
                i32::from(c.is_local_lease_valid()),
                i32::from(c.is_raft_leader()),
                c.list_alive_brokers().len(),
            ),
            None => (0, 1, 1, 1),
        };
        let _ = writeln!(
            out,
            "# HELP borges_broker_id Configured broker ID.\n\
             # TYPE borges_broker_id gauge\n\
             borges_broker_id {broker_id}"
        );
        let _ = writeln!(
            out,
            "# HELP borges_broker_lease_valid 1 if this broker currently holds a valid controller lease, 0 otherwise.\n\
             # TYPE borges_broker_lease_valid gauge\n\
             borges_broker_lease_valid {lease_valid}"
        );
        let _ = writeln!(
            out,
            "# HELP borges_raft_is_leader 1 if this node is the current Raft metadata leader, 0 otherwise.\n\
             # TYPE borges_raft_is_leader gauge\n\
             borges_raft_is_leader {is_leader}"
        );
        let _ = writeln!(
            out,
            "# HELP borges_alive_brokers Number of currently alive brokers registered in cluster metadata.\n\
             # TYPE borges_alive_brokers gauge\n\
             borges_alive_brokers {alive_brokers}"
        );
        out
    }
}

/// Serves minimal HTTP/1.1 `/metrics`, `/healthz`, and `/readyz` endpoints.
pub async fn serve_metrics_http(
    listener: TcpListener,
    metrics: Arc<BrokerMetrics>,
    cluster: Option<Arc<dyn ClusterMeta>>,
) -> Result<()> {
    serve_metrics_http_with_storage(listener, metrics, cluster, None).await
}

/// Serves HTTP/1.1 `/metrics`, `/healthz`, and `/readyz` with live storage backpressure gauges.
pub async fn serve_metrics_http_with_storage(
    listener: TcpListener,
    metrics: Arc<BrokerMetrics>,
    cluster: Option<Arc<dyn ClusterMeta>>,
    storage: Option<StorageManager>,
) -> Result<()> {
    info!(addr = %listener.local_addr()?, "Borges metrics & health HTTP endpoint listening");
    loop {
        let (mut stream, peer) = listener.accept().await?;
        let metrics = Arc::clone(&metrics);
        let cluster = cluster.clone();
        let storage = storage.clone();
        tokio::spawn(async move {
            let mut buf = [0u8; 2048];
            let n = match tokio::time::timeout(
                std::time::Duration::from_secs(5),
                stream.read(&mut buf),
            )
            .await
            {
                Ok(Ok(n)) if n > 0 => n,
                _ => return,
            };
            let req_line = std::str::from_utf8(&buf[..n])
                .unwrap_or("")
                .lines()
                .next()
                .unwrap_or("");
            let path = req_line.split_whitespace().nth(1).unwrap_or("/");
            let (status, content_type, body) = match path {
                "/healthz" => ("200 OK", "text/plain; charset=utf-8", "ok\n".to_string()),
                "/readyz" => {
                    if metrics.is_draining() {
                        (
                            "503 Service Unavailable",
                            "text/plain; charset=utf-8",
                            "not ready: broker draining\n".to_string(),
                        )
                    } else if cluster.as_deref().is_none_or(|c| c.is_local_lease_valid()) {
                        ("200 OK", "text/plain; charset=utf-8", "ready\n".to_string())
                    } else {
                        (
                            "503 Service Unavailable",
                            "text/plain; charset=utf-8",
                            "not ready: controller lease expired\n".to_string(),
                        )
                    }
                }
                "/metrics" => (
                    "200 OK",
                    "text/plain; version=0.0.4; charset=utf-8",
                    metrics.render_prometheus_with_storage(cluster.as_deref(), storage.as_ref()),
                ),
                _ => (
                    "404 Not Found",
                    "text/plain; charset=utf-8",
                    "not found\n".to_string(),
                ),
            };
            let resp = format!(
                "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            if let Err(e) = stream.write_all(resp.as_bytes()).await {
                debug!(%peer, error = %e, "metrics HTTP write error");
            }
        });
    }
}
