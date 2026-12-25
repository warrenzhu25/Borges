//! Zero-dependency HTTP observability server exposing Prometheus `/metrics`
//! and Kubernetes `/healthz` & `/readyz` probes.

use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};

use anyhow::Result;
use borges_storage::ClusterMeta;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tracing::{debug, info};

/// Lock-free broker counters updated on the Kafka TCP hot path with `Ordering::Relaxed`.
#[derive(Default)]
pub struct BrokerMetrics {
    pub active_connections: AtomicI64,
    pub produce_requests_total: AtomicU64,
    pub produce_errors_total: AtomicU64,
    pub produce_bytes_total: AtomicU64,
    pub fetch_requests_total: AtomicU64,
    pub fetch_errors_total: AtomicU64,
    pub fetch_bytes_total: AtomicU64,
}

impl BrokerMetrics {
    pub fn render_prometheus(&self, cluster: Option<&dyn ClusterMeta>) -> String {
        let mut out = String::with_capacity(1024);
        let _ = writeln!(
            out,
            "# HELP borges_active_connections Current open Kafka TCP client connections.\n\
             # TYPE borges_active_connections gauge\n\
             borges_active_connections {}",
            self.active_connections.load(Ordering::Relaxed)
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
    info!(addr = %listener.local_addr()?, "Borges metrics & health HTTP endpoint listening");
    loop {
        let (mut stream, peer) = listener.accept().await?;
        let metrics = Arc::clone(&metrics);
        let cluster = cluster.clone();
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
                    let ready = cluster.as_deref().is_none_or(|c| c.is_local_lease_valid());
                    if ready {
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
                    metrics.render_prometheus(cluster.as_deref()),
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
