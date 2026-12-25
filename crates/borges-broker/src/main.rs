use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use borges_broker::{BorgesBroker, BrokerConfig};
use borges_lakehouse::LakehouseCompactor;
use borges_proto::build_single_record_batch;
use borges_storage::{
    ClusterMeta, FileMetaStore, HeartbeatTracker, MetaStore, NetworkRaftMetaStore, NodeId,
    RedbMetaStore, RedbRaftLogStore, RedbRaftStateMachine, StatelessClusterMetaStore,
    StorageManager, StreamsetConfig, TcpRaftNetworkFactory,
};
use borges_wal::{SyncPolicy, WalBackend, WalMode};
use bytes::{BufMut, Bytes, BytesMut};
use clap::{Args, Parser, Subcommand, ValueEnum};
use kafka_protocol::messages::{
    ApiKey, CreateTopicsRequest, CreateTopicsResponse, FetchRequest, FetchResponse,
    ListOffsetsRequest, ListOffsetsResponse, MetadataRequest, MetadataResponse, ProduceRequest,
    ProduceResponse, RequestHeader, ResponseHeader, TopicName,
    create_topics_request::CreatableTopic,
    fetch_request::{FetchPartition, FetchTopic},
    list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic},
    metadata_request::MetadataRequestTopic,
    produce_request::{PartitionProduceData, TopicProduceData},
};
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, StrBytes};
use object_store::aws::AmazonS3Builder;
use object_store::local::LocalFileSystem;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[derive(Parser)]
#[command(
    name = "borges",
    about = "Borges: Cloud-native Kafka-compatible broker in Rust"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Command,
}

#[derive(Clone, Copy, ValueEnum)]
enum CliWalMode {
    Auto,
    IoUring,
    Pwritev,
    Null,
}

impl From<CliWalMode> for WalMode {
    fn from(m: CliWalMode) -> Self {
        match m {
            CliWalMode::Auto => WalMode::Auto,
            CliWalMode::IoUring => WalMode::IoUring,
            CliWalMode::Pwritev => WalMode::Pwritev,
            CliWalMode::Null => WalMode::Null,
        }
    }
}

#[derive(Clone, Copy, ValueEnum)]
enum CliSyncPolicy {
    EveryBatch,
    DirectSync,
    OsBuffered,
}

impl From<CliSyncPolicy> for SyncPolicy {
    fn from(p: CliSyncPolicy) -> Self {
        match p {
            CliSyncPolicy::EveryBatch => SyncPolicy::EveryBatch,
            CliSyncPolicy::DirectSync => SyncPolicy::DirectSync,
            CliSyncPolicy::OsBuffered => SyncPolicy::OsBuffered,
        }
    }
}

#[derive(Clone, Copy, ValueEnum)]
enum BenchKafkaMode {
    Produce,
    Fetch,
}

/// Shared mutual-TLS (`mTLS`) flags for all internal Raft & controller RPC commands.
#[derive(Args, Debug, Clone)]
struct RaftTlsArgs {
    /// Optional PEM certificate path to enable mandatory mutual TLS (mTLS) on internal Raft/Controller RPCs.
    #[arg(long)]
    raft_tls_cert: Option<PathBuf>,
    /// Optional PEM private key path for internal Raft/Controller mTLS.
    #[arg(long)]
    raft_tls_key: Option<PathBuf>,
    /// Optional PEM CA certificate path for internal Raft/Controller mTLS peer verification.
    #[arg(long)]
    raft_tls_ca: Option<PathBuf>,
    /// Expected TLS server name (SAN) for internal Raft/Controller mTLS (default `localhost`).
    #[arg(long, default_value = "localhost")]
    raft_tls_server_name: String,
}

impl RaftTlsArgs {
    fn build(&self) -> Result<Option<borges_storage::RaftMtlsConfig>> {
        match (
            self.raft_tls_cert.as_ref(),
            self.raft_tls_key.as_ref(),
            self.raft_tls_ca.as_ref(),
        ) {
            (Some(c), Some(k), Some(ca)) => Ok(Some(borges_storage::load_raft_mtls(
                c,
                k,
                ca,
                self.raft_tls_server_name.clone(),
            )?)),
            (None, None, None) => Ok(None),
            _ => anyhow::bail!(
                "--raft-tls-cert, --raft-tls-key, and --raft-tls-ca must all be specified together"
            ),
        }
    }
}

#[derive(Subcommand)]
#[allow(clippy::large_enum_variant)]
enum Command {
    /// Start the Kafka-compatible Borges broker.
    Serve {
        #[arg(long, default_value = "127.0.0.1:9092")]
        listen: SocketAddr,
        #[arg(long)]
        advertised_host: Option<String>,
        #[arg(long)]
        advertised_port: Option<i32>,
        #[arg(long, default_value = "/tmp/borges/broker.wal")]
        wal_path: PathBuf,
        #[arg(long, value_enum, default_value = "auto")]
        wal_mode: CliWalMode,
        #[arg(long, value_enum, default_value = "every-batch")]
        sync_policy: CliSyncPolicy,
        #[arg(long, default_value_t = 4)]
        wal_shards: usize,
        /// Optional shared object-store directory for multi-partition Streamset tiering.
        #[arg(long)]
        object_store_dir: Option<PathBuf>,
        /// Optional S3-compatible endpoint URL (e.g. `http://127.0.0.1:8333` for SeaweedFS/MinIO/AWS).
        #[arg(long)]
        s3_endpoint: Option<String>,
        /// S3 bucket name (used with `--s3-endpoint`).
        #[arg(long, default_value = "borges")]
        s3_bucket: String,
        /// S3 region (used with `--s3-endpoint`).
        #[arg(long, default_value = "us-east-1")]
        s3_region: String,
        /// S3 access key ID (prefer `AWS_ACCESS_KEY_ID` env / IAM role in production).
        #[arg(long)]
        s3_access_key: Option<String>,
        /// S3 secret access key (prefer `AWS_SECRET_ACCESS_KEY` env / IAM role in production).
        #[arg(long)]
        s3_secret_key: Option<String>,
        /// Optional shared metadata JSON or `.redb` path (used together with `--object-store-dir` or `--s3-endpoint`).
        #[arg(long)]
        meta_path: Option<PathBuf>,
        /// Broker ID in a multi-broker cluster (must be unique per broker; >= 1 for Raft nodes).
        #[arg(long, default_value_t = 0)]
        broker_id: i32,
        /// Optional StatefulSet ordinal offset (for Distroless K8s pods without `/bin/sh`):
        /// parses the trailing `-<ordinal>` from `$HOSTNAME` and sets `broker_id = offset + ordinal`.
        /// When `--raft-listen` is also set and ordinal == 0, enables idempotent cluster bootstrap.
        #[arg(long)]
        broker_id_from_hostname_offset: Option<i32>,
        /// Optional internal Raft RPC listen address (enables persistent 3-node openraft cluster mode).
        #[arg(long)]
        raft_listen: Option<SocketAddr>,
        /// Comma-separated Raft peers as `id=host:port` (e.g. `1=127.0.0.1:19101,2=127.0.0.1:19102,3=127.0.0.1:19103`).
        #[arg(long)]
        raft_peers: Option<String>,
        /// Directory for persistent `raft-log.redb` and `raft-sm.redb`.
        #[arg(long)]
        raft_dir: Option<PathBuf>,
        /// One-time cluster bootstrap flag (only initializes when Raft log is fresh).
        #[arg(long, default_value_t = false)]
        raft_bootstrap: bool,
        /// Shared-secret token authenticating internal Raft RPC traffic
        /// (prefer `BORGES_RAFT_TOKEN` env var in production to avoid CLI argv exposure).
        #[arg(long)]
        raft_token: Option<String>,
        #[command(flatten)]
        raft_tls: RaftTlsArgs,
        /// Comma-separated Raft Metadata Controller addresses (`host1:port1,host2:port2,...`)
        /// to join as a 100% stateless Data Broker (zero local Raft/redb state).
        #[arg(long)]
        controller_addrs: Option<String>,
        /// Enable Mode A (Shared-S3 Sync Group-Commit, RPO=0): wait for S3 PUT + MetaStore commit before ACKing Produce.
        #[arg(long, default_value_t = false)]
        sync_s3_acks: bool,
        /// Mode A Streamset coalescing window in milliseconds (trades a few ms for much lower S3 PUT API costs).
        #[arg(long, default_value_t = 15)]
        s3_sync_coalesce_ms: u64,
        /// Mode A target Streamset object size in bytes before immediate S3 PUT (default 4 MiB).
        #[arg(long, default_value_t = 4 * 1024 * 1024)]
        s3_sync_flush_bytes: usize,
        /// Maximum concurrent in-flight S3 Streamset PUT uploads per broker.
        #[arg(long, default_value_t = 16)]
        s3_max_in_flight: usize,
        /// Hard broker-wide byte budget across queued, pending, and in-flight S3 PUT payloads
        /// (default 128 MiB). Prevents OOM during prolonged S3 outages or `503 SlowDown` brownouts.
        #[arg(long, default_value_t = 128 * 1024 * 1024)]
        s3_max_buffered_bytes: usize,
        /// Hard graceful shutdown deadline in seconds on SIGTERM/SIGINT (keep below K8s terminationGracePeriodSeconds).
        #[arg(long, default_value_t = 25)]
        drain_timeout_secs: u64,
        /// Optional background Lakehouse compaction + two-phase S3 Streamset GC interval in seconds (0 = disabled).
        #[arg(long, default_value_t = 0)]
        gc_interval_secs: u64,
        /// Grace window in seconds after Raft segment pruning before physical S3 Streamset deletion.
        #[arg(long, default_value_t = 300)]
        gc_grace_secs: u64,
        /// Dry-run mode for background S3 Streamset GC (reports eligible objects without deleting).
        #[arg(long, default_value_t = false)]
        gc_dry_run: bool,
        /// Optional HTTP listen address for Prometheus `/metrics`, `/healthz`, and `/readyz` probes.
        #[arg(long)]
        metrics_listen: Option<SocketAddr>,
        /// Optional PEM certificate chain path to enable TLS on the Kafka TCP listener.
        #[arg(long)]
        tls_cert: Option<PathBuf>,
        /// Optional PEM private key path (required together with `--tls-cert`).
        #[arg(long)]
        tls_key: Option<PathBuf>,
        /// Optional comma-separated `user:password` list to enforce SASL/PLAIN authentication.
        #[arg(long)]
        sasl_users: Option<String>,
        /// Optional path to a mounted secret file containing `user:password` lines (preferred over `--sasl-users` in production).
        #[arg(long)]
        sasl_users_file: Option<PathBuf>,
        /// Optional comma-separated allowlist of SASL usernames permitted to execute Admin APIs
        /// (`CreateTopics`, `DeleteTopics`, `CreatePartitions`, `IncrementalAlterConfigs`, `DeleteGroups`).
        #[arg(long)]
        sasl_admins: Option<String>,
        /// Maximum concurrent Kafka client TCP connections per broker (default 4096).
        #[arg(long, default_value_t = borges_broker::DEFAULT_MAX_CONNECTIONS)]
        max_connections: usize,
        /// Maximum Kafka request frame size in bytes (default 64 MiB).
        #[arg(long, default_value_t = borges_broker::DEFAULT_MAX_REQUEST_BYTES)]
        max_request_bytes: usize,
    },
    /// Run built-in Option A WAL + PartitionActor benchmark (measuring Tokio->WAL handoff vs disk I/O).
    BenchWal {
        #[arg(long, value_enum, default_value = "auto")]
        wal_mode: CliWalMode,
        #[arg(long, default_value_t = 16)]
        concurrency: usize,
        #[arg(long, default_value_t = 2000)]
        batches_per_worker: usize,
        #[arg(long, default_value_t = 4096)]
        payload_bytes: usize,
    },
    /// Run real end-to-end Kafka TCP Produce benchmark (optionally with concurrent rayon Parquet compaction).
    BenchTcp {
        #[arg(long, value_enum, default_value = "auto")]
        wal_mode: CliWalMode,
        #[arg(long, default_value_t = 16)]
        clients: usize,
        #[arg(long, default_value_t = 500)]
        batches_per_client: usize,
        #[arg(long, default_value_t = 4096)]
        payload_bytes: usize,
        /// Run continuous Lakehouse Parquet compaction on the rayon pool during TCP Produce.
        #[arg(long, default_value_t = false)]
        concurrent_compaction: bool,
    },
    /// Run adversarial breaking-point benchmarks (partition fan-out, mixed-size HOL, S3 RTT brownout, metadata O(N) storm).
    BenchAdversarial,
    /// Benchmark Mode A (`RPO=0` sync S3) under realistic cloud S3 RTT (30-80ms) and measure S3 PUT cost.
    BenchS3Rtt {
        #[arg(long, default_value_t = 50)]
        s3_rtt_ms: u64,
        #[arg(long, default_value_t = 10)]
        jitter_ms: u64,
        #[arg(long, default_value_t = 16)]
        partitions: i32,
        #[arg(long, default_value_t = 32)]
        clients: usize,
        #[arg(long, default_value_t = 100)]
        batches_per_client: usize,
        #[arg(long, default_value_t = 16384)]
        payload_bytes: usize,
        /// Target Streamset max bytes (default 4 MiB).
        #[arg(long, default_value_t = 4 * 1024 * 1024)]
        max_streamset_bytes: usize,
        /// Streamset flush interval in ms (default 250ms).
        #[arg(long, default_value_t = 250)]
        flush_interval_ms: u64,
        /// Mode A coalescing window in ms (default 15ms).
        #[arg(long, default_value_t = 15)]
        sync_coalesce_ms: u64,
        /// Mode A target flush bytes (default 4 MiB).
        #[arg(long, default_value_t = 4 * 1024 * 1024)]
        sync_flush_bytes: usize,
        /// Max concurrent in-flight S3 PUTs (default 16).
        #[arg(long, default_value_t = 16)]
        max_in_flight: usize,
    },
    /// Benchmark live Produce + concurrent Cold-Takeover Fetch during stateless autoscaling
    /// under realistic cloud S3 RTT (measures Produce HOL blocking & S3 GET amplification).
    BenchAutoscaleHandover {
        #[arg(long, default_value_t = 50)]
        s3_rtt_ms: u64,
        #[arg(long, default_value_t = 10)]
        jitter_ms: u64,
        #[arg(long, default_value_t = 4)]
        partitions: i32,
        #[arg(long, default_value_t = 3)]
        consumer_groups: usize,
        #[arg(long, default_value_t = 8)]
        pre_segments_per_part: usize,
        #[arg(long, default_value_t = 200)]
        produce_ops_per_part: usize,
    },
    /// Universal pipelined Kafka TCP Produce/Fetch benchmark against ANY Kafka-compatible broker (Borges, Redpanda, Kafka KRaft, Tansu).
    BenchKafka {
        #[arg(long, default_value = "127.0.0.1:9092")]
        addr: String,
        #[arg(long, value_enum, default_value = "produce")]
        mode: BenchKafkaMode,
        #[arg(long, default_value = "bench-topic")]
        topic: String,
        #[arg(long, default_value_t = 16)]
        partitions: i32,
        #[arg(long, default_value_t = 16)]
        clients: usize,
        #[arg(long, default_value_t = 5)]
        in_flight: usize,
        #[arg(long, default_value_t = 1000)]
        batches_per_client: usize,
        #[arg(long, default_value_t = 4096)]
        payload_bytes: usize,
        /// Spread each client's produce batches round-robin across all partitions (for 1,000-partition fan-out tests).
        #[arg(long, default_value_t = false)]
        round_robin_partitions: bool,
        /// Optional sleep (ms) after CreateTopics for leader election (deprecated: Metadata polling is now automatic).
        #[arg(long, default_value_t = 0)]
        create_wait_ms: u64,
        /// Fixed wall-clock duration in seconds (overrides `--batches-per-client` when > 0).
        #[arg(long, default_value_t = 0)]
        duration_secs: u64,
        /// Open-loop target total arrival rate in batches/sec (0 = closed-loop saturation).
        /// Latency is measured from scheduled send time to ACK, eliminating coordinated omission.
        #[arg(long, default_value_t = 0)]
        rate_per_sec: u64,
        /// Max bytes per Fetch partition request.
        #[arg(long, default_value_t = 1_048_576)]
        fetch_max_bytes: i32,
    },
    /// Online Raft controller replacement: adds a fresh node as learner (waiting for log/snapshot
    /// catch-up) and atomically updates Raft voting membership via `change_membership`.
    RaftReplace {
        /// Comma-separated healthy Raft controller RPC addresses (e.g. `127.0.0.1:19701,127.0.0.1:19702`).
        #[arg(long)]
        controllers: String,
        /// New controller Raft node ID to add as a voting member.
        #[arg(long)]
        add_id: u64,
        /// New controller Raft RPC address (`host:port`).
        #[arg(long)]
        add_addr: String,
        /// Optional failed controller Raft node ID to remove from voting membership.
        #[arg(long)]
        remove_id: Option<u64>,
        /// Shared-secret token authenticating internal Raft RPC traffic
        /// (prefer `BORGES_RAFT_TOKEN` env var in production to avoid CLI argv exposure).
        #[arg(long)]
        raft_token: Option<String>,
        #[command(flatten)]
        raft_tls: RaftTlsArgs,
    },
    /// Dedicated stateless Lakehouse Parquet Compactor & Two-Phase S3 GC worker
    /// (decouples heavy CPU/I/O Parquet encoding completely off Raft Controller Leaders).
    Compactor {
        #[command(flatten)]
        raft_tls: RaftTlsArgs,
        /// Comma-separated Raft Metadata Controller addresses (`host1:port1,host2:port2,...`).
        #[arg(long)]
        controller_addrs: String,
        /// Optional S3-compatible endpoint URL (e.g. `http://127.0.0.1:8333`).
        #[arg(long)]
        s3_endpoint: Option<String>,
        /// Optional local object-store directory (alternative to `--s3-endpoint`).
        #[arg(long)]
        object_store_dir: Option<PathBuf>,
        #[arg(long, default_value = "borges")]
        s3_bucket: String,
        #[arg(long, default_value = "us-east-1")]
        s3_region: String,
        #[arg(long, default_value = "borges")]
        s3_access_key: String,
        #[arg(long, default_value = "borges123")]
        s3_secret_key: String,
        #[arg(long, default_value = "borges-raft-dev-token")]
        raft_token: String,
        /// Compaction & GC sweep interval in seconds (default 30s).
        #[arg(long, default_value_t = 30)]
        gc_interval_secs: u64,
        /// Grace window in seconds after Raft segment pruning before physical S3 deletion.
        #[arg(long, default_value_t = 300)]
        gc_grace_secs: u64,
        /// Dry-run mode for S3 Streamset GC (reports eligible objects without deleting).
        #[arg(long, default_value_t = false)]
        gc_dry_run: bool,
        /// Dedicated rayon CPU thread pool size for Parquet compression (default 2).
        #[arg(long, default_value_t = 2)]
        compactor_threads: usize,
        /// Minimum age in seconds before an unreferenced `streamsets/` object is eligible for
        /// orphan sweeping (default 3600s = 1h; strictly above any in-flight flush deadline).
        #[arg(long, default_value_t = 3600)]
        orphan_min_age_secs: u64,
        /// Dry-run mode for orphan S3 sweeping (default true for safety; pass `--orphan-dry-run=false` to delete).
        #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
        orphan_dry_run: bool,
    },
    /// Exports a consistent Raft controller `MetaStateData` snapshot from local `redb` to S3/object storage.
    MetaBackup {
        /// Local Raft controller `--raft-dir` containing `raft-sm.redb`.
        #[arg(long)]
        raft_dir: PathBuf,
        /// Optional S3-compatible endpoint URL (uses AWS env/IMDS/IRSA credential chain).
        #[arg(long)]
        s3_endpoint: Option<String>,
        /// Optional local object-store directory (alternative to `--s3-endpoint`).
        #[arg(long)]
        object_store_dir: Option<PathBuf>,
        #[arg(long, default_value = "borges")]
        s3_bucket: String,
        #[arg(long, default_value = "us-east-1")]
        s3_region: String,
        /// Object key under which to store the backup snapshot (e.g. `backups/meta-snap.json`).
        #[arg(long, default_value = "backups/meta-latest.json")]
        backup_key: String,
    },
    /// Restores a Raft controller `MetaStateData` snapshot from S3/object storage into a fresh `--raft-dir`.
    MetaRestore {
        /// Target local `--raft-dir` to initialize with the restored `raft-sm.redb`.
        #[arg(long)]
        raft_dir: PathBuf,
        /// Optional S3-compatible endpoint URL (uses AWS env/IMDS/IRSA credential chain).
        #[arg(long)]
        s3_endpoint: Option<String>,
        /// Optional local object-store directory (alternative to `--s3-endpoint`).
        #[arg(long)]
        object_store_dir: Option<PathBuf>,
        #[arg(long, default_value = "borges")]
        s3_bucket: String,
        #[arg(long, default_value = "us-east-1")]
        s3_region: String,
        /// Object key of the backup snapshot to restore.
        #[arg(long, default_value = "backups/meta-latest.json")]
        backup_key: String,
        /// Allow overwriting an existing non-empty `--raft-dir` (default false for safety).
        #[arg(long, default_value_t = false)]
        force: bool,
    },
}

fn detect_worker_threads() -> usize {
    if let Ok(val) = std::env::var("TOKIO_WORKER_THREADS")
        && let Ok(n) = val.parse::<usize>()
        && n > 0
    {
        return n;
    }
    let host_cpus = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4);
    if let Ok(content) = std::fs::read_to_string("/sys/fs/cgroup/cpu.max") {
        let mut parts = content.split_whitespace();
        if let (Some(quota_s), Some(period_s)) = (parts.next(), parts.next())
            && let (Ok(quota), Ok(period)) = (quota_s.parse::<u64>(), period_s.parse::<u64>())
            && period > 0
        {
            let cgroup_cpus = (quota.div_ceil(period) as usize).max(1);
            return cgroup_cpus.min(host_cpus);
        }
    }
    host_cpus
}

fn main() -> Result<()> {
    let workers = detect_worker_threads();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_all()
        .build()?;
    rt.block_on(async_main())
}

async fn async_main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();
    match cli.cmd {
        Command::Serve {
            listen,
            advertised_host,
            advertised_port,
            wal_path,
            wal_mode,
            sync_policy,
            wal_shards,
            object_store_dir,
            s3_endpoint,
            s3_bucket,
            s3_region,
            s3_access_key,
            s3_secret_key,
            meta_path,
            broker_id,
            broker_id_from_hostname_offset,
            raft_listen,
            raft_peers,
            raft_dir,
            raft_bootstrap,
            raft_token,
            raft_tls,
            controller_addrs,
            sync_s3_acks,
            s3_sync_coalesce_ms,
            s3_sync_flush_bytes,
            s3_max_in_flight,
            s3_max_buffered_bytes,
            drain_timeout_secs,
            gc_interval_secs,
            gc_grace_secs,
            gc_dry_run,
            metrics_listen,
            tls_cert,
            tls_key,
            sasl_users,
            sasl_users_file,
            sasl_admins,
            max_connections,
            max_request_bytes,
        } => {
            let (broker_id, raft_bootstrap) = if let Some(offset) = broker_id_from_hostname_offset {
                let host = std::env::var("HOSTNAME").unwrap_or_default();
                let ord: i32 = host
                    .rsplit_once('-')
                    .and_then(|(_, s)| s.parse::<i32>().ok())
                    .ok_or_else(|| {
                        anyhow::anyhow!(
                            "failed to parse StatefulSet ordinal from HOSTNAME='{host}'"
                        )
                    })?;
                let derived_id = offset + ord;
                let auto_boot = raft_bootstrap || (raft_listen.is_some() && ord == 0);
                (derived_id, auto_boot)
            } else {
                (broker_id, raft_bootstrap)
            };
            let raft_token = raft_token
                .or_else(|| std::env::var("BORGES_RAFT_TOKEN").ok())
                .unwrap_or_else(|| "borges-raft-dev-token".to_string());
            let raft_mtls = raft_tls.build()?;
            // Recover any valid CRC32C-protected WAL frames from disk BEFORE opening
            // the fresh WAL generation so unflushed acknowledged writes are never lost.
            let recovered_frames = borges_wal::recover_all_shard_frames(&wal_path, wal_shards)?;
            let wal = WalBackend::open_with_options(
                &wal_path,
                wal_mode.into(),
                sync_policy.into(),
                wal_shards,
            )?;
            let adv_host = advertised_host.unwrap_or_else(|| listen.ip().to_string());
            let adv_port = advertised_port.unwrap_or(listen.port() as i32);

            let shared_store: Option<(Arc<dyn object_store::ObjectStore>, PathBuf)> =
                if let Some(endpoint) = s3_endpoint {
                    // Start from standard AWS env/IMDS/IRSA credential chain; only apply explicit
                    // CLI keys when provided (keeping dev defaults only if no env creds exist).
                    let mut builder = AmazonS3Builder::from_env()
                        .with_endpoint(&endpoint)
                        .with_bucket_name(&s3_bucket)
                        .with_region(&s3_region)
                        .with_allow_http(endpoint.starts_with("http://"))
                        .with_virtual_hosted_style_request(false);
                    if let Some(ak) = s3_access_key.as_deref() {
                        builder = builder.with_access_key_id(ak);
                    } else if std::env::var("AWS_ACCESS_KEY_ID").is_err()
                        && endpoint.starts_with("http://127.0.0.1")
                    {
                        builder = builder.with_access_key_id("borges");
                    }
                    if let Some(sk) = s3_secret_key.as_deref() {
                        builder = builder.with_secret_access_key(sk);
                    } else if std::env::var("AWS_SECRET_ACCESS_KEY").is_err()
                        && endpoint.starts_with("http://127.0.0.1")
                    {
                        builder = builder.with_secret_access_key("borges123");
                    }
                    let s3 = builder.build()?;
                    let default_meta = wal_path
                        .parent()
                        .unwrap_or_else(|| std::path::Path::new("/tmp"))
                        .join("meta.redb");
                    Some((Arc::new(s3), meta_path.unwrap_or(default_meta)))
                } else if let Some(dir) = object_store_dir {
                    std::fs::create_dir_all(&dir)?;
                    let store = Arc::new(LocalFileSystem::new_with_prefix(&dir)?);
                    let meta_file = meta_path.unwrap_or_else(|| dir.join("meta.redb"));
                    Some((store, meta_file))
                } else {
                    None
                };

            // Optional multi-broker cluster mode:
            //   1. `--raft-listen`: persistent 3-node openraft Metadata Controller (+ Data Broker).
            //   2. `--controller-addrs`: 100% stateless Data Broker (zero Raft/redb state;
            //      auto-rebalances on join and gracefully drains on SIGTERM/Ctrl-C).
            let mut stateless_handle: Option<Arc<StatelessClusterMetaStore>> = None;
            let cluster_store: Option<Arc<dyn ClusterMeta>> = if let Some(rlisten) = raft_listen {
                let mut peers_map = std::collections::BTreeMap::<NodeId, String>::new();
                let mut openraft_nodes =
                    std::collections::BTreeMap::<NodeId, openraft::BasicNode>::new();
                if let Some(peers_str) = raft_peers {
                    for entry in peers_str.split(',').filter(|s| !s.trim().is_empty()) {
                        let (id_s, addr_s) = entry.split_once('=').ok_or_else(|| {
                            anyhow::anyhow!(
                                "invalid --raft-peers entry '{entry}', expected id=host:port"
                            )
                        })?;
                        let nid: NodeId = id_s.trim().parse()?;
                        let addr = addr_s.trim().to_string();
                        peers_map.insert(nid, addr.clone());
                        openraft_nodes.insert(nid, openraft::BasicNode { addr });
                    }
                }
                let node_id = broker_id.max(1) as NodeId;
                peers_map
                    .entry(node_id)
                    .or_insert_with(|| rlisten.to_string());
                openraft_nodes
                    .entry(node_id)
                    .or_insert_with(|| openraft::BasicNode {
                        addr: rlisten.to_string(),
                    });

                let rdir = raft_dir.unwrap_or_else(|| {
                    wal_path
                        .parent()
                        .unwrap_or_else(|| std::path::Path::new("/tmp"))
                        .join(format!("raft-node-{node_id}"))
                });
                let log_store = RedbRaftLogStore::open(rdir.join("raft-log.redb"))?;
                let is_fresh = log_store.is_fresh()?;
                let sm = RedbRaftStateMachine::open(&rdir)?;
                let cfg = Arc::new(
                    openraft::Config {
                        heartbeat_interval: 150,
                        election_timeout_min: 450,
                        election_timeout_max: 900,
                        ..Default::default()
                    }
                    .validate()?,
                );
                let net = TcpRaftNetworkFactory::with_mtls(raft_token.clone(), raft_mtls.clone());
                let raft = openraft::Raft::new(node_id, cfg, net, log_store, sm.clone()).await?;
                let hb = HeartbeatTracker::default();
                let raft_listener = TcpListener::bind(rlisten).await?;
                tokio::spawn(borges_storage::serve_raft_rpc_full_with_mtls(
                    raft_listener,
                    raft.clone(),
                    sm.clone(),
                    raft_token.clone(),
                    hb.clone(),
                    raft_mtls.clone(),
                ));
                if raft_bootstrap && is_fresh {
                    let _ = raft.initialize(openraft_nodes).await;
                }
                let incarnation_id = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(1, |d| d.as_nanos() as u64);
                let net_meta = Arc::new(
                    NetworkRaftMetaStore::new(
                        node_id as i32,
                        incarnation_id,
                        raft,
                        sm,
                        peers_map,
                        raft_token,
                        hb,
                        Duration::from_secs(3),
                        Duration::from_secs(5),
                    )
                    .with_mtls(raft_mtls.clone()),
                );
                net_meta
                    .register_self(adv_host.clone(), adv_port, rlisten.to_string())
                    .await?;
                net_meta.spawn_background_loops();
                Some(net_meta as Arc<dyn ClusterMeta>)
            } else if let Some(addrs_str) = controller_addrs {
                if broker_id <= 0 {
                    anyhow::bail!(
                        "--broker-id must be >= 1 when joining as a stateless Data Broker via --controller-addrs"
                    );
                }
                let controllers: Vec<String> = addrs_str
                    .split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToString::to_string)
                    .collect();
                let incarnation_id = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(1, |d| d.as_nanos() as u64);
                let stateless = Arc::new(
                    StatelessClusterMetaStore::new(
                        broker_id,
                        incarnation_id,
                        controllers,
                        raft_token,
                        Duration::from_secs(3),
                    )?
                    .with_mtls(raft_mtls.clone()),
                );
                stateless
                    .register_self(adv_host.clone(), adv_port, true)
                    .await?;
                stateless.spawn_background_loops();
                tracing::info!(
                    broker_id,
                    "joined cluster as 100% stateless Data Broker (auto-rebalanced)"
                );
                stateless_handle = Some(Arc::clone(&stateless));
                Some(stateless as Arc<dyn ClusterMeta>)
            } else {
                None
            };

            let storage = match shared_store {
                Some((store, meta_file)) => {
                    let meta: Arc<dyn MetaStore> = if let Some(ref cluster) = cluster_store {
                        Arc::clone(cluster) as Arc<dyn MetaStore>
                    } else {
                        let use_redb =
                            meta_file
                                .extension()
                                .and_then(|e| e.to_str())
                                .is_some_and(|ext| {
                                    ext.eq_ignore_ascii_case("redb")
                                        || ext.eq_ignore_ascii_case("db")
                                });
                        if use_redb {
                            Arc::new(RedbMetaStore::open(meta_file)?)
                        } else {
                            Arc::new(FileMetaStore::open(meta_file)?)
                        }
                    };
                    let compactor = Arc::new(LakehouseCompactor::new(
                        Arc::clone(&store),
                        Arc::clone(&meta),
                        2,
                    )?);
                    if gc_interval_secs > 0 {
                        let cluster_for_gc = cluster_store.clone();
                        let should_run: Arc<dyn Fn() -> bool + Send + Sync> = Arc::new(move || {
                            cluster_for_gc.as_ref().is_none_or(|c| c.is_raft_leader())
                        });
                        Arc::clone(&compactor).spawn_background_gc_loop(
                            Duration::from_secs(gc_interval_secs),
                            Duration::from_secs(gc_grace_secs),
                            gc_dry_run,
                            should_run,
                        );
                        tracing::info!(
                            gc_interval_secs,
                            gc_grace_secs,
                            gc_dry_run,
                            "background Lakehouse compaction + two-phase Streamset GC enabled"
                        );
                    }
                    let flush_interval = if sync_s3_acks {
                        Duration::from_millis(s3_sync_coalesce_ms.max(25))
                    } else {
                        Duration::from_millis(250)
                    };
                    let mut streamset_cfg = StreamsetConfig::new(8 * 1024 * 1024, flush_interval);
                    streamset_cfg.sync_coalesce_window = Duration::from_millis(s3_sync_coalesce_ms);
                    streamset_cfg.sync_flush_bytes = s3_sync_flush_bytes;
                    streamset_cfg.max_in_flight = s3_max_in_flight;
                    streamset_cfg.max_buffered_bytes = s3_max_buffered_bytes;
                    StorageManager::with_shared_storage_config(wal, store, meta, streamset_cfg)
                        .with_sync_s3_durability(sync_s3_acks)
                        .with_cold_reader(compactor)
                }
                None => StorageManager::new(wal),
            };
            if !recovered_frames.is_empty() {
                let count = storage.replay_recovered_frames(recovered_frames).await?;
                if count > 0 {
                    tracing::info!(
                        replayed_batches = count,
                        "replayed unflushed WAL batches on startup"
                    );
                }
            }
            let listener = TcpListener::bind(listen).await?;
            let storage_for_drain = storage.clone();
            let mut broker = BorgesBroker::new(
                BrokerConfig {
                    listen_addr: listen,
                    advertised_host: adv_host,
                    advertised_port: adv_port,
                },
                storage,
            )
            .with_limits(max_connections, max_request_bytes);
            if let (Some(cert), Some(key)) = (tls_cert.as_ref(), tls_key.as_ref()) {
                let acceptor = borges_broker::security::load_tls_acceptor(cert, key)?;
                broker = broker.with_tls(acceptor);
            } else if tls_cert.is_some() || tls_key.is_some() {
                anyhow::bail!("both --tls-cert and --tls-key must be specified together");
            }
            let sasl_auth = if let Some(ref path) = sasl_users_file {
                Some(borges_broker::security::SaslPlainAuth::from_file(path)?)
            } else if let Some(ref spec) = sasl_users {
                Some(borges_broker::security::SaslPlainAuth::parse_users(spec)?)
            } else {
                None
            };
            if let Some(mut auth) = sasl_auth {
                if let Some(ref admins) = sasl_admins {
                    auth = auth.with_admins(admins)?;
                }
                broker = broker.with_sasl_plain(auth);
            }
            let metrics_cluster = cluster_store.clone();
            if let Some(cluster) = cluster_store {
                broker = broker.with_cluster(cluster);
            }
            let metrics_for_drain = broker.metrics();
            if let Some(maddr) = metrics_listen {
                let mlistener = TcpListener::bind(maddr).await?;
                let m = broker.metrics();
                let storage_for_metrics = storage_for_drain.clone();
                tokio::spawn(async move {
                    if let Err(e) = borges_broker::metrics::serve_metrics_http_with_storage(
                        mlistener,
                        m,
                        metrics_cluster,
                        Some(storage_for_metrics),
                    )
                    .await
                    {
                        tracing::error!(error = %e, "metrics HTTP server stopped");
                    }
                });
            }
            let mut sigterm =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
            let drain_deadline = Duration::from_secs(drain_timeout_secs.max(1));
            tokio::select! {
                res = broker.serve(listener) => res?,
                _ = tokio::signal::ctrl_c() => {
                    tracing::info!(broker_id, "SIGINT received; flipping /readyz -> 503 and initiating bounded graceful drain");
                    metrics_for_drain.set_draining(true);
                    if let Some(ref stateless) = stateless_handle {
                        stateless.begin_drain();
                    }
                    let _ = tokio::time::timeout(drain_deadline, async {
                        tokio::time::sleep(Duration::from_millis(25)).await;
                        let _ = storage_for_drain.flush_streamsets().await;
                        if let Some(ref stateless) = stateless_handle {
                            let _ = stateless.drain_self().await;
                        }
                    }).await;
                }
                _ = sigterm.recv() => {
                    tracing::info!(broker_id, "SIGTERM received; flipping /readyz -> 503 and initiating bounded graceful drain");
                    metrics_for_drain.set_draining(true);
                    if let Some(ref stateless) = stateless_handle {
                        stateless.begin_drain();
                    }
                    let _ = tokio::time::timeout(drain_deadline, async {
                        tokio::time::sleep(Duration::from_millis(25)).await;
                        let _ = storage_for_drain.flush_streamsets().await;
                        if let Some(ref stateless) = stateless_handle {
                            let _ = stateless.drain_self().await;
                        }
                    }).await;
                }
            }
        }
        Command::BenchWal {
            wal_mode,
            concurrency,
            batches_per_worker,
            payload_bytes,
        } => {
            run_wal_bench(
                wal_mode.into(),
                concurrency,
                batches_per_worker,
                payload_bytes,
            )
            .await?;
        }
        Command::BenchTcp {
            wal_mode,
            clients,
            batches_per_client,
            payload_bytes,
            concurrent_compaction,
        } => {
            run_tcp_bench(
                wal_mode.into(),
                clients,
                batches_per_client,
                payload_bytes,
                concurrent_compaction,
            )
            .await?;
        }
        Command::BenchAdversarial => {
            run_adversarial_suite().await?;
        }
        Command::RaftReplace {
            controllers,
            add_id,
            add_addr,
            remove_id,
            raft_token,
            raft_tls,
        } => {
            let addrs: Vec<String> = controllers
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
                .collect();
            let raft_token = raft_token
                .or_else(|| std::env::var("BORGES_RAFT_TOKEN").ok())
                .unwrap_or_else(|| "borges-raft-dev-token".to_string());
            let raft_mtls = raft_tls.build()?;
            let voters = borges_storage::raft_replace_controller_rpc_with_mtls(
                &addrs,
                &raft_token,
                add_id,
                add_addr,
                remove_id,
                raft_mtls,
            )
            .await?;
            println!("Raft controller membership updated cleanly: voters={voters:?}");
        }
        Command::Compactor {
            raft_tls,
            controller_addrs,
            s3_endpoint,
            object_store_dir,
            s3_bucket,
            s3_region,
            s3_access_key,
            s3_secret_key,
            raft_token,
            gc_interval_secs,
            gc_grace_secs,
            gc_dry_run,
            compactor_threads,
            orphan_min_age_secs,
            orphan_dry_run,
        } => {
            let compactor_mtls = raft_tls.build()?;
            let store: Arc<dyn object_store::ObjectStore> = if let Some(endpoint) = s3_endpoint {
                let s3 = AmazonS3Builder::from_env()
                    .with_endpoint(&endpoint)
                    .with_bucket_name(&s3_bucket)
                    .with_region(&s3_region)
                    .with_access_key_id(&s3_access_key)
                    .with_secret_access_key(&s3_secret_key)
                    .with_allow_http(endpoint.starts_with("http://"))
                    .with_virtual_hosted_style_request(false)
                    .build()?;
                Arc::new(s3)
            } else if let Some(dir) = object_store_dir {
                std::fs::create_dir_all(&dir)?;
                Arc::new(LocalFileSystem::new_with_prefix(&dir)?)
            } else {
                anyhow::bail!("compactor requires either --s3-endpoint or --object-store-dir");
            };
            let controllers: Vec<String> = controller_addrs
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
                .collect();
            let stateless = StatelessClusterMetaStore::new(
                -1,
                0,
                controllers,
                raft_token,
                Duration::from_secs(10),
            )?
            .with_mtls(compactor_mtls);
            stateless.refresh_state_async().await?;
            let meta: Arc<dyn MetaStore> = Arc::new(stateless.clone());
            let compactor = Arc::new(LakehouseCompactor::new(
                Arc::clone(&store),
                Arc::clone(&meta),
                compactor_threads.max(1),
            )?);
            tracing::info!(
                gc_interval_secs,
                gc_grace_secs,
                gc_dry_run,
                orphan_min_age_secs,
                orphan_dry_run,
                compactor_threads,
                "dedicated stateless Lakehouse Compactor, Retention & Two-Phase S3 GC worker started"
            );
            let mut ticker = tokio::time::interval(Duration::from_secs(gc_interval_secs.max(1)));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = ticker.tick() => {
                        if let Err(e) = stateless.refresh_state_async().await {
                            tracing::warn!(error = %e, "compactor metadata refresh failed");
                            continue;
                        }
                        let now_ms = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map_or(0, |d| d.as_millis() as u64);
                        let delete_after_ms = now_ms.saturating_add(gc_grace_secs.saturating_mul(1000));
                        let meta_ret = Arc::clone(&meta);
                        match tokio::task::spawn_blocking(move || {
                            meta_ret.enforce_retention(now_ms, delete_after_ms)
                        }).await {
                            Ok(Ok(expired)) if expired > 0 => {
                                tracing::info!(expired_segments = expired, "retention expired segments");
                            }
                            Ok(Err(e)) => tracing::warn!(error = %e, "retention enforcement failed"),
                            _ => {}
                        }
                        if let Err(e) = compactor
                            .compact_and_gc_cycle(
                                Duration::from_secs(gc_grace_secs),
                                gc_dry_run,
                            )
                            .await
                        {
                            tracing::warn!(error = %e, "compactor pass failed");
                        }
                        match borges_storage::run_orphan_s3_sweeper_once(
                            &store,
                            &meta,
                            Duration::from_secs(orphan_min_age_secs),
                            now_ms,
                            orphan_dry_run,
                        )
                        .await
                        {
                            Ok(st) if st.orphans_found > 0 => {
                                tracing::info!(
                                    orphans_found = st.orphans_found,
                                    deleted = st.deleted,
                                    deleted_bytes = st.deleted_bytes,
                                    dry_run = st.dry_run,
                                    "orphan S3 sweep pass completed"
                                );
                            }
                            Err(e) => tracing::warn!(error = %e, "orphan S3 sweep failed"),
                            _ => {}
                        }
                    }
                    _ = tokio::signal::ctrl_c() => {
                        tracing::info!("compactor worker shutting down cleanly");
                        break;
                    }
                }
            }
        }
        Command::MetaBackup {
            raft_dir,
            s3_endpoint,
            object_store_dir,
            s3_bucket,
            s3_region,
            backup_key,
        } => {
            let store: Arc<dyn object_store::ObjectStore> = if let Some(endpoint) = s3_endpoint {
                let s3 = AmazonS3Builder::from_env()
                    .with_endpoint(&endpoint)
                    .with_bucket_name(&s3_bucket)
                    .with_region(&s3_region)
                    .with_allow_http(endpoint.starts_with("http://"))
                    .with_virtual_hosted_style_request(false)
                    .build()?;
                Arc::new(s3)
            } else if let Some(dir) = object_store_dir {
                std::fs::create_dir_all(&dir)?;
                Arc::new(LocalFileSystem::new_with_prefix(&dir)?)
            } else {
                anyhow::bail!("meta-backup requires either --s3-endpoint or --object-store-dir");
            };
            let sm = RedbRaftStateMachine::open(&raft_dir)?;
            let bytes = sm.backup_to_object_store(&store, &backup_key).await?;
            println!(
                "Backed up controller metadata snapshot ({bytes} bytes) from {} to {backup_key}",
                raft_dir.display()
            );
        }
        Command::MetaRestore {
            raft_dir,
            s3_endpoint,
            object_store_dir,
            s3_bucket,
            s3_region,
            backup_key,
            force,
        } => {
            if raft_dir.exists() && std::fs::read_dir(&raft_dir)?.next().is_some() && !force {
                anyhow::bail!(
                    "target --raft-dir {} is non-empty; pass --force to overwrite",
                    raft_dir.display()
                );
            }
            std::fs::create_dir_all(&raft_dir)?;
            let store: Arc<dyn object_store::ObjectStore> = if let Some(endpoint) = s3_endpoint {
                let s3 = AmazonS3Builder::from_env()
                    .with_endpoint(&endpoint)
                    .with_bucket_name(&s3_bucket)
                    .with_region(&s3_region)
                    .with_allow_http(endpoint.starts_with("http://"))
                    .with_virtual_hosted_style_request(false)
                    .build()?;
                Arc::new(s3)
            } else if let Some(dir) = object_store_dir {
                Arc::new(LocalFileSystem::new_with_prefix(&dir)?)
            } else {
                anyhow::bail!("meta-restore requires either --s3-endpoint or --object-store-dir");
            };
            let _sm =
                RedbRaftStateMachine::restore_from_object_store(&store, &backup_key, &raft_dir)
                    .await?;
            println!(
                "Restored controller metadata snapshot from {backup_key} into {}",
                raft_dir.display()
            );
        }
        Command::BenchS3Rtt {
            s3_rtt_ms,
            jitter_ms,
            partitions,
            clients,
            batches_per_client,
            payload_bytes,
            max_streamset_bytes,
            flush_interval_ms,
            sync_coalesce_ms,
            sync_flush_bytes,
            max_in_flight,
        } => {
            run_bench_s3_rtt(
                s3_rtt_ms,
                jitter_ms,
                partitions,
                clients,
                batches_per_client,
                payload_bytes,
                max_streamset_bytes,
                flush_interval_ms,
                sync_coalesce_ms,
                sync_flush_bytes,
                max_in_flight,
            )
            .await?;
        }
        Command::BenchAutoscaleHandover {
            s3_rtt_ms,
            jitter_ms,
            partitions,
            consumer_groups,
            pre_segments_per_part,
            produce_ops_per_part,
        } => {
            run_bench_autoscale_handover(
                s3_rtt_ms,
                jitter_ms,
                partitions,
                consumer_groups,
                pre_segments_per_part,
                produce_ops_per_part,
            )
            .await?;
        }
        Command::BenchKafka {
            addr,
            mode,
            topic,
            partitions,
            clients,
            in_flight,
            batches_per_client,
            payload_bytes,
            round_robin_partitions,
            create_wait_ms,
            duration_secs,
            rate_per_sec,
            fetch_max_bytes,
        } => match mode {
            BenchKafkaMode::Produce => {
                run_universal_kafka_bench(
                    &addr,
                    &topic,
                    partitions,
                    clients,
                    in_flight.max(1),
                    batches_per_client,
                    payload_bytes,
                    round_robin_partitions,
                    create_wait_ms,
                    duration_secs,
                    rate_per_sec,
                )
                .await?;
            }
            BenchKafkaMode::Fetch => {
                run_universal_kafka_fetch_bench(
                    &addr,
                    &topic,
                    partitions,
                    clients,
                    fetch_max_bytes,
                )
                .await?;
            }
        },
    }
    Ok(())
}

async fn run_wal_bench(
    mode: WalMode,
    concurrency: usize,
    batches_per_worker: usize,
    payload_bytes: usize,
) -> Result<()> {
    let dir = std::env::temp_dir().join(format!("borges-bench-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let wal = WalBackend::open(dir.join("bench.wal"), mode)?;
    let backend = wal.backend_name();
    let storage = StorageManager::new(wal);
    storage
        .create_topic("bench".into(), concurrency as i32)
        .await;

    let payload = vec![b'x'; payload_bytes];
    let sample_batch = build_single_record_batch(0, b"k", &payload);
    let batch_len = sample_batch.len();

    let start = Instant::now();
    let mut handles = Vec::with_capacity(concurrency);
    for pid in 0..concurrency {
        let part = storage
            .get_or_create_partition("bench", pid as i32)
            .await
            .unwrap();
        let batch = sample_batch.clone();
        handles.push(tokio::spawn(async move {
            let mut total_lat_us = Vec::with_capacity(batches_per_worker);
            let mut handoff_us = Vec::with_capacity(batches_per_worker);
            let mut io_us = Vec::with_capacity(batches_per_worker);
            let mut group_sum = 0usize;
            for _ in 0..batches_per_worker {
                let t0 = Instant::now();
                let res = part.produce(batch.clone()).await.unwrap();
                total_lat_us.push(t0.elapsed().as_micros() as u64);
                handoff_us.push(res.wal.handoff_ns / 1000);
                io_us.push(res.wal.io_ns / 1000);
                group_sum += res.wal.group_batch_size;
            }
            (total_lat_us, handoff_us, io_us, group_sum)
        }));
    }

    let mut all_total = Vec::with_capacity(concurrency * batches_per_worker);
    let mut all_handoff = Vec::with_capacity(concurrency * batches_per_worker);
    let mut all_io = Vec::with_capacity(concurrency * batches_per_worker);
    let mut total_group = 0usize;
    for h in handles {
        let (t, ho, io, gs) = h.await?;
        all_total.extend(t);
        all_handoff.extend(ho);
        all_io.extend(io);
        total_group += gs;
    }
    let elapsed = start.elapsed();
    let total_ops = all_total.len();
    let mb_s = (total_ops * batch_len) as f64 / (1024.0 * 1024.0) / elapsed.as_secs_f64();
    let ops_s = total_ops as f64 / elapsed.as_secs_f64();
    let avg_group = total_group as f64 / total_ops as f64;

    all_total.sort_unstable();
    all_handoff.sort_unstable();
    all_io.sort_unstable();
    let pct = |v: &[u64], p: f64| v[((v.len() - 1) as f64 * p) as usize];

    println!("=== Borges Option A WAL Benchmark (backend={backend}) ===");
    println!(
        "concurrency={concurrency}, ops={total_ops}, batch_bytes={batch_len}, avg_group_commit={avg_group:.1}"
    );
    println!(
        "throughput: {ops_s:.0} batches/s ({mb_s:.1} MiB/s) in {:.2}s",
        elapsed.as_secs_f64()
    );
    println!(
        "end-to-end  us: p50={}  p99={}  p99.9={}",
        pct(&all_total, 0.50),
        pct(&all_total, 0.99),
        pct(&all_total, 0.999)
    );
    println!(
        "handoff     us: p50={}  p99={}  p99.9={}",
        pct(&all_handoff, 0.50),
        pct(&all_handoff, 0.99),
        pct(&all_handoff, 0.999)
    );
    println!(
        "wal disk io us: p50={}  p99={}  p99.9={}",
        pct(&all_io, 0.50),
        pct(&all_io, 0.99),
        pct(&all_io, 0.999)
    );

    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn run_bench_s3_rtt(
    s3_rtt_ms: u64,
    jitter_ms: u64,
    partitions: i32,
    clients: usize,
    batches_per_client: usize,
    payload_bytes: usize,
    max_streamset_bytes: usize,
    flush_interval_ms: u64,
    sync_coalesce_ms: u64,
    sync_flush_bytes: usize,
    max_in_flight: usize,
) -> Result<()> {
    use borges_storage::chaos::{ChaosConfig, ChaosObjectStore};
    use std::sync::atomic::Ordering;

    let dir = std::env::temp_dir().join(format!("borges-s3-rtt-bench-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let obj_dir = dir.join("obj");
    std::fs::create_dir_all(&obj_dir)?;

    let local_store: Arc<dyn object_store::ObjectStore> =
        Arc::new(LocalFileSystem::new_with_prefix(&obj_dir)?);
    let chaos = Arc::new(ChaosObjectStore::new(
        local_store,
        ChaosConfig {
            seed: 42,
            put_fail_pct: 0,
            get_fail_pct: 0,
            max_delay_ms: jitter_ms,
        },
    ));
    chaos.set_hung_delay_ms(s3_rtt_ms);

    let store: Arc<dyn object_store::ObjectStore> = chaos.clone();
    let meta: Arc<dyn MetaStore> = Arc::new(RedbMetaStore::open(dir.join("meta.redb"))?);
    meta.create_topic("s3-rtt", partitions)?;

    let wal = WalBackend::open(dir.join("b.wal"), WalMode::Null)?;
    let mut scfg = StreamsetConfig::new(
        max_streamset_bytes,
        Duration::from_millis(flush_interval_ms),
    );
    scfg.sync_coalesce_window = Duration::from_millis(sync_coalesce_ms);
    scfg.sync_flush_bytes = sync_flush_bytes;
    scfg.max_in_flight = max_in_flight;
    let storage = StorageManager::with_shared_storage_config(wal, store, meta, scfg)
        .with_sync_s3_durability(true);

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let broker = BorgesBroker::new(
        BrokerConfig {
            listen_addr: addr,
            advertised_host: "127.0.0.1".into(),
            advertised_port: addr.port() as i32,
        },
        storage,
    );
    let server_task = tokio::spawn(broker.serve(listener));

    let value = vec![b's'; payload_bytes];
    let batch_bytes = build_single_record_batch(0, b"k", &value);
    let batch_len = batch_bytes.len();

    let start = Instant::now();
    let mut handles = Vec::with_capacity(clients);
    for c in 0..clients {
        let part_id = (c as i32) % partitions;
        let payload = batch_bytes.clone();
        handles.push(tokio::spawn(async move {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            let _ = stream.set_nodelay(true);
            let mut lats_us = Vec::with_capacity(batches_per_client);

            let req = ProduceRequest::default()
                .with_acks(-1)
                .with_timeout_ms(30_000)
                .with_topic_data(vec![
                    TopicProduceData::default()
                        .with_name(TopicName(StrBytes::from_static_str("s3-rtt")))
                        .with_partition_data(vec![
                            PartitionProduceData::default()
                                .with_index(part_id)
                                .with_records(Some(payload)),
                        ]),
                ]);
            let header = RequestHeader::default()
                .with_request_api_key(ApiKey::Produce as i16)
                .with_request_api_version(9)
                .with_correlation_id(1);
            let mut frame = BytesMut::new();
            frame.put_i32(0);
            header
                .encode(&mut frame, ApiKey::Produce.request_header_version(9))
                .unwrap();
            req.encode(&mut frame, 9).unwrap();
            let frame_len = (frame.len() - 4) as i32;
            frame[0..4].copy_from_slice(&frame_len.to_be_bytes());
            let frame = frame.freeze();

            let mut len_buf = [0u8; 4];
            let mut resp_buf = Vec::new();
            for _ in 0..batches_per_client {
                let t0 = Instant::now();
                stream.write_all(&frame).await.unwrap();
                stream.read_exact(&mut len_buf).await.unwrap();
                let rlen = i32::from_be_bytes(len_buf) as usize;
                resp_buf.resize(rlen, 0);
                stream.read_exact(&mut resp_buf).await.unwrap();
                let mut bytes = Bytes::copy_from_slice(&resp_buf);
                let _ =
                    ResponseHeader::decode(&mut bytes, ProduceResponse::header_version(9)).unwrap();
                let resp = ProduceResponse::decode(&mut bytes, 9).unwrap();
                assert_eq!(resp.responses[0].partition_responses[0].error_code, 0);
                lats_us.push(t0.elapsed().as_micros() as u64);
            }
            lats_us
        }));
    }

    let mut all_lats = Vec::with_capacity(clients * batches_per_client);
    for h in handles {
        all_lats.extend(h.await?);
    }
    let elapsed = start.elapsed();
    server_task.abort();

    all_lats.sort_unstable();
    let pct = |v: &[u64], p: f64| v[((v.len() - 1) as f64 * p) as usize];
    let avg_ms = (all_lats.iter().sum::<u64>() as f64 / all_lats.len() as f64) / 1000.0;
    let total_ops = all_lats.len();
    let total_bytes = (total_ops * batch_len) as f64;
    let ops_s = total_ops as f64 / elapsed.as_secs_f64();
    let mb_s = total_bytes / (1024.0 * 1024.0) / elapsed.as_secs_f64();

    let s3_puts = chaos.total_puts.load(Ordering::Relaxed);
    let s3_put_bytes = chaos.total_put_bytes.load(Ordering::Relaxed);
    let avg_obj_kib = if s3_puts > 0 {
        (s3_put_bytes as f64 / s3_puts as f64) / 1024.0
    } else {
        0.0
    };
    let total_gib = total_bytes / (1024.0 * 1024.0 * 1024.0);
    // AWS S3 Standard PUT pricing: $0.005 per 1,000 PUT requests.
    let put_cost_per_gib = if total_gib > 0.0 {
        (s3_puts as f64 / 1000.0) * 0.005 / total_gib
    } else {
        0.0
    };
    // Projected monthly S3 PUT cost at 100 MiB/s sustained ingestion (259,200 GiB/month).
    let monthly_100mibs_usd = put_cost_per_gib * (100.0 * 86_400.0 * 30.0 / 1024.0);

    println!(
        "=== Mode A High-RTT S3 Benchmark (rtt={s3_rtt_ms}ms + 0..{jitter_ms}ms jitter, parts={partitions}, clients={clients}, payload={payload_bytes}B) ==="
    );
    println!(
        "ops={total_ops}, elapsed={:.2}s, throughput={ops_s:.1} req/s ({mb_s:.2} MiB/s)",
        elapsed.as_secs_f64()
    );
    println!(
        "latency ms: avg={avg_ms:.1}  p50={:.1}  p99={:.1}  p99.9={:.1}",
        pct(&all_lats, 0.50) as f64 / 1000.0,
        pct(&all_lats, 0.99) as f64 / 1000.0,
        pct(&all_lats, 0.999) as f64 / 1000.0
    );
    println!(
        "S3 PUTs={s3_puts}, avg_obj={avg_obj_kib:.1} KiB, PUT_cost=${put_cost_per_gib:.5}/GiB (~${monthly_100mibs_usd:.0}/mo @ 100 MiB/s)"
    );

    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}

/// Generates high-entropy pseudo-random bytes so compression/dedup cannot cheat.
fn high_entropy_bytes(len: usize, seed: u64) -> Vec<u8> {
    let mut x = seed ^ 0x9e37_79b9_7f4a_7c15;
    let mut out = vec![0u8; len];
    for b in &mut out {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        *b = (x & 0xff) as u8;
    }
    out
}

async fn run_adversarial_suite() -> Result<()> {
    println!("==================================================================");
    println!("  Borges Adversarial Benchmark Suite (Finding Breaking Points)");
    println!("==================================================================\n");

    // ------------------------------------------------------------------
    // Scenario 1: Partition Fan-Out Scaling (10 -> 200 -> 1000 partitions, 256B small msgs)
    // ------------------------------------------------------------------
    println!("[Scenario 1] Partition Fan-Out Scaling (256B high-entropy msgs, io_uring WAL)");
    for num_parts in [10usize, 200, 1000] {
        let dir =
            std::env::temp_dir().join(format!("borges-adv-s1-{num_parts}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let wal = WalBackend::open(dir.join("s1.wal"), WalMode::Auto)?;
        let storage = StorageManager::new(wal);
        storage
            .create_topic("fanout".into(), num_parts as i32)
            .await;

        let ops_per_part = (4000 / num_parts).max(4);
        let mut handles = Vec::with_capacity(num_parts);
        let start = Instant::now();
        for pid in 0..num_parts {
            let part = storage
                .get_or_create_partition("fanout", pid as i32)
                .await
                .unwrap();
            let payload = high_entropy_bytes(256, pid as u64 + 1);
            let batch = build_single_record_batch(0, b"k", &payload);
            handles.push(tokio::spawn(async move {
                let mut lats = Vec::with_capacity(ops_per_part);
                for _ in 0..ops_per_part {
                    let t0 = Instant::now();
                    let _ = part.produce(batch.clone()).await.unwrap();
                    lats.push(t0.elapsed().as_micros() as u64);
                }
                lats
            }));
        }
        let mut all = Vec::new();
        for h in handles {
            all.extend(h.await?);
        }
        let elapsed = start.elapsed();
        all.sort_unstable();
        let pct = |v: &[u64], p: f64| v[((v.len() - 1) as f64 * p) as usize];
        println!(
            "  partitions={num_parts:<4} ops={:<5} thrpt={:>7.0} ops/s | p50={:>6}us p99={:>7}us p99.9={:>7}us",
            all.len(),
            all.len() as f64 / elapsed.as_secs_f64(),
            pct(&all, 0.50),
            pct(&all, 0.99),
            pct(&all, 0.999)
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
    println!();

    // ------------------------------------------------------------------
    // Scenario 2: Mixed Size HOL Blocking (1 MiB jumbo writers + 256B SLA writers)
    // ------------------------------------------------------------------
    println!("[Scenario 2] Mixed-Size Head-of-Line Blocking (1 MiB jumbo vs 256B SLA tenant)");
    {
        let dir = std::env::temp_dir().join(format!("borges-adv-s2-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let wal = WalBackend::open(dir.join("s2.wal"), WalMode::Auto)?;
        let storage = StorageManager::new(wal);
        storage.create_topic("mixed".into(), 8).await;

        let jumbo_batch = build_single_record_batch(0, b"j", &high_entropy_bytes(1024 * 1024, 7));
        let small_batch = build_single_record_batch(0, b"s", &high_entropy_bytes(256, 9));

        // Baseline: 4 small SLA writers alone (no jumbo noisy neighbor)
        let mut base_handles = Vec::new();
        for pid in 0..4i32 {
            let part = storage.get_or_create_partition("mixed", pid).await.unwrap();
            let b = small_batch.clone();
            base_handles.push(tokio::spawn(async move {
                let mut lats = Vec::with_capacity(200);
                for _ in 0..200 {
                    let t0 = Instant::now();
                    let _ = part.produce(b.clone()).await.unwrap();
                    lats.push(t0.elapsed().as_micros() as u64);
                }
                lats
            }));
        }
        let mut base_lats = Vec::new();
        for h in base_handles {
            base_lats.extend(h.await?);
        }
        base_lats.sort_unstable();

        // Contended: 4 small SLA writers + 2 jumbo 1 MiB noisy-neighbor writers
        let mut jumbo_handles = Vec::new();
        for pid in 4..6i32 {
            let part = storage.get_or_create_partition("mixed", pid).await.unwrap();
            let b = jumbo_batch.clone();
            jumbo_handles.push(tokio::spawn(async move {
                for _ in 0..40 {
                    let _ = part.produce(b.clone()).await.unwrap();
                }
            }));
        }
        let mut small_handles = Vec::new();
        for pid in 0..4i32 {
            let part = storage.get_or_create_partition("mixed", pid).await.unwrap();
            let b = small_batch.clone();
            small_handles.push(tokio::spawn(async move {
                let mut lats = Vec::with_capacity(200);
                for _ in 0..200 {
                    let t0 = Instant::now();
                    let _ = part.produce(b.clone()).await.unwrap();
                    lats.push(t0.elapsed().as_micros() as u64);
                }
                lats
            }));
        }
        let mut contended_lats = Vec::new();
        for h in small_handles {
            contended_lats.extend(h.await?);
        }
        for h in jumbo_handles {
            h.await?;
        }
        contended_lats.sort_unstable();
        let pct = |v: &[u64], p: f64| v[((v.len() - 1) as f64 * p) as usize];
        println!(
            "  small-only baseline : p50={:>6}us  p99={:>7}us  p99.9={:>7}us",
            pct(&base_lats, 0.50),
            pct(&base_lats, 0.99),
            pct(&base_lats, 0.999)
        );
        println!(
            "  small + 1MiB jumbo  : p50={:>6}us  p99={:>7}us  p99.9={:>7}us  (p99.9 ratio={:.2}x)",
            pct(&contended_lats, 0.50),
            pct(&contended_lats, 0.99),
            pct(&contended_lats, 0.999),
            pct(&contended_lats, 0.999) as f64 / pct(&base_lats, 0.999).max(1) as f64
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
    println!();

    // ------------------------------------------------------------------
    // Scenario 3: High-RTT S3 Brownout (80ms PUT latency): Serial (1) vs Concurrent (8) Flusher
    // ------------------------------------------------------------------
    println!(
        "[Scenario 3] High-RTT S3 Brownout (80ms PUT RTT): Serial (in_flight=1) vs Concurrent (in_flight=8)"
    );
    for max_in_flight in [1usize, 8] {
        let dir = std::env::temp_dir().join(format!(
            "borges-adv-s3-{max_in_flight}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let obj_dir = dir.join("obj");
        std::fs::create_dir_all(&obj_dir)?;
        let inner_store = Arc::new(LocalFileSystem::new_with_prefix(&obj_dir)?);
        let slow_store = Arc::new(SlowPutStore {
            inner: inner_store,
            put_delay: Duration::from_millis(80),
        });
        let meta: Arc<dyn MetaStore> = Arc::new(FileMetaStore::open(dir.join("meta.json"))?);
        let flusher = borges_storage::StreamsetFlusher::spawn_with_concurrency(
            slow_store,
            Arc::clone(&meta),
            1024 * 1024, // 1 MiB streamsets -> 16 uploads for 16 MiB
            Duration::from_secs(60),
            max_in_flight,
        );
        let epoch = meta.acquire_partition_lease("s3test", 0)?.lease_epoch;
        let chunk = Bytes::from(high_entropy_bytes(256 * 1024, 42)); // 256 KiB each
        let total_chunks = 64usize; // 16 MiB total -> 16 PUTs of 1 MiB
        let start = Instant::now();
        for i in 0..total_chunks as i64 {
            flusher
                .enqueue(borges_storage::PendingBatch {
                    topic: "s3test".into(),
                    partition: 0,
                    lease_epoch: epoch,
                    base_offset: i,
                    next_offset: i + 1,
                    payload: chunk.clone(),
                    producer_update: None,
                    flushed_watermark: None,
                    ack: None,
                })
                .await?;
        }
        let _ = flusher.flush_now().await?;
        let elapsed = start.elapsed();
        let mb_s = 16.0 / elapsed.as_secs_f64();
        println!(
            "  max_in_flight={max_in_flight} | 16 MiB (16x 1MiB PUT @ 80ms RTT) in {:.2}s => {:>6.1} MiB/s",
            elapsed.as_secs_f64(),
            mb_s
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
    println!();

    // ------------------------------------------------------------------
    // Scenario 4: Metadata Scale Storm (JSON FileMetaStore O(N) vs RedbMetaStore O(log N))
    // ------------------------------------------------------------------
    println!("[Scenario 4] Metadata Scale Storm: JSON FileMetaStore vs RedbMetaStore (B-Tree)");
    {
        let dir = std::env::temp_dir().join(format!("borges-adv-s4-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let json_path = dir.join("meta.json");
        let redb_path = dir.join("meta.redb");
        let json_meta = FileMetaStore::open(&json_path)?;
        let redb_meta = borges_storage::RedbMetaStore::open(&redb_path)?;

        for (label, store, path) in [
            ("json", &json_meta as &dyn MetaStore, &json_path),
            ("redb", &redb_meta as &dyn MetaStore, &redb_path),
        ] {
            let epoch = store.acquire_partition_lease("metastorm", 0)?.lease_epoch;
            for target_n in [100usize, 1000, 3000] {
                let current = store.get_partition_meta("metastorm", 0)?.segments.len();
                let mut lats_us = Vec::new();
                for i in current..target_n {
                    let t0 = Instant::now();
                    store.commit_streamset(&[borges_storage::SegmentCommit {
                        topic: "metastorm".into(),
                        partition: 0,
                        expected_epoch: epoch,
                        entry: borges_storage::SegmentEntry {
                            base_offset: i as i64,
                            next_offset: i as i64 + 1,
                            object_key: format!("streamsets/seg-{i:016x}.bst"),
                            byte_offset: 0,
                            byte_len: 1024,
                        },
                        producer_updates: vec![],
                    }])?;
                    if i >= target_n.saturating_sub(50) {
                        lats_us.push(t0.elapsed().as_micros() as u64);
                    }
                }
                lats_us.sort_unstable();
                let pct = |v: &[u64], p: f64| v[((v.len() - 1) as f64 * p) as usize];
                let file_kb = std::fs::metadata(path)?.len() / 1024;
                println!(
                    "  [{label:<4}] segments={target_n:<5} | file={file_kb:>5} KiB | commit p50={:>6}us  p99={:>7}us",
                    pct(&lats_us, 0.50),
                    pct(&lats_us, 0.99)
                );
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    Ok(())
}

/// `ObjectStore` wrapper that injects fixed artificial RTT on `put_opts` to simulate real S3 latency.
#[derive(Debug)]
struct SlowPutStore {
    inner: Arc<LocalFileSystem>,
    put_delay: Duration,
}

impl std::fmt::Display for SlowPutStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "SlowPutStore({:?})", self.put_delay)
    }
}

#[async_trait::async_trait]
impl object_store::ObjectStore for SlowPutStore {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        tokio::time::sleep(self.put_delay).await;
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(location, options).await
    }

    async fn delete(&self, location: &object_store::path::Path) -> object_store::Result<()> {
        self.inner.delete(location).await
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
    ) -> object_store::Result<()> {
        self.inner.copy(from, to).await
    }

    async fn copy_if_not_exists(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
    ) -> object_store::Result<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

/// Universal pipelined Kafka Produce benchmark that runs identically against
/// Borges, Redpanda, or any Kafka-compatible broker. Supports both closed-loop
/// saturation (`rate_per_sec == 0`) and open-loop constant arrival rate (`rate_per_sec > 0`),
/// as well as fixed-duration steady-state runs (`duration_secs > 0`).
#[allow(clippy::too_many_arguments)]
async fn run_universal_kafka_bench(
    addr: &str,
    topic: &str,
    partitions: i32,
    clients: usize,
    in_flight: usize,
    batches_per_client: usize,
    payload_bytes: usize,
    round_robin_partitions: bool,
    create_wait_ms: u64,
    duration_secs: u64,
    rate_per_sec: u64,
) -> Result<()> {
    // 1. Ensure topic exists via CreateTopics v5 (ignore TOPIC_ALREADY_EXISTS=36),
    //    then poll Metadata v9 until every partition reports a valid leader.
    {
        let mut admin = TcpStream::connect(addr).await?;
        let _ = admin.set_nodelay(true);
        let req = CreateTopicsRequest::default()
            .with_timeout_ms(30_000)
            .with_topics(vec![
                CreatableTopic::default()
                    .with_name(TopicName(StrBytes::from_string(topic.to_string())))
                    .with_num_partitions(partitions)
                    .with_replication_factor(1),
            ]);
        let header = RequestHeader::default()
            .with_request_api_key(ApiKey::CreateTopics as i16)
            .with_request_api_version(5)
            .with_correlation_id(1)
            .with_client_id(Some(StrBytes::from_static_str("borges-bench")));
        let mut buf = BytesMut::new();
        buf.put_i32(0);
        header.encode(&mut buf, ApiKey::CreateTopics.request_header_version(5))?;
        req.encode(&mut buf, 5)?;
        let len = (buf.len() - 4) as i32;
        buf[0..4].copy_from_slice(&len.to_be_bytes());
        admin.write_all(&buf).await?;

        let mut len_buf = [0u8; 4];
        admin.read_exact(&mut len_buf).await?;
        let rlen = i32::from_be_bytes(len_buf) as usize;
        let mut rbuf = vec![0u8; rlen];
        admin.read_exact(&mut rbuf).await?;
        let mut bytes = Bytes::from(rbuf);
        let _ = ResponseHeader::decode(&mut bytes, CreateTopicsResponse::header_version(5))?;
        let resp = CreateTopicsResponse::decode(&mut bytes, 5)?;
        let code = resp.topics.first().map_or(0, |t| t.error_code);
        if code != 0 && code != 36 {
            anyhow::bail!("CreateTopics failed with Kafka error_code={code}");
        }

        // Poll Metadata v9 until all partitions have an elected leader (max 30s).
        let ready_deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let mreq = MetadataRequest::default()
                .with_topics(Some(vec![MetadataRequestTopic::default().with_name(Some(
                    TopicName(StrBytes::from_string(topic.to_string())),
                ))]));
            let mhdr = RequestHeader::default()
                .with_request_api_key(ApiKey::Metadata as i16)
                .with_request_api_version(9)
                .with_correlation_id(2)
                .with_client_id(Some(StrBytes::from_static_str("borges-bench")));
            let mut mbuf = BytesMut::new();
            mbuf.put_i32(0);
            mhdr.encode(&mut mbuf, ApiKey::Metadata.request_header_version(9))?;
            mreq.encode(&mut mbuf, 9)?;
            let mlen = (mbuf.len() - 4) as i32;
            mbuf[0..4].copy_from_slice(&mlen.to_be_bytes());
            admin.write_all(&mbuf).await?;

            admin.read_exact(&mut len_buf).await?;
            let mrlen = i32::from_be_bytes(len_buf) as usize;
            let mut mrbuf = vec![0u8; mrlen];
            admin.read_exact(&mut mrbuf).await?;
            let mut mbytes = Bytes::from(mrbuf);
            let _ = ResponseHeader::decode(&mut mbytes, MetadataResponse::header_version(9))?;
            let mresp = MetadataResponse::decode(&mut mbytes, 9)?;
            let all_ready = mresp.topics.first().is_some_and(|t| {
                t.error_code == 0
                    && t.partitions.len() >= partitions as usize
                    && t.partitions
                        .iter()
                        .all(|p| p.error_code == 0 && p.leader_id.0 >= 0)
            });
            if all_ready {
                break;
            }
            if Instant::now() >= ready_deadline {
                anyhow::bail!(
                    "Timed out waiting for all {partitions} partition leaders on {topic}"
                );
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        if create_wait_ms > 0 {
            tokio::time::sleep(Duration::from_millis(create_wait_ms)).await;
        }
    }

    let start = Instant::now();
    let deadline = if duration_secs > 0 {
        Some(start + Duration::from_secs(duration_secs))
    } else {
        None
    };
    let open_loop_interval = if rate_per_sec > 0 {
        Some(Duration::from_secs_f64(
            clients as f64 / rate_per_sec as f64,
        ))
    } else {
        None
    };
    let mut handles = Vec::with_capacity(clients);
    let mut sample_batch_len = 0usize;

    for cid in 0..clients {
        let addr_owned = addr.to_string();
        let topic_owned = topic.to_string();
        let payload = high_entropy_bytes(payload_bytes, cid as u64 + 101);
        let batch = build_single_record_batch(0, b"k", &payload);
        sample_batch_len = batch.len();

        handles.push(tokio::spawn(async move {
            let stream = TcpStream::connect(&addr_owned).await?;
            let _ = stream.set_nodelay(true);
            let (mut reader, mut writer) = stream.into_split();

            let encode_produce = move |pid: i32, batch: Bytes| -> Result<Bytes> {
                let req = ProduceRequest::default()
                    .with_acks(-1)
                    .with_timeout_ms(10_000)
                    .with_topic_data(vec![
                        TopicProduceData::default()
                            .with_name(TopicName(StrBytes::from_string(topic_owned.clone())))
                            .with_partition_data(vec![
                                PartitionProduceData::default()
                                    .with_index(pid)
                                    .with_records(Some(batch)),
                            ]),
                    ]);
                let header = RequestHeader::default()
                    .with_request_api_key(ApiKey::Produce as i16)
                    .with_request_api_version(8)
                    .with_correlation_id(1)
                    .with_client_id(Some(StrBytes::from_static_str("borges-bench")));
                let mut frame = BytesMut::new();
                frame.put_i32(0);
                header.encode(&mut frame, ApiKey::Produce.request_header_version(8))?;
                req.encode(&mut frame, 8)?;
                let flen = (frame.len() - 4) as i32;
                frame[0..4].copy_from_slice(&flen.to_be_bytes());
                Ok(frame.freeze())
            };

            let single_frame = if !round_robin_partitions {
                Some(encode_produce(
                    (cid as i32) % partitions.max(1),
                    batch.clone(),
                )?)
            } else {
                None
            };

            let chan_cap = if open_loop_interval.is_some() {
                in_flight.max(4096)
            } else {
                in_flight
            };
            let (ts_tx, mut ts_rx) = tokio::sync::mpsc::channel::<Instant>(chan_cap);
            let writer_task = tokio::spawn(async move {
                let mut seq = 0usize;
                loop {
                    if let Some(dl) = deadline {
                        if Instant::now() >= dl {
                            break;
                        }
                    } else if seq >= batches_per_client {
                        break;
                    }
                    let t0 = if let Some(iv) = open_loop_interval {
                        let scheduled = start + iv.mul_f64(seq as f64);
                        let now = Instant::now();
                        if scheduled > now {
                            tokio::time::sleep(scheduled - now).await;
                        }
                        scheduled
                    } else {
                        Instant::now()
                    };
                    let frame = match &single_frame {
                        Some(f) => f.clone(),
                        None => {
                            let pid = ((cid + seq * clients) as i32) % partitions.max(1);
                            encode_produce(pid, batch.clone())?
                        }
                    };
                    if ts_tx.send(t0).await.is_err() {
                        anyhow::bail!("reader exited");
                    }
                    writer.write_all(&frame).await?;
                    seq += 1;
                }
                drop(ts_tx);
                // Return `writer` so TCP half-close (FIN) is NOT sent before responses are read.
                Ok::<tokio::net::tcp::OwnedWriteHalf, anyhow::Error>(writer)
            });

            let mut lats_us = Vec::with_capacity(if deadline.is_some() {
                8192
            } else {
                batches_per_client
            });
            let mut len_buf = [0u8; 4];
            let mut resp_buf = Vec::new();
            while let Some(t0) = ts_rx.recv().await {
                reader.read_exact(&mut len_buf).await?;
                let rlen = i32::from_be_bytes(len_buf) as usize;
                resp_buf.resize(rlen, 0);
                reader.read_exact(&mut resp_buf).await?;
                let mut bytes = Bytes::copy_from_slice(&resp_buf);
                let _ = ResponseHeader::decode(&mut bytes, ProduceResponse::header_version(8))?;
                let resp = ProduceResponse::decode(&mut bytes, 8)?;
                let code = resp.responses[0].partition_responses[0].error_code;
                if code != 0 {
                    anyhow::bail!("Produce failed with Kafka error_code={code}");
                }
                lats_us.push(t0.elapsed().as_micros() as u64);
            }
            let _writer = writer_task.await??;
            Ok::<Vec<u64>, anyhow::Error>(lats_us)
        }));
    }

    let mut all_lats = Vec::new();
    for h in handles {
        all_lats.extend(h.await??);
    }
    let elapsed = start.elapsed();
    all_lats.sort_unstable();
    let pct = |v: &[u64], p: f64| {
        if v.is_empty() {
            0
        } else {
            v[((v.len() - 1) as f64 * p) as usize]
        }
    };
    let total_ops = all_lats.len();
    let ops_s = total_ops as f64 / elapsed.as_secs_f64();
    let mb_s = (total_ops * sample_batch_len) as f64 / (1024.0 * 1024.0) / elapsed.as_secs_f64();

    let mode_label = if rate_per_sec > 0 {
        format!("open-loop target={rate_per_sec}/s")
    } else {
        format!("closed-loop in_flight={in_flight}")
    };
    println!("=== Universal Kafka Produce Bench ({addr}, {mode_label}) ===");
    println!(
        "clients={clients}, partitions={partitions}, rr={round_robin_partitions}, ops={total_ops}, batch={sample_batch_len}B, elapsed={:.2}s",
        elapsed.as_secs_f64()
    );
    println!("throughput: {ops_s:.0} batches/s ({mb_s:.1} MiB/s)");
    println!(
        "latency us: p50={}  p99={}  p99.9={}",
        pct(&all_lats, 0.50),
        pct(&all_lats, 0.99),
        pct(&all_lats, 0.999)
    );
    Ok(())
}

/// Walk concatenated Kafka RecordBatch v2 frames and return `(batch_count, next_offset)`.
fn scan_record_batches(buf: &[u8]) -> (usize, Option<i64>) {
    let mut pos = 0usize;
    let mut batches = 0usize;
    let mut next_offset = None;
    while pos + 12 <= buf.len() {
        let base_offset = i64::from_be_bytes(buf[pos..pos + 8].try_into().unwrap());
        let batch_len = i32::from_be_bytes(buf[pos + 8..pos + 12].try_into().unwrap());
        if batch_len <= 0 {
            break;
        }
        let frame_len = 12 + batch_len as usize;
        if pos + frame_len > buf.len() {
            break;
        }
        if frame_len >= 27 {
            let last_delta = i32::from_be_bytes(buf[pos + 23..pos + 27].try_into().unwrap());
            next_offset = Some(base_offset + last_delta as i64 + 1);
        }
        batches += 1;
        pos += frame_len;
    }
    (batches, next_offset)
}

/// Universal Kafka Fetch (Consumer) benchmark across all partitions from offset 0
/// until each partition reaches its high watermark.
async fn run_universal_kafka_fetch_bench(
    addr: &str,
    topic: &str,
    partitions: i32,
    clients: usize,
    fetch_max_bytes: i32,
) -> Result<()> {
    let start = Instant::now();
    let num_clients = clients.min(partitions.max(1) as usize);
    let mut handles = Vec::with_capacity(num_clients);

    for cid in 0..num_clients {
        let addr_owned = addr.to_string();
        let topic_owned = topic.to_string();
        let my_parts: Vec<i32> = (0..partitions)
            .filter(|p| (*p as usize) % num_clients == cid)
            .collect();

        handles.push(tokio::spawn(async move {
            let mut stream = TcpStream::connect(&addr_owned).await?;
            let _ = stream.set_nodelay(true);
            let mut lats_us = Vec::new();
            let mut total_bytes = 0usize;
            let mut total_batches = 0usize;
            let mut len_buf = [0u8; 4];
            let mut resp_buf = Vec::new();

            // Query earliest available offsets (ListOffsets timestamp = -2) so Fetch works
            // cleanly when brokers enforce bounded WAL/TailCache or log retention.
            let mut earliest_offsets = std::collections::HashMap::with_capacity(my_parts.len());
            if !my_parts.is_empty() {
                let lo_req = ListOffsetsRequest::default()
                    .with_replica_id(kafka_protocol::messages::BrokerId(-1))
                    .with_topics(vec![
                        ListOffsetsTopic::default()
                            .with_name(TopicName(StrBytes::from_string(topic_owned.clone())))
                            .with_partitions(
                                my_parts
                                    .iter()
                                    .map(|&pid| {
                                        ListOffsetsPartition::default()
                                            .with_partition_index(pid)
                                            .with_timestamp(-2)
                                    })
                                    .collect(),
                            ),
                    ]);
                let lo_hdr = RequestHeader::default()
                    .with_request_api_key(ApiKey::ListOffsets as i16)
                    .with_request_api_version(5)
                    .with_correlation_id(0)
                    .with_client_id(Some(StrBytes::from_static_str("borges-fetch-bench")));
                let mut lo_frame = BytesMut::new();
                lo_frame.put_i32(0);
                lo_hdr.encode(&mut lo_frame, ApiKey::ListOffsets.request_header_version(5))?;
                lo_req.encode(&mut lo_frame, 5)?;
                let flen = (lo_frame.len() - 4) as i32;
                lo_frame[0..4].copy_from_slice(&flen.to_be_bytes());
                stream.write_all(&lo_frame).await?;
                stream.read_exact(&mut len_buf).await?;
                let rlen = i32::from_be_bytes(len_buf) as usize;
                resp_buf.resize(rlen, 0);
                stream.read_exact(&mut resp_buf).await?;
                let mut rbytes = Bytes::copy_from_slice(&resp_buf);
                let _ = ResponseHeader::decode(
                    &mut rbytes,
                    ApiKey::ListOffsets.response_header_version(5),
                )?;
                let lo_resp = ListOffsetsResponse::decode(&mut rbytes, 5)?;
                for t in lo_resp.topics {
                    for p in t.partitions {
                        if p.error_code == 0 && p.offset >= 0 {
                            earliest_offsets.insert(p.partition_index, p.offset);
                        }
                    }
                }
            }

            for pid in my_parts {
                let mut offset = earliest_offsets.get(&pid).copied().unwrap_or(0);
                loop {
                    let req = FetchRequest::default()
                        .with_replica_id(kafka_protocol::messages::BrokerId(-1))
                        .with_max_wait_ms(100)
                        .with_min_bytes(1)
                        .with_max_bytes(fetch_max_bytes)
                        .with_topics(vec![
                            FetchTopic::default()
                                .with_topic(TopicName(StrBytes::from_string(topic_owned.clone())))
                                .with_partitions(vec![
                                    FetchPartition::default()
                                        .with_partition(pid)
                                        .with_fetch_offset(offset)
                                        .with_partition_max_bytes(fetch_max_bytes),
                                ]),
                        ]);
                    let header = RequestHeader::default()
                        .with_request_api_key(ApiKey::Fetch as i16)
                        .with_request_api_version(11)
                        .with_correlation_id(1)
                        .with_client_id(Some(StrBytes::from_static_str("borges-fetch-bench")));
                    let mut frame = BytesMut::new();
                    frame.put_i32(0);
                    header.encode(&mut frame, ApiKey::Fetch.request_header_version(11))?;
                    req.encode(&mut frame, 11)?;
                    let flen = (frame.len() - 4) as i32;
                    frame[0..4].copy_from_slice(&flen.to_be_bytes());

                    let t0 = Instant::now();
                    stream.write_all(&frame).await?;
                    stream.read_exact(&mut len_buf).await?;
                    let rlen = i32::from_be_bytes(len_buf) as usize;
                    resp_buf.resize(rlen, 0);
                    stream.read_exact(&mut resp_buf).await?;
                    lats_us.push(t0.elapsed().as_micros() as u64);

                    let mut bytes = Bytes::copy_from_slice(&resp_buf);
                    let _ = ResponseHeader::decode(&mut bytes, FetchResponse::header_version(11))?;
                    let resp = FetchResponse::decode(&mut bytes, 11)?;
                    let part = &resp.responses[0].partitions[0];
                    if part.error_code != 0 {
                        anyhow::bail!("Fetch failed with Kafka error_code={}", part.error_code);
                    }
                    let hwm = part.high_watermark;
                    let rec_bytes = part.records.as_ref().map_or(0, |b| b.len());
                    if rec_bytes == 0 {
                        break;
                    }
                    total_bytes += rec_bytes;
                    let (bcount, next_off) =
                        scan_record_batches(part.records.as_ref().unwrap().as_ref());
                    total_batches += bcount;
                    match next_off {
                        Some(n) if n > offset => offset = n,
                        _ => break,
                    }
                    if hwm > 0 && offset >= hwm {
                        break;
                    }
                }
            }
            Ok::<(Vec<u64>, usize, usize), anyhow::Error>((lats_us, total_bytes, total_batches))
        }));
    }

    let mut all_lats = Vec::new();
    let mut total_bytes = 0usize;
    let mut total_batches = 0usize;
    for h in handles {
        let (lats, bytes, batches) = h.await??;
        all_lats.extend(lats);
        total_bytes += bytes;
        total_batches += batches;
    }
    let elapsed = start.elapsed();
    all_lats.sort_unstable();
    let pct = |v: &[u64], p: f64| {
        if v.is_empty() {
            0
        } else {
            v[((v.len() - 1) as f64 * p) as usize]
        }
    };
    let mb_s = total_bytes as f64 / (1024.0 * 1024.0) / elapsed.as_secs_f64();
    let batch_s = total_batches as f64 / elapsed.as_secs_f64();

    println!("=== Universal Kafka Fetch Bench ({addr}) ===");
    println!(
        "clients={num_clients}, partitions={partitions}, fetch_reqs={}, batches={total_batches}, bytes={total_bytes}, elapsed={:.3}s",
        all_lats.len(),
        elapsed.as_secs_f64()
    );
    println!("throughput: {batch_s:.0} batches/s ({mb_s:.1} MiB/s)");
    println!(
        "fetch-req latency us: p50={}  p99={}  p99.9={}",
        pct(&all_lats, 0.50),
        pct(&all_lats, 0.99),
        pct(&all_lats, 0.999)
    );
    Ok(())
}

async fn run_tcp_bench(
    mode: WalMode,
    clients: usize,
    batches_per_client: usize,
    payload_bytes: usize,
    concurrent_compaction: bool,
) -> Result<()> {
    let dir = std::env::temp_dir().join(format!("borges-tcp-bench-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let obj_dir = dir.join("obj");
    std::fs::create_dir_all(&obj_dir)?;

    let store = Arc::new(LocalFileSystem::new_with_prefix(&obj_dir)?);
    let meta: Arc<dyn MetaStore> = Arc::new(FileMetaStore::open(dir.join("meta.json"))?);
    let wal = WalBackend::open(dir.join("bench.wal"), mode)?;
    let backend = wal.backend_name();
    let storage = if concurrent_compaction {
        StorageManager::with_shared_storage(
            wal,
            Arc::clone(&store) as Arc<dyn object_store::ObjectStore>,
            Arc::clone(&meta),
            1024 * 1024,
            Duration::from_millis(100),
        )
    } else {
        StorageManager::new(wal)
    };
    storage.create_topic("bench".into(), clients as i32).await;

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let broker = BorgesBroker::new(
        BrokerConfig {
            listen_addr: addr,
            advertised_host: "127.0.0.1".into(),
            advertised_port: addr.port() as i32,
        },
        storage.clone(),
    );
    let server_task = tokio::spawn(async move { broker.serve(listener).await });

    let compaction_task = if concurrent_compaction {
        let compactor = LakehouseCompactor::new(store, meta, 2)?;
        Some(tokio::spawn(async move {
            let mut total_compacted = 0usize;
            loop {
                if let Ok(rep) = compactor.compact_topic("bench").await {
                    total_compacted += rep.rows_compacted;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
                if total_compacted == usize::MAX {
                    break;
                }
            }
        }))
    } else {
        None
    };

    let payload = vec![b'x'; payload_bytes];
    let sample_batch = build_single_record_batch(0, b"k", &payload);
    let batch_len = sample_batch.len();

    let start = Instant::now();
    let mut handles = Vec::with_capacity(clients);
    for pid in 0..clients {
        let batch = sample_batch.clone();
        handles.push(tokio::spawn(async move {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            let _ = stream.set_nodelay(true);
            let mut lats_us = Vec::with_capacity(batches_per_client);

            // Pre-encode the ProduceRequest frame once per client to measure broker, not client encoding.
            let req = ProduceRequest::default()
                .with_acks(-1)
                .with_timeout_ms(5000)
                .with_topic_data(vec![
                    TopicProduceData::default()
                        .with_name(TopicName(StrBytes::from_static_str("bench")))
                        .with_partition_data(vec![
                            PartitionProduceData::default()
                                .with_index(pid as i32)
                                .with_records(Some(batch)),
                        ]),
                ]);
            let header = RequestHeader::default()
                .with_request_api_key(ApiKey::Produce as i16)
                .with_request_api_version(9)
                .with_correlation_id(1);
            let mut frame = BytesMut::new();
            frame.put_i32(0);
            header
                .encode(&mut frame, ApiKey::Produce.request_header_version(9))
                .unwrap();
            req.encode(&mut frame, 9).unwrap();
            let frame_len = (frame.len() - 4) as i32;
            frame[0..4].copy_from_slice(&frame_len.to_be_bytes());
            let frame = frame.freeze();

            let mut len_buf = [0u8; 4];
            let mut resp_buf = Vec::new();
            for _ in 0..batches_per_client {
                let t0 = Instant::now();
                stream.write_all(&frame).await.unwrap();
                stream.read_exact(&mut len_buf).await.unwrap();
                let rlen = i32::from_be_bytes(len_buf) as usize;
                resp_buf.resize(rlen, 0);
                stream.read_exact(&mut resp_buf).await.unwrap();
                let mut bytes = Bytes::copy_from_slice(&resp_buf);
                let _ =
                    ResponseHeader::decode(&mut bytes, ProduceResponse::header_version(9)).unwrap();
                let resp = ProduceResponse::decode(&mut bytes, 9).unwrap();
                assert_eq!(resp.responses[0].partition_responses[0].error_code, 0);
                lats_us.push(t0.elapsed().as_micros() as u64);
            }
            lats_us
        }));
    }

    let mut all_lats = Vec::with_capacity(clients * batches_per_client);
    for h in handles {
        all_lats.extend(h.await?);
    }
    let elapsed = start.elapsed();
    if let Some(t) = compaction_task {
        t.abort();
    }
    server_task.abort();

    all_lats.sort_unstable();
    let pct = |v: &[u64], p: f64| v[((v.len() - 1) as f64 * p) as usize];
    let total_ops = all_lats.len();
    let ops_s = total_ops as f64 / elapsed.as_secs_f64();
    let mb_s = (total_ops * batch_len) as f64 / (1024.0 * 1024.0) / elapsed.as_secs_f64();

    println!(
        "=== Borges End-to-End TCP Produce Benchmark (wal={backend}, concurrent_compaction={concurrent_compaction}) ==="
    );
    println!(
        "clients={clients}, ops={total_ops}, batch_bytes={batch_len}, elapsed={:.2}s",
        elapsed.as_secs_f64()
    );
    println!("throughput: {ops_s:.0} batches/s ({mb_s:.1} MiB/s)");
    println!(
        "TCP produce latency us: p50={}  p99={}  p99.9={}",
        pct(&all_lats, 0.50),
        pct(&all_lats, 0.99),
        pct(&all_lats, 0.999)
    );

    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}

async fn run_bench_autoscale_handover(
    s3_rtt_ms: u64,
    jitter_ms: u64,
    partitions: i32,
    consumer_groups: usize,
    pre_segments_per_part: usize,
    produce_ops_per_part: usize,
) -> Result<()> {
    use borges_storage::chaos::{ChaosConfig, ChaosObjectStore};
    use std::sync::atomic::Ordering;

    let dir = std::env::temp_dir().join(format!("borges-handover-bench-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let obj_dir = dir.join("obj");
    std::fs::create_dir_all(&obj_dir)?;

    let local_store: Arc<dyn object_store::ObjectStore> =
        Arc::new(LocalFileSystem::new_with_prefix(&obj_dir)?);
    let meta: Arc<dyn MetaStore> = Arc::new(RedbMetaStore::open(dir.join("meta.redb"))?);
    meta.create_topic("handover", partitions)?;

    // Phase 1: Old broker pre-populates `pre_segments_per_part` S3 segments per partition.
    let s_old = StorageManager::with_shared_storage(
        WalBackend::open(dir.join("old.wal"), WalMode::Null)?,
        Arc::clone(&local_store),
        Arc::clone(&meta),
        1024 * 1024,
        Duration::from_secs(60),
    );
    let payload = vec![b'h'; 4096];
    for seg_idx in 0..pre_segments_per_part {
        for pid in 0..partitions {
            let h = s_old
                .get_or_create_partition("handover", pid)
                .await
                .unwrap();
            let batch = build_single_record_batch(0, b"k", &payload);
            h.produce(batch).await?;
        }
        s_old.flush_streamsets().await?;
        let _ = seg_idx;
    }
    drop(s_old);

    let total_unique_segments: usize = (0..partitions)
        .map(|pid| {
            meta.get_partition_meta("handover", pid)
                .map(|m| m.segments.len())
                .unwrap_or(0)
        })
        .sum();

    // Phase 2: Fresh stateless Broker #2 takes over with EMPTY TailCache & WarmSegmentCache
    // behind a realistic 50ms + jitter cloud S3 RTT link.
    let chaos = Arc::new(ChaosObjectStore::new(
        local_store,
        ChaosConfig {
            seed: 99,
            put_fail_pct: 0,
            get_fail_pct: 0,
            max_delay_ms: jitter_ms,
        },
    ));
    chaos.set_hung_delay_ms(s3_rtt_ms);
    let store: Arc<dyn object_store::ObjectStore> = chaos.clone();

    let s_new = StorageManager::with_shared_storage(
        WalBackend::open(dir.join("new.wal"), WalMode::Null)?,
        store,
        Arc::clone(&meta),
        4 * 1024 * 1024,
        Duration::from_secs(60),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let broker = BorgesBroker::new(
        BrokerConfig {
            listen_addr: addr,
            advertised_host: "127.0.0.1".into(),
            advertised_port: addr.port() as i32,
        },
        s_new,
    );
    let server_task = tokio::spawn(broker.serve(listener));

    // Launch concurrent live Produce writers + Cold-Takeover Fetch consumers simultaneously!
    let prod_batch = build_single_record_batch(0, b"k", &vec![b'p'; 1024]);
    let start = Instant::now();

    let mut prod_handles = Vec::new();
    for pid in 0..partitions {
        let b = prod_batch.clone();
        prod_handles.push(tokio::spawn(async move {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            let _ = stream.set_nodelay(true);
            let req = ProduceRequest::default()
                .with_acks(-1)
                .with_timeout_ms(30_000)
                .with_topic_data(vec![
                    TopicProduceData::default()
                        .with_name(TopicName(StrBytes::from_static_str("handover")))
                        .with_partition_data(vec![
                            PartitionProduceData::default()
                                .with_index(pid)
                                .with_records(Some(b)),
                        ]),
                ]);
            let hdr = RequestHeader::default()
                .with_request_api_key(ApiKey::Produce as i16)
                .with_request_api_version(8)
                .with_correlation_id(1);
            let mut frame = BytesMut::new();
            frame.put_i32(0);
            hdr.encode(&mut frame, ApiKey::Produce.request_header_version(8))
                .unwrap();
            req.encode(&mut frame, 8).unwrap();
            let flen = (frame.len() - 4) as i32;
            frame[0..4].copy_from_slice(&flen.to_be_bytes());
            let frame = frame.freeze();

            let mut lats = Vec::with_capacity(produce_ops_per_part);
            let mut lbuf = [0u8; 4];
            let mut rbuf = Vec::new();
            for _ in 0..produce_ops_per_part {
                let t0 = Instant::now();
                stream.write_all(&frame).await.unwrap();
                stream.read_exact(&mut lbuf).await.unwrap();
                let rlen = i32::from_be_bytes(lbuf) as usize;
                rbuf.resize(rlen, 0);
                stream.read_exact(&mut rbuf).await.unwrap();
                let mut bytes = Bytes::copy_from_slice(&rbuf);
                let _ =
                    ResponseHeader::decode(&mut bytes, ProduceResponse::header_version(8)).unwrap();
                let resp = ProduceResponse::decode(&mut bytes, 8).unwrap();
                assert_eq!(resp.responses[0].partition_responses[0].error_code, 0);
                lats.push(t0.elapsed().as_micros() as u64);
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            lats
        }));
    }

    let mut fetch_handles = Vec::new();
    for _cg in 0..consumer_groups {
        for pid in 0..partitions {
            fetch_handles.push(tokio::spawn(async move {
                let mut stream = TcpStream::connect(addr).await.unwrap();
                let _ = stream.set_nodelay(true);
                let mut lats = Vec::new();
                let mut lbuf = [0u8; 4];
                let mut rbuf = Vec::new();
                // Read each historical segment sequentially from offset 0 (cold takeover!)
                for off in 0..pre_segments_per_part as i64 {
                    let req = FetchRequest::default()
                        .with_max_wait_ms(100)
                        .with_min_bytes(1)
                        .with_max_bytes(8192)
                        .with_topics(vec![
                            FetchTopic::default()
                                .with_topic(TopicName(StrBytes::from_static_str("handover")))
                                .with_partitions(vec![
                                    FetchPartition::default()
                                        .with_partition(pid)
                                        .with_fetch_offset(off)
                                        .with_partition_max_bytes(8192),
                                ]),
                        ]);
                    let hdr = RequestHeader::default()
                        .with_request_api_key(ApiKey::Fetch as i16)
                        .with_request_api_version(11)
                        .with_correlation_id(2);
                    let mut frame = BytesMut::new();
                    frame.put_i32(0);
                    hdr.encode(&mut frame, ApiKey::Fetch.request_header_version(11))
                        .unwrap();
                    req.encode(&mut frame, 11).unwrap();
                    let flen = (frame.len() - 4) as i32;
                    frame[0..4].copy_from_slice(&flen.to_be_bytes());
                    let t0 = Instant::now();
                    stream.write_all(&frame).await.unwrap();
                    stream.read_exact(&mut lbuf).await.unwrap();
                    let rlen = i32::from_be_bytes(lbuf) as usize;
                    rbuf.resize(rlen, 0);
                    stream.read_exact(&mut rbuf).await.unwrap();
                    let mut bytes = Bytes::copy_from_slice(&rbuf);
                    let _ = ResponseHeader::decode(&mut bytes, FetchResponse::header_version(11))
                        .unwrap();
                    let resp = FetchResponse::decode(&mut bytes, 11).unwrap();
                    assert_eq!(resp.responses[0].partitions[0].error_code, 0);
                    lats.push(t0.elapsed().as_micros() as u64);
                }
                lats
            }));
        }
    }

    let mut prod_lats = Vec::new();
    for h in prod_handles {
        prod_lats.extend(h.await?);
    }
    let mut fetch_lats = Vec::new();
    for h in fetch_handles {
        fetch_lats.extend(h.await?);
    }
    let elapsed = start.elapsed();
    server_task.abort();

    prod_lats.sort_unstable();
    fetch_lats.sort_unstable();
    let pct = |v: &[u64], p: f64| v[((v.len() - 1) as f64 * p) as usize] as f64 / 1000.0;
    let avg = |v: &[u64]| (v.iter().sum::<u64>() as f64 / v.len().max(1) as f64) / 1000.0;
    let s3_gets = chaos.total_get_ranges.load(Ordering::Relaxed);
    let amp = s3_gets as f64 / total_unique_segments.max(1) as f64;

    println!(
        "=== Live Autoscaling Cold-Takeover Handover Benchmark (rtt={s3_rtt_ms}ms + 0..{jitter_ms}ms, parts={partitions}, cgs={consumer_groups}, segs/part={pre_segments_per_part}) ==="
    );
    println!("elapsed={:.2}s", elapsed.as_secs_f64());
    println!(
        "PRODUCE latency ms (live during cold takeover): avg={:.2}  p50={:.2}  p99={:.2}  p99.9={:.2}",
        avg(&prod_lats),
        pct(&prod_lats, 0.50),
        pct(&prod_lats, 0.99),
        pct(&prod_lats, 0.999)
    );
    println!(
        "COLD FETCH latency ms ({} consumers): avg={:.2}  p50={:.2}  p99={:.2}",
        consumer_groups * partitions as usize,
        avg(&fetch_lats),
        pct(&fetch_lats, 0.50),
        pct(&fetch_lats, 0.99)
    );
    println!(
        "S3 GETs={s3_gets}, unique_segments={total_unique_segments}, GET_amplification={amp:.2}x"
    );

    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}
