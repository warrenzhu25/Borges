use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use borges_broker::{BorgesBroker, BrokerConfig};
use borges_lakehouse::LakehouseCompactor;
use borges_storage::{
    AckMode, ClusterMeta, HeartbeatTracker, MetaStore, NetworkRaftMetaStore, NodeId, RedbMetaStore,
    RedbRaftLogStore, RedbRaftStateMachine, StatelessClusterMetaStore, StorageManager,
    StreamsetConfig, TcpRaftNetworkFactory,
};
use borges_wal::{SyncPolicy, WalBackend, WalMode};
use clap::{Args, Parser, Subcommand, ValueEnum};
use object_store::aws::AmazonS3Builder;
use object_store::local::LocalFileSystem;
use tokio::net::TcpListener;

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
    Pwritev,
    Null,
}

impl From<CliWalMode> for WalMode {
    fn from(m: CliWalMode) -> Self {
        match m {
            CliWalMode::Auto => WalMode::Auto,
            CliWalMode::Pwritev => WalMode::Pwritev,
            CliWalMode::Null => WalMode::Null,
        }
    }
}

#[derive(Clone, Copy, ValueEnum)]
enum CliAckMode {
    /// Zero local WAL I/O: ACK only after S3 PUT + Raft/MetaStore commit (RPO=0, default with S3).
    S3,
    /// Local WAL sync ACK + async S3 upload (durability=local / acks=1 semantics, 1–5ms latency;
    /// single-node disk loss before S3 flush can lose unflushed tail).
    #[value(alias = "local")]
    Wal,
}

impl From<CliAckMode> for AckMode {
    fn from(m: CliAckMode) -> Self {
        match m {
            CliAckMode::S3 => AckMode::S3,
            CliAckMode::Wal => AckMode::Wal,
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
        /// Optional S3-compatible endpoint URL (e.g. `http://127.0.0.1:8333` for SeaweedFS/MinIO).
        /// Omit when targeting native AWS S3 with `--s3-bucket` + `--s3-region` (uses IRSA/IMDSv2/env creds).
        #[arg(long)]
        s3_endpoint: Option<String>,
        /// S3 bucket name. Passing `--s3-bucket` alone enables native AWS S3 (virtual-hosted style,
        /// standard AWS credential chain); passing `--s3-endpoint` defaults the bucket to `borges`.
        #[arg(long)]
        s3_bucket: Option<String>,
        /// S3 region (used with `--s3-bucket` or `--s3-endpoint`).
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
        /// Durability mode for Produce ACKs: `s3` (zero local WAL, ACK after S3 + Raft commit, RPO=0)
        /// or `wal` (ACK after local WAL sync + async S3 upload). Defaults to `s3` when object storage
        /// is configured, or `wal` in standalone local-disk mode.
        #[arg(long, value_enum)]
        ack: Option<CliAckMode>,
        /// Deprecated alias for `--ack s3`.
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
        /// Optional hedged S3 PUT delay in milliseconds (0 = disabled). When > 0, if the primary
        /// S3 PUT has not completed within this delay, a duplicate PUT is sent to the exact same
        /// immutable `.bst` key to cut P99 tail latency without creating orphan objects.
        #[arg(long, default_value_t = 0)]
        s3_hedge_put_ms: u64,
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
        /// Optional comma-separated topic-level Read/Write ACL rules (`user:topic_prefix:r|w|rw`).
        #[arg(long)]
        sasl_acls: Option<String>,
        /// Optional comma-separated consumer group ACL rules (`user:group_prefix`).
        #[arg(long)]
        sasl_group_acls: Option<String>,
        /// Maximum concurrent Kafka client TCP connections per broker (default 4096).
        #[arg(long, default_value_t = borges_broker::DEFAULT_MAX_CONNECTIONS)]
        max_connections: usize,
        /// Maximum Kafka request frame size in bytes (default 64 MiB).
        #[arg(long, default_value_t = borges_broker::DEFAULT_MAX_REQUEST_BYTES)]
        max_request_bytes: usize,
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
    /// Dedicated stateless background worker for one-way Lakehouse Parquet export,
    /// retention enforcement, and two-phase / orphan S3 Streamset GC
    /// (decouples heavy CPU/I/O background work completely off Raft Controller Leaders).
    #[command(visible_alias = "worker")]
    Compactor {
        #[command(flatten)]
        raft_tls: RaftTlsArgs,
        /// Comma-separated Raft Metadata Controller addresses (`host1:port1,host2:port2,...`).
        #[arg(long)]
        controller_addrs: String,
        /// Optional S3-compatible endpoint URL (e.g. `http://127.0.0.1:8333`).
        /// Omit when targeting native AWS S3 with `--s3-bucket` + `--s3-region` (uses IRSA/IMDSv2/env creds).
        #[arg(long)]
        s3_endpoint: Option<String>,
        /// Optional local object-store directory (alternative to `--s3-endpoint` / `--s3-bucket`).
        #[arg(long)]
        object_store_dir: Option<PathBuf>,
        /// S3 bucket name (passing `--s3-bucket` without `--s3-endpoint` enables native AWS S3).
        #[arg(long)]
        s3_bucket: Option<String>,
        #[arg(long, default_value = "us-east-1")]
        s3_region: String,
        /// S3 access key ID (prefer `AWS_ACCESS_KEY_ID` env / IAM role in production).
        #[arg(long)]
        s3_access_key: Option<String>,
        /// S3 secret access key (prefer `AWS_SECRET_ACCESS_KEY` env / IAM role in production).
        #[arg(long)]
        s3_secret_key: Option<String>,
        /// Shared-secret token authenticating internal Raft RPC traffic
        /// (prefer `BORGES_RAFT_TOKEN` env var in production).
        #[arg(long)]
        raft_token: Option<String>,
        /// Compaction & GC sweep interval in seconds (default 30s).
        #[arg(long, default_value_t = 30)]
        gc_interval_secs: u64,
        /// Grace window in seconds after segment pruning/deletion before physical S3 deletion.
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
        /// Run exactly one export + retention + GC sweep pass and exit (for CronJobs / smoke tests).
        #[arg(long, default_value_t = false)]
        once: bool,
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
            ack,
            sync_s3_acks,
            s3_sync_coalesce_ms,
            s3_sync_flush_bytes,
            s3_max_in_flight,
            s3_max_buffered_bytes,
            s3_hedge_put_ms,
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
            sasl_acls,
            sasl_group_acls,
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
            let adv_host = advertised_host.unwrap_or_else(|| listen.ip().to_string());
            let adv_port = advertised_port.unwrap_or(listen.port() as i32);

            let shared_store: Option<(Arc<dyn object_store::ObjectStore>, PathBuf)> = if s3_endpoint
                .is_some()
                || s3_bucket.is_some()
            {
                let bucket = s3_bucket.unwrap_or_else(|| "borges".to_string());
                // Start from standard AWS env/IMDSv2/IRSA credential chain; only apply explicit
                // CLI keys when provided (keeping dev defaults only for localhost custom endpoints).
                let mut builder = AmazonS3Builder::from_env()
                    .with_bucket_name(&bucket)
                    .with_region(&s3_region);
                let is_localhost_endpoint = s3_endpoint
                    .as_deref()
                    .is_some_and(|e| e.starts_with("http://127.0.0.1"));
                if let Some(ref endpoint) = s3_endpoint {
                    builder = builder
                        .with_endpoint(endpoint)
                        .with_allow_http(endpoint.starts_with("http://"))
                        .with_virtual_hosted_style_request(false);
                }
                if let Some(ak) = s3_access_key.as_deref() {
                    builder = builder.with_access_key_id(ak);
                } else if std::env::var("AWS_ACCESS_KEY_ID").is_err() && is_localhost_endpoint {
                    builder = builder.with_access_key_id("borges");
                }
                if let Some(sk) = s3_secret_key.as_deref() {
                    builder = builder.with_secret_access_key(sk);
                } else if std::env::var("AWS_SECRET_ACCESS_KEY").is_err() && is_localhost_endpoint {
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

            let effective_ack = match (ack, sync_s3_acks, shared_store.is_some()) {
                (Some(a), _, _) => AckMode::from(a),
                (None, true, _) => AckMode::S3,
                (None, false, true) => AckMode::S3,
                (None, false, false) => AckMode::Wal,
            };
            if effective_ack == AckMode::Wal {
                tracing::warn!(
                    durability = "local",
                    "running with --ack wal/local (acks=1 semantics): Produce ACKs after local WAL sync before S3 upload; single-node disk loss can lose unflushed tail (use --ack s3 for RPO=0)"
                );
            }
            // In `AckMode::S3` with shared object storage, skip local WAL completely
            // (zero local disk writes or recovery needed; broker is truly stateless).
            let (recovered_frames, wal) = if effective_ack == AckMode::S3 && shared_store.is_some()
            {
                tracing::info!("--ack s3 enabled: bypassing local WAL (zero local disk I/O)");
                (Vec::new(), WalBackend::open(&wal_path, WalMode::Null)?)
            } else {
                let frames = borges_wal::recover_all_shard_frames(&wal_path, wal_shards)?;
                let wal = WalBackend::open_with_options(
                    &wal_path,
                    wal_mode.into(),
                    sync_policy.into(),
                    wal_shards,
                )?;
                (frames, wal)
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
                        Arc::new(RedbMetaStore::open(meta_file)?)
                    };
                    if gc_interval_secs > 0 {
                        let compactor = Arc::new(LakehouseCompactor::new(
                            Arc::clone(&store),
                            Arc::clone(&meta),
                            2,
                        )?);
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
                            "in-process Lakehouse export + two-phase Streamset GC enabled (prefer standalone `worker` subcommand in production)"
                        );
                    }
                    let is_s3_ack = effective_ack == AckMode::S3;
                    let flush_interval = if is_s3_ack {
                        Duration::from_millis(s3_sync_coalesce_ms.max(25))
                    } else {
                        Duration::from_millis(250)
                    };
                    let mut streamset_cfg = StreamsetConfig::new(8 * 1024 * 1024, flush_interval);
                    streamset_cfg.sync_coalesce_window = Duration::from_millis(s3_sync_coalesce_ms);
                    streamset_cfg.sync_flush_bytes = s3_sync_flush_bytes;
                    streamset_cfg.max_in_flight = s3_max_in_flight;
                    streamset_cfg.max_buffered_bytes = s3_max_buffered_bytes;
                    streamset_cfg.hedge_put_after =
                        (s3_hedge_put_ms > 0).then(|| Duration::from_millis(s3_hedge_put_ms));
                    StorageManager::with_shared_storage_config(wal, store, meta, streamset_cfg)
                        .with_ack_mode(effective_ack)
                        .with_gc_grace(Duration::from_secs(gc_grace_secs))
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
                if let Some(ref acls) = sasl_acls {
                    auth = auth.with_topic_acls(acls)?;
                }
                if let Some(ref gacls) = sasl_group_acls {
                    auth = auth.with_group_acls(gacls)?;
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
            once,
        } => {
            let compactor_mtls = raft_tls.build()?;
            let raft_token = raft_token
                .or_else(|| std::env::var("BORGES_RAFT_TOKEN").ok())
                .unwrap_or_else(|| "borges-raft-dev-token".to_string());
            let store: Arc<dyn object_store::ObjectStore> = if s3_endpoint.is_some()
                || s3_bucket.is_some()
            {
                let bucket = s3_bucket.as_deref().unwrap_or("borges");
                let mut builder = AmazonS3Builder::from_env()
                    .with_bucket_name(bucket)
                    .with_region(&s3_region);
                if let Some(ref endpoint) = s3_endpoint {
                    builder = builder
                        .with_endpoint(endpoint)
                        .with_allow_http(endpoint.starts_with("http://"))
                        .with_virtual_hosted_style_request(false);
                }
                if let Some(ref key) = s3_access_key {
                    builder = builder.with_access_key_id(key);
                }
                if let Some(ref secret) = s3_secret_key {
                    builder = builder.with_secret_access_key(secret);
                }
                Arc::new(builder.build()?)
            } else if let Some(dir) = object_store_dir {
                std::fs::create_dir_all(&dir)?;
                Arc::new(LocalFileSystem::new_with_prefix(&dir)?)
            } else {
                anyhow::bail!(
                    "worker/compactor requires --s3-bucket, --s3-endpoint, or --object-store-dir"
                );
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
                once,
                "dedicated stateless Lakehouse Export, Retention & S3 GC worker started"
            );
            let run_pass = || async {
                if let Err(e) = stateless.refresh_state_async().await {
                    tracing::warn!(error = %e, "worker metadata refresh failed");
                    return;
                }
                let now_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| d.as_millis() as u64);
                let delete_after_ms = now_ms.saturating_add(gc_grace_secs.saturating_mul(1000));
                let meta_ret = Arc::clone(&meta);
                match tokio::task::spawn_blocking(move || {
                    meta_ret.enforce_retention(now_ms, delete_after_ms)
                })
                .await
                {
                    Ok(Ok(expired)) if expired > 0 => {
                        tracing::info!(expired_segments = expired, "retention expired segments");
                    }
                    Ok(Err(e)) => tracing::warn!(error = %e, "retention enforcement failed"),
                    _ => {}
                }
                if let Err(e) = compactor
                    .compact_and_gc_cycle(Duration::from_secs(gc_grace_secs), gc_dry_run)
                    .await
                {
                    tracing::warn!(error = %e, "worker export/GC pass failed");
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
            };
            if once {
                run_pass().await;
            } else {
                let mut ticker =
                    tokio::time::interval(Duration::from_secs(gc_interval_secs.max(1)));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    tokio::select! {
                        _ = ticker.tick() => {
                            run_pass().await;
                        }
                        _ = tokio::signal::ctrl_c() => {
                            tracing::info!("stateless worker shutting down cleanly");
                            break;
                        }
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
    }
    Ok(())
}
