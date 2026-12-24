use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use borges_broker::{BorgesBroker, BrokerConfig};
use borges_lakehouse::LakehouseCompactor;
use borges_proto::build_single_record_batch;
use borges_storage::{FileMetaStore, MetaStore, StorageManager};
use borges_wal::{WalBackend, WalMode};
use bytes::{BufMut, Bytes, BytesMut};
use clap::{Parser, Subcommand, ValueEnum};
use kafka_protocol::messages::{
    ApiKey, ProduceRequest, ProduceResponse, RequestHeader, ResponseHeader, TopicName,
    produce_request::{PartitionProduceData, TopicProduceData},
};
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, StrBytes};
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

#[derive(Subcommand)]
enum Command {
    /// Start the Kafka-compatible Borges broker.
    Serve {
        #[arg(long, default_value = "127.0.0.1:9092")]
        listen: SocketAddr,
        #[arg(long, default_value = "/tmp/borges/broker.wal")]
        wal_path: PathBuf,
        #[arg(long, value_enum, default_value = "auto")]
        wal_mode: CliWalMode,
        /// Optional shared object-store directory for multi-partition Streamset tiering.
        #[arg(long)]
        object_store_dir: Option<PathBuf>,
        /// Optional shared metadata JSON path (used together with `--object-store-dir`).
        #[arg(long)]
        meta_path: Option<PathBuf>,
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
}

#[tokio::main]
async fn main() -> Result<()> {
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
            wal_path,
            wal_mode,
            object_store_dir,
            meta_path,
        } => {
            let wal = WalBackend::open(&wal_path, wal_mode.into())?;
            let storage = match object_store_dir {
                Some(dir) => {
                    std::fs::create_dir_all(&dir)?;
                    let store = Arc::new(LocalFileSystem::new_with_prefix(&dir)?);
                    let meta_file = meta_path.unwrap_or_else(|| dir.join("meta.json"));
                    let meta: Arc<dyn MetaStore> = Arc::new(FileMetaStore::open(meta_file)?);
                    let compactor = Arc::new(LakehouseCompactor::new(
                        Arc::clone(&store) as Arc<dyn object_store::ObjectStore>,
                        Arc::clone(&meta),
                        2,
                    )?);
                    StorageManager::with_shared_storage(
                        wal,
                        store,
                        meta,
                        8 * 1024 * 1024,
                        Duration::from_millis(250),
                    )
                    .with_cold_reader(compactor)
                }
                None => StorageManager::new(wal),
            };
            let listener = TcpListener::bind(listen).await?;
            let broker = BorgesBroker::new(
                BrokerConfig {
                    listen_addr: listen,
                    advertised_host: listen.ip().to_string(),
                    advertised_port: listen.port() as i32,
                },
                storage,
            );
            broker.serve(listener).await?;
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
