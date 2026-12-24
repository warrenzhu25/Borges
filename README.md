# Borges

Cloud-native, Kafka-compatible streaming storage & Lakehouse engine in Rust (Apache 2.0).

## Architecture
- **Single async runtime (`Tokio`)**: 100% native compatibility with `kafka-protocol`, `object_store`, `arrow`/`parquet`, and `rayon` CPU-pool isolation.
- **Shared-nothing Partition Actors (`borges-storage`)**: Lock-free per-partition offset state & in-memory `TailCache`, backed by multi-partition `StreamsetFlusher` (coalescing multiple partitions into a single immutable object in `ObjectStore`) and `MetaStore` (`lease_epoch` fencing for zero-data-movement stateless broker failover).
- **Zero-copy `RecordBatch` v2 passthrough (`borges-proto`)**: Patches `baseOffset` in-place without decompression or CRC recomputation.
- **Pluggable `WalBackend` (`borges-wal`)**: Dedicated OS thread with 64 MiB `fallocate` preallocation + single-buffer coalesced group commit via `io-uring` (`IO_LINK` Write + `FSYNC_DATASYNC`), auto-falling back to `pwritev` + `fdatasync` on restricted kernels/containers, plus a `null` baseline.
- **Zero-ETL Lakehouse (`borges-lakehouse`)**: Dedicated `rayon` CPU-pool compactor encoding committed Streamsets into Zstd Parquet with Iceberg-style `TableSnapshot` (`committed_kafka_offsets` for Exactly-Once) and cold Kafka replay directly from Parquet after Streamset GC.

## Engineering Deep-Dive Series (`docs/`)
- [01 — Architecture Evolution & Stateless Elastic Scaling](docs/01_architecture_evolution.md)
- [02 — Benchmark Story & Tri-Family Red-Team Audit (Borges vs Redpanda v26.3.2)](docs/02_benchmark_story_and_redteam.md)
- [03 — End-to-End Performance Optimization Playbook](docs/03_performance_optimizations.md)
- [Architecture & Threading Model Design Notes](docs/architecture_design.md)

## Audited Pinned-4-Core Steady-State Bare-Metal Comparison (Borges vs Redpanda v26.3.2)

Both engines pinned to identical 4 cores (`taskset -c 0-3`), client isolated on `8-23`, strict `O_DIRECT` durability, warmup + sustained 80,000 batches (~320 MiB) on 16p and 64,000 batches on 1,000p (see [docs/02_benchmark_story_and_redteam.md](docs/02_benchmark_story_and_redteam.md) for full Red-Team audit):

| Metric | **Borges** (`DirectSync` + Rolling 64 MiB Pool + CRC32C, 4 cores) | **Redpanda v26.3.2** (`--smp 4` `O_DIRECT`, 4 cores) |
| :--- | :--- | :--- |
| Idle RSS | **9.9 MiB** | 370.8 MiB |
| **Per-1,000-Partition Marginal ΔRSS** (`16p → 1,000p`) | **+14.0 MiB** (~14 KiB/part) | +847.8 MiB (~868 KiB/part) — **50×+ higher** |
| **1,000p Steady-State Durable** (64k batches) | **45,179 batches/s (25.1 MiB/s)** · P50 **1.73 ms** · P99 **21.2 ms** | 20,334 batches/s (11.3 MiB/s) · P50 3.78 ms · P99 44.5 ms |
| 16p Steady-State Durable (320 MiB) | 28.0 MiB/s *(+4.75× via Rolling Pool; 2× bg zeroing WA vs ring reuse)* | **55.8 MiB/s** · P50 6.0 ms |

## Head-to-Head Competitor Benchmark (Same Machine, Identical `bench-kafka` Client)

Workload: `16` concurrent TCP clients, `16` partitions, `in_flight = 5` (pipelined), `4 KiB` high-entropy random payloads (`4,167 B` Kafka `RecordBatch v2` wire size), `24,000` batches (~96 MiB) on a 64-core Linux host (`--release`).

| Broker / Mode | Throughput (batches/s) | Throughput (MiB/s) | P50 | P99 | P99.9 | Resident Memory |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **Borges** (`os-buffered`, 4 WAL shards) | **99,779** | **396.5 MiB/s** | **0.97 ms** | **2.48 ms** | **3.45 ms** | **123.2 MiB** |
| **Redpanda** (Docker `latest`, `--smp 4 --memory 2G --overprovisioned`) | 74,652 | 296.7 MiB/s | 0.99 ms | 3.26 ms | 5.03 ms | 296.0 MiB |
| **Apache Kafka** (Docker `apache/kafka:latest`, KRaft) | 15,773 | 62.7 MiB/s | 3.64 ms | 46.93 ms | 89.10 ms | 679.5 MiB |
| **Borges** (`every-batch` strict `fdatasync`, 1 WAL shard) | 2,835 | 11.3 MiB/s | 30.26 ms | 244.1 ms | 260.3 ms | 51.0 MiB |

> **Fairness note**: Both Redpanda (default OS page-cache + Raft STM) and Apache Kafka (default `flush.messages=MAX`, KRaft) run single-node consensus/replication state machines in Docker on the same host, whereas Borges here runs single-node local WAL without Raft replication yet. Under `every-batch` strict `fdatasync`, throughput is bounded by the physical disk's raw `fdatasync` ceiling (~11.3 MiB/s); with 80 in-flight requests (`16 × 5`), Little's Law gives `80 / 2835 ≈ 28 ms` P50, and 1 WAL shard outperforms 4 shards (+10.3%) by avoiding cross-file `fdatasync` barrier contention on a single disk.

## Early Performance Validation Results (16 Concurrent Kafka TCP Clients, 4 KiB Batches, `--release`)

| Configuration | Throughput | TCP Produce P50 | TCP Produce P99 | TCP Produce P99.9 |
| :--- | :--- | :--- | :--- | :--- |
| `wal=null` (pure TCP + Kafka proto + Actor) | 63,945 batches/s (254.1 MiB/s) | 0.15 ms | 1.45 ms | 6.48 ms |
| `wal=pwritev` (coalesced + 64 MiB `fallocate`) | 2,918 batches/s (11.6 MiB/s) | 4.15 ms | 59.95 ms | 82.70 ms |
| `wal=io_uring` (coalesced + 64 MiB `fallocate`) | 2,760 batches/s (11.0 MiB/s) | 4.46 ms | 69.04 ms | 111.58 ms |
| `wal=io_uring` + **concurrent `rayon` Parquet compaction** | 2,677 batches/s (10.6 MiB/s) | 4.58 ms | 75.63 ms | 100.68 ms |

Key validated conclusions:
1. **Tokio is not the bottleneck**: Pure TCP + Kafka protocol throughput (64k batches/s, 154 µs P50) is >20x faster than durable disk `fdatasync` (~4.2 ms P50).
2. **Coalesced group commit + `fallocate` matters more than `io_uring` vs `pwritev`**: Eliminating per-request `IO_LINK` serialization and ext4 metadata journal flushes cut P99.9 by **2.7x** (224 ms → 83 ms) and increased throughput by **+23%–38%**.
3. **Dedicated `rayon` CPU-pool isolation works**: Continuous background Zstd Parquet compaction adds **zero P99.9 degradation** to foreground Kafka TCP Produce.

## Quick Start
```bash
cargo test
cargo run --release -- bench-tcp --wal-mode null
cargo run --release -- bench-tcp --wal-mode io-uring --concurrent-compaction
cargo run --release -- serve --listen 127.0.0.1:9092 --object-store-dir /tmp/borges-obj
```
