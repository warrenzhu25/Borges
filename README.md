# Borges

Cloud-native, Kafka-compatible streaming storage & Lakehouse engine in Rust (Apache 2.0).

## Architecture
- **Single async runtime (`Tokio`)**: 100% native compatibility with `kafka-protocol`, `object_store`, `arrow`/`parquet`, and `rayon` CPU-pool isolation.
- **Shared-nothing Partition Actors (`borges-storage`)**: Lock-free per-partition offset state & in-memory `TailCache`, backed by multi-partition `StreamsetFlusher` (coalescing multiple partitions into a single immutable object in `ObjectStore`) and `MetaStore` (`lease_epoch` fencing for zero-data-movement stateless broker failover).
- **Zero-copy `RecordBatch` v2 passthrough (`borges-proto`)**: Patches `baseOffset` in-place without decompression or CRC recomputation.
- **Pluggable `WalBackend` (`borges-wal`)**: Dedicated OS thread with 64 MiB `fallocate` preallocation + single-buffer coalesced group commit via `io-uring` (`IO_LINK` Write + `FSYNC_DATASYNC`), auto-falling back to `pwritev` + `fdatasync` on restricted kernels/containers, plus a `null` baseline.
- **Zero-ETL Lakehouse (`borges-lakehouse`)**: Dedicated `rayon` CPU-pool compactor encoding committed Streamsets into Zstd Parquet with Iceberg-style `TableSnapshot` (`committed_kafka_offsets` for Exactly-Once) and cold Kafka replay directly from Parquet after Streamset GC.

## Engineering Deep-Dive Series (`docs/`)
- [01 — 设计 Borges：如何让分区迁移不再搬运历史日志](docs/01_architecture_evolution.md)
- [02 — 一次压测如何漏掉了 64 MiB 后的性能断崖：Borges 与 Redpanda 的同机实验](docs/02_benchmark_story_and_redteam.md)
- [03 — 一条消息从网络到磁盘：Borges 如何一步步压低尾延迟](docs/03_performance_optimizations.md)
- [Architecture & Threading Model Design Notes](docs/architecture_design.md)

## Bare-Metal Pinned-4-Core Comparison (Borges vs Redpanda v26.3.2)

Both engines pinned to identical 4 logical CPUs (`taskset -c 0-3`), client isolated on `8-23`, single-node `RF=1`, `ext4` local disk, Borges `WAL-only` (`DirectSync` `O_DIRECT|O_DSYNC` + Rolling 64 MiB Pool + hardware CRC32C) vs Redpanda v26.3.2 (`--smp 4 --memory 4G --overprovisioned` default durable). See [docs/02_benchmark_story_and_redteam.md](docs/02_benchmark_story_and_redteam.md) for full methodology, caveats, and upcoming OpenMessaging Benchmark (OMB) migration.

| Metric | **Borges** (`DirectSync` + Rolling 64 MiB Pool + CRC32C) | **Redpanda v26.3.2** (`--smp 4` default durable) |
| :--- | :--- | :--- |
| Idle RSS | **9.9 MiB** | 370.8 MiB |
| **16p → 1,000p RSS Delta (ΔRSS, +984 partitions)** | **+14.0 MiB** (~14.6 KiB/part) | +847.8 MiB (~882 KiB/part) |
| **1,000p Fan-Out Durable** (64k × 512 B, 1.4–3.2s) | **45,179 batches/s (25.1 MiB/s)** · P50 **1.73 ms** · P99 **21.2 ms** | 20,334 batches/s (11.3 MiB/s) · P50 3.78 ms · P99 44.5 ms |
| **16p Durable** (80k × 4 KiB = 312.5 MiB, 5.7–11.4s) | 7,044 batches/s (28.0 MiB/s) · P50 11.8 ms *(ring reuse next)* | **14,042 batches/s (55.8 MiB/s)** · P50 **6.0 ms** |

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
