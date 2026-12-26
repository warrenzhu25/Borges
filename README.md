# Borges

Cloud-native, Kafka-compatible streaming storage & Lakehouse engine in Rust (Apache 2.0).

## Architecture
- **Single async runtime (`Tokio`)**: 100% native compatibility with `kafka-protocol`, `object_store`, `arrow`/`parquet`, and `rayon` CPU-pool isolation.
- **Shared-nothing Partition Actors (`borges-storage`)**: Lock-free per-partition offset state & in-memory `TailCache`, backed by multi-partition `StreamsetFlusher` (coalescing multiple partitions into a single immutable object in `ObjectStore`) and `MetaStore` (`lease_epoch` fencing for zero-data-movement stateless broker failover).
- **Zero-copy `RecordBatch` v2 passthrough (`borges-proto`)**: Patches `baseOffset` in-place without decompression or CRC recomputation.
- **Pluggable `WalBackend` (`borges-wal`)**: Dedicated OS thread with 64 MiB `fallocate` preallocation + single-buffer depth-1 coalesced group commit via `pwrite` + `fdatasync` (used in `--ack wal` mode; bypassed entirely in `--ack s3` zero-local-disk mode), plus a `null` baseline.
- **Persistent Raft Metadata & Consumer Groups (`borges-storage`, `borges-broker`)**: 3-node `openraft` controller with `raft-log.redb` + snapshot-only `raft-sm.redb` (eliminating per-apply dual fsync), stateless data brokers with O(1) local metadata cache updates, Rendezvous consumer group routing, multi-member `JoinGroup` rebalance barrier, and `session_timeout_ms` member eviction.
- **Zero-ETL Lakehouse (`borges-lakehouse`)**: Dedicated `rayon` CPU-pool compactor encoding committed Streamsets into Zstd Parquet with Iceberg-style `TableSnapshot` (`committed_kafka_offsets` for Exactly-Once) and cold Kafka replay directly from Parquet after Streamset GC.

## Engineering Deep-Dive Series (`docs/`)
- [01 — 设计 Borges：如何让分区迁移不再搬运历史日志](docs/01_architecture_evolution.md)
- [02 — 一次压测如何漏掉了 64 MiB 后的性能断崖：Borges 与 Redpanda 的同机实验](docs/02_benchmark_story_and_redteam.md)
- [03 — 一条消息从网络到磁盘：Borges 如何一步步压低尾延迟](docs/03_performance_optimizations.md)
- [Architecture & Threading Model Design Notes](docs/architecture_design.md)

## Bare-Metal Pinned-4-Core Multi-Scenario Scorecard (Borges vs Redpanda v26.3.2)

Isolated per-scenario cold restarts, identical 4 logical CPUs (`taskset -c 0-3`), client isolated on `8-23`, single-node `RF=1`, `ext4` local disk, 5s warmup + 15s closed-loop steady-state + 15s open-loop (`5,000 batches/s`) + full Fetch ([benchmarks/run_fair_steady_state.sh](benchmarks/run_fair_steady_state.sh)):

| Scenario / Metric | **Borges** (`DirectSync` 4 shards + Ring Reuse + Coalesce + CRC32C) | **Redpanda v26.3.2** (`--smp 4` default durable) |
| :--- | :--- | :--- |
| **`16p-4k` Closed-Loop 15s Produce** | **25,725 batches/s (102.2 MiB/s)** · P50 **3.10 ms** · P99 **44.6 ms** | 14,833 batches/s (58.9 MiB/s) · P50 5.37 ms · P99 65.4 ms |
| **`16p-4k` Open-Loop `5,000/s` Produce** | **P50 2.95 ms** · P99 430 ms *(rotation tail — next target)* | P50 6.58 ms · **P99 118 ms** · **P99.9 163 ms** |
| **`16p-4k` Full Fetch** | **3,940.8 MiB/s** · P99 **7.19 ms** | 2,638.0 MiB/s · P99 19.4 ms |
| **`1,000p-512b` Closed-Loop 15s Produce** | **45,779 batches/s (25.5 MiB/s)** · P50 **1.66 ms** · P99 **23.5 ms** | 19,442 batches/s (10.8 MiB/s) · P50 4.22 ms · P99 40.5 ms |
| **`1,000p-512b` Open-Loop `5,000/s` Produce** | **P50 2.67 ms · P99 39.0 ms · P99.9 56.7 ms** | P50 3.01 ms · P99 81.7 ms · P99.9 107.3 ms |
| **`1,000p-512b` Full Fetch** | **3,421.0 MiB/s (6.15M batches/s)** | 1,986.0 MiB/s (3.57M batches/s) |
| **`1,000p-512b` Peak RAM (`VmHWM`) & Disk WAF** | **724 MiB** (996k cached) · **WAF 1.62×** | 1,507 MiB (468k cached) · WAF 8.19× |

## Performance Validation Results (16 Concurrent Kafka TCP Clients, 4 KiB Batches, `--release`)

| Configuration | Throughput | TCP Produce P50 | TCP Produce P99 | TCP Produce P99.9 |
| :--- | :--- | :--- | :--- | :--- |
| `wal=null` (pure TCP + Kafka proto + Actor) | **66,553 batches/s (264.5 MiB/s)** | **0.14 ms** | **1.25 ms** | 9.07 ms |
| `wal=pwrite` (depth-1 group commit + 64 MiB `fallocate`) | **3,061 batches/s (12.2 MiB/s)** | **4.00 ms** | 62.41 ms | 88.30 ms |
| `wal=null` (`64c × 512B` small-message fan-in) | **164,827 batches/s (91.6 MiB/s)** | **0.37 ms** | **0.73 ms** | **0.96 ms** |

Key validated conclusions:
1. **Tokio is not the bottleneck**: Pure TCP + Kafka protocol throughput (66.5k batches/s at 4 KiB, 164.8k batches/s at 512 B) is >20x faster than durable disk `fdatasync` (~4.0 ms P50).
2. **Coalesced group commit + `fallocate` outperforms `io_uring` complexity**: Dropping `io_uring` 4-depth & `.jumbo` lanes removed >600 LOC while improving `16p-4k` by **+2.1%** and `1,000p-512b` by **+12.6%**.
3. **Dedicated `rayon` CPU-pool isolation works**: Continuous background Zstd Parquet compaction adds **zero P99.9 degradation** to foreground Kafka TCP Produce.

## Quick Start
```bash
cargo test --workspace --all-features
cargo run --release -p borges-bench -- bench-tcp --wal-mode null
cargo run --release -p borges-bench -- bench-tcp --wal-mode pwritev --concurrent-compaction
cargo run --release -p borges-broker -- serve --listen 127.0.0.1:9092 --object-store-dir /tmp/borges-obj --ack s3
```
