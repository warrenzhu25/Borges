# Borges

Cloud-native, Kafka-compatible streaming storage engine in Rust (Apache 2.0).

## Architecture (Option A Validation PoC)
- **Single async runtime (`Tokio`)**: 100% native compatibility with `kafka-protocol`, `object_store`, `arrow`/`parquet`, `iceberg-rust`, `datafusion`, and `openraft`.
- **Shared-nothing Partition Actors**: Each partition owns its offset state and in-memory tail cache without locks.
- **Zero-copy `RecordBatch` v2 passthrough**: Patches `baseOffset` in-place without decompression or CRC recomputation.
- **Pluggable `WalBackend`**: Dedicated OS thread running `io-uring` group commit on Linux (auto-fallback to `pwritev` + `fdatasync` on unsupported kernels/containers), plus `NullWal` baseline.

## Quick Start
```bash
cargo test
cargo run --release -- bench-wal --wal-mode null
cargo run --release -- bench-wal --wal-mode pwritev
cargo run --release -- bench-wal --wal-mode io-uring
cargo run --release -- serve --listen 127.0.0.1:9092
```
