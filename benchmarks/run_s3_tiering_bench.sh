#!/usr/bin/env bash
# End-to-end bare-metal 3-tier S3 (SeaweedFS) benchmark for Borges:
#   1. Starts native SeaweedFS S3 server on dedicated CPU cores (isolated from broker).
#   2. Runs Borges Broker #1 pinned to 4 cores (`taskset -c 0-3`) with DirectSync WAL
#      + real S3 Streamset tiering (`--s3-endpoint http://127.0.0.1:18333`).
#   3. Runs sustained 16p-4k Produce (closed-loop + open-loop 5,000/s) and measures
#      steady-state throughput, P50/P99/P99.9, VmHWM, and S3 flush impact.
#   4. Stops Broker #1 and starts a brand-new stateless Broker #2 (fresh empty WAL,
#      same S3 bucket + MetaStore) to measure:
#        - Cold S3 Fetch throughput (1st pass, reading byte-ranges from SeaweedFS S3)
#        - WarmSegmentCache Hit Fetch throughput (2nd pass, coalesced in-RAM warm tier)
#
# Usage:
#   ./benchmarks/run_s3_tiering_bench.sh [--skip-build]

set -euo pipefail

SKIP_BUILD=0
for arg in "$@"; do
  case "$arg" in
    --skip-build) SKIP_BUILD=1 ;;
    *) echo "Unknown arg: $arg" >&2; exit 2 ;;
  esac
done

DATA_DIR="${DATA_DIR:-/tmp}"
BROKER_CPUS="${BROKER_CPUS:-0-3}"
S3_CPUS="${S3_CPUS:-4-7}"
CLIENT_CPUS="${CLIENT_CPUS:-8-23}"
WEED_BIN="${WEED_BIN:-/tmp/bench-native/weed}"
WARMUP_SECS="${WARMUP_SECS:-5}"
DURATION_SECS="${DURATION_SECS:-15}"
BIN="./target/release/borges-broker"
BENCH_BIN="./target/release/borges-bench"

if [[ ! -x "$WEED_BIN" ]]; then
  echo "ERROR: SeaweedFS binary not found at $WEED_BIN" >&2
  exit 1
fi

if [[ "$SKIP_BUILD" -eq 0 ]]; then
  cargo build --release --bin borges-broker --bin borges-bench
fi

WORK_DIR="$(mktemp -d "$DATA_DIR/borges-s3-bench-XXXXXX")"
WPID=""
BPID=""

stop_proc() {
  local pid="$1"
  if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
    kill -TERM "$pid" 2>/dev/null || true
    for _ in $(seq 1 30); do
      kill -0 "$pid" 2>/dev/null || break
      sleep 0.1
    done
    kill -KILL "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  fi
}

cleanup() {
  stop_proc "$BPID"; BPID=""
  stop_proc "$WPID"; WPID=""
  rm -rf "$WORK_DIR"
}
trap cleanup EXIT INT TERM

wait_port_ready() {
  local port="$1" pid="$2" log="$3"
  for _ in $(seq 1 150); do
    if ! kill -0 "$pid" 2>/dev/null; then
      echo "ERROR: process $pid exited prematurely! Log tail:" >&2
      tail -n 30 "$log" >&2 || true
      exit 1
    fi
    if ss -ltn "sport = :$port" 2>/dev/null | grep -q ":$port"; then
      return 0
    fi
    sleep 0.1
  done
  echo "ERROR: timed out waiting for port $port" >&2
  tail -n 30 "$log" >&2 || true
  exit 1
}

echo "=== Local SeaweedFS Loopback S3-Compatible Benchmark (NOT cloud AWS S3) ==="
FS_TYPE="$(findmnt -no FSTYPE -T "$DATA_DIR" 2>/dev/null || df -T "$DATA_DIR" | awk 'NR==2{print $2}')"
if [[ "$FS_TYPE" == "tmpfs" || "$FS_TYPE" == "overlay" ]]; then
  echo "ERROR: DATA_DIR=$DATA_DIR is on $FS_TYPE (must be a real block filesystem)" >&2
  exit 1
fi
echo "Git SHA: $(git rev-parse --short HEAD 2>/dev/null || echo unknown) | FS=$FS_TYPE"
echo "CPUs:    broker=$BROKER_CPUS | seaweedfs=$S3_CPUS | client=$CLIENT_CPUS"
echo "Timing:  warmup=${WARMUP_SECS}s | steady=${DURATION_SECS}s"
echo

mkdir -p "$WORK_DIR/weed" "$WORK_DIR/b1" "$WORK_DIR/b2"

echo "--- Starting SeaweedFS S3 on 127.0.0.1:18333 ---"
taskset -c "$S3_CPUS" "$WEED_BIN" server \
  -dir="$WORK_DIR/weed" \
  -ip=127.0.0.1 \
  -master.port=19333 \
  -volume.port=18080 \
  -filer -filer.port=18888 \
  -s3 -s3.port=18333 \
  -s3.autoCreateBucket \
  -s3.allowEmptyFolder \
  >"$WORK_DIR/weed.log" 2>&1 &
WPID=$!
wait_port_ready 18333 "$WPID" "$WORK_DIR/weed.log"
# Ensure bucket exists via S3 PUT /borges (idempotent)
curl -fsS -X PUT http://127.0.0.1:18333/borges >/dev/null 2>&1 || true

echo "--- Starting Borges Broker #1 (DirectSync WAL + S3 Streamset Tiering) ---"
taskset -c "$BROKER_CPUS" "$BIN" serve \
  --listen 127.0.0.1:19092 \
  --wal-path "$WORK_DIR/b1/broker.wal" \
  --wal-mode auto \
  --sync-policy direct-sync \
  --wal-shards 4 \
  --s3-endpoint http://127.0.0.1:18333 \
  --s3-bucket borges \
  --ack wal \
  --meta-path "$WORK_DIR/meta.redb" \
  >"$WORK_DIR/b1.log" 2>&1 &
BPID=$!
wait_port_ready 19092 "$BPID" "$WORK_DIR/b1.log"

echo "--- Phase 1: Warmup (${WARMUP_SECS}s, 16p-4k) ---"
taskset -c "$CLIENT_CPUS" "$BENCH_BIN" bench-kafka \
  --addr 127.0.0.1:19092 --mode produce --topic s3t --partitions 16 \
  --clients 16 --in-flight 5 --duration-secs "$WARMUP_SECS" --payload-bytes 4096

echo "--- Phase 2: S3-Tiered Closed-Loop Steady-State (${DURATION_SECS}s, 16p-4k) ---"
taskset -c "$CLIENT_CPUS" "$BENCH_BIN" bench-kafka \
  --addr 127.0.0.1:19092 --mode produce --topic s3t --partitions 16 \
  --clients 16 --in-flight 5 --duration-secs "$DURATION_SECS" --payload-bytes 4096

echo "--- Phase 3: S3-Tiered Open-Loop 5,000/s (${DURATION_SECS}s, 16p-4k) ---"
taskset -c "$CLIENT_CPUS" "$BENCH_BIN" bench-kafka \
  --addr 127.0.0.1:19092 --mode produce --topic s3t --partitions 16 \
  --clients 16 --in-flight 5 --duration-secs "$DURATION_SECS" --payload-bytes 4096 \
  --rate-per-sec 5000

echo -n "Broker #1 end memory: "
awk '/VmRSS|VmHWM/{printf "%s=%s%s ", $1, $2, $3}' "/proc/$BPID/status"
echo

# Give StreamsetFlusher 1s to finish final in-flight S3 upload, then hard-kill (SIGKILL) Broker #1.
sleep 1
kill -9 "$BPID" 2>/dev/null || true
wait "$BPID" 2>/dev/null || true
BPID=""

echo
echo "--- Phase 4: Fresh-WAL Broker #2 Takeover after SIGKILL (empty local WAL, shared S3 + MetaStore) ---"
taskset -c "$BROKER_CPUS" "$BIN" serve \
  --listen 127.0.0.1:19092 \
  --wal-path "$WORK_DIR/b2/broker.wal" \
  --wal-mode auto \
  --sync-policy direct-sync \
  --wal-shards 4 \
  --s3-endpoint http://127.0.0.1:18333 \
  --s3-bucket borges \
  --ack wal \
  --meta-path "$WORK_DIR/meta.redb" \
  >"$WORK_DIR/b2.log" 2>&1 &
BPID=$!
wait_port_ready 19092 "$BPID" "$WORK_DIR/b2.log"

echo "--- Pass 1: Cold S3 Fetch (0% WarmSegmentCache) ---"
taskset -c "$CLIENT_CPUS" "$BENCH_BIN" bench-kafka \
  --addr 127.0.0.1:19092 --mode fetch --topic s3t --partitions 16 --clients 16

echo "--- Pass 2: WarmSegmentCache Fetch (in-RAM warm tier) ---"
taskset -c "$CLIENT_CPUS" "$BENCH_BIN" bench-kafka \
  --addr 127.0.0.1:19092 --mode fetch --topic s3t --partitions 16 --clients 16

echo -n "Broker #2 end memory: "
awk '/VmRSS|VmHWM/{printf "%s=%s%s ", $1, $2, $3}' "/proc/$BPID/status"
echo
