#!/usr/bin/env bash
# Bare-metal steady-state benchmark harness comparing Borges (WAL-only, RF=1)
# vs Redpanda (single-node, RF=1) on identical pinned CPU cores, fixed duration,
# closed-loop saturation + open-loop constant arrival rate, and process isolation.
#
# For formal published comparisons, prefer OpenMessaging Benchmark (OMB) configs
# under `benchmarks/omb/`.
#
# Usage:
#   ./benchmarks/run_fair_steady_state.sh [--skip-build] [--borges-only]
#
# Environment overrides:
#   DATA_DIR="/tmp"            # Dedicated NVMe XFS mount recommended (tmpfs/overlay rejected)
#   BROKER_CPUS="0-3"          # Exact CPU cores pinned for each broker
#   CLIENT_CPUS="8-23"         # Isolated CPU cores for bench-kafka client
#   REDPANDA_DIR="/tmp/bench-native/redpanda"
#   WARMUP_SECS=15
#   DURATION_SECS=60
#   OPEN_LOOP_RATE=5000        # Target batches/s for open-loop latency test (0 = skip)

set -euo pipefail

SKIP_BUILD=0
BORGES_ONLY=0
for arg in "$@"; do
  case "$arg" in
    --skip-build) SKIP_BUILD=1 ;;
    --borges-only) BORGES_ONLY=1 ;;
    *) echo "Unknown arg: $arg" >&2; exit 2 ;;
  esac
done

DATA_DIR="${DATA_DIR:-/tmp}"
BROKER_CPUS="${BROKER_CPUS:-0-3}"
CLIENT_CPUS="${CLIENT_CPUS:-8-23}"
REDPANDA_DIR="${REDPANDA_DIR:-/tmp/bench-native/redpanda}"
WARMUP_SECS="${WARMUP_SECS:-15}"
DURATION_SECS="${DURATION_SECS:-60}"
OPEN_LOOP_RATE="${OPEN_LOOP_RATE:-5000}"
WAL_SHARDS="${WAL_SHARDS:-4}"
BIN="./target/release/borges-broker"
BENCH_BIN="./target/release/borges-bench"

BROKER_CORES="$(taskset -c "$BROKER_CPUS" nproc)"
FS_TYPE="$(findmnt -no FSTYPE -T "$DATA_DIR" 2>/dev/null || df -T "$DATA_DIR" | awk 'NR==2{print $2}')"
if [[ "$FS_TYPE" == "tmpfs" || "$FS_TYPE" == "overlay" ]]; then
  echo "ERROR: DATA_DIR=$DATA_DIR is on $FS_TYPE (must be a real block filesystem, XFS recommended)" >&2
  exit 1
fi

if [[ "$SKIP_BUILD" -eq 0 ]]; then
  echo "Building release binary (locked)..."
  cargo build --release --locked
fi

if [[ "$BORGES_ONLY" -eq 0 ]]; then
  if [[ ! -x "$REDPANDA_DIR/libexec/redpanda" || ! -x "$REDPANDA_DIR/lib/ld.so" ]]; then
    echo "ERROR: Redpanda binaries not found under $REDPANDA_DIR (pass --borges-only to skip)" >&2
    exit 1
  fi
fi

BPID=""
RPID=""
WORK_DIR="$(mktemp -d "$DATA_DIR/borges-bench-XXXXXX")"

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
  stop_proc "$RPID"; RPID=""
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
    if [[ -n "$(ss -lntH "sport = :$port")" ]]; then
      return 0
    fi
    sleep 0.2
  done
  echo "ERROR: timed out waiting for port :$port (pid=$pid). Log tail:" >&2
  tail -n 30 "$log" >&2 || true
  exit 1
}

assert_port_free() {
  local port="$1"
  if [[ -n "$(ss -lntH "sport = :$port")" ]]; then
    echo "ERROR: port :$port is already in use" >&2
    exit 1
  fi
}

print_proc_metrics() {
  local label="$1" pid="$2" dir="$3"
  local rss hwm wbytes du_sz
  rss="$(awk '/VmRSS/{print $2}' "/proc/$pid/status" 2>/dev/null || echo 0)"
  hwm="$(awk '/VmHWM/{print $2}' "/proc/$pid/status" 2>/dev/null || echo 0)"
  wbytes="$(awk '/^write_bytes:/{print $2}' "/proc/$pid/io" 2>/dev/null || echo 0)"
  du_sz="$(du -sh "$dir" 2>/dev/null | awk '{print $1}' || echo 0)"
  echo "$label: VmRSS=${rss}KiB VmHWM=${hwm}KiB disk_write_bytes=${wbytes} data_dir=${du_sz}"
}

echo "=== Environment Fingerprint ==="
echo "Git SHA: $(git rev-parse --short HEAD) (dirty=$(git status --porcelain | wc -l))"
VIRT_ENV="$(systemd-detect-virt 2>/dev/null || echo unknown)"
echo "Rustc:   $(rustc --version)"
echo "Kernel:  $(uname -sr) (virt=$VIRT_ENV)"
echo "FS:      DATA_DIR=$DATA_DIR fstype=$FS_TYPE"
echo "CPUs:    broker=$BROKER_CPUS ($BROKER_CORES logical CPUs) | client=$CLIENT_CPUS"
echo "Timing:  warmup=${WARMUP_SECS}s | steady=${DURATION_SECS}s | open_loop_rate=${OPEN_LOOP_RATE}/s"
echo "Note:    RF=1 single-node local-disk comparison; Borges retains 100% of data via local object-store tiering (--ack wal)."

run_borges_case() {
  local case_name="$1" topic="$2" parts="$3" payload="$4" rr_flag="$5"
  local dir="$WORK_DIR/borges-$case_name"
  local log="$WORK_DIR/borges-$case_name.log"
  mkdir -p "$dir/obj"
  assert_port_free 19092

  echo ""
  echo "=== BORGES [$case_name] (RF=1, --ack wal + 100% local object-store retention, taskset $BROKER_CPUS, shards=$WAL_SHARDS, DirectSync) ==="
  RUST_LOG=warn TOKIO_WORKER_THREADS="$BROKER_CORES" taskset -c "$BROKER_CPUS" "$BIN" serve \
    --listen 127.0.0.1:19092 --wal-path "$dir/broker.wal" --wal-shards "$WAL_SHARDS" --sync-policy direct-sync \
    --object-store-dir "$dir/obj" --ack wal \
    > "$log" 2>&1 &
  BPID=$!
  wait_port_ready 19092 "$BPID" "$log"
  print_proc_metrics "Borges[$case_name] idle" "$BPID" "$dir"

  echo "--- Warmup (${WARMUP_SECS}s) ---"
  taskset -c "$CLIENT_CPUS" "$BENCH_BIN" bench-kafka --addr 127.0.0.1:19092 --mode produce \
    --topic "$topic" --partitions "$parts" --clients 16 --in-flight 5 \
    --duration-secs "$WARMUP_SECS" --payload-bytes "$payload" $rr_flag
  echo "--- Closed-Loop Steady-State (${DURATION_SECS}s) ---"
  taskset -c "$CLIENT_CPUS" "$BENCH_BIN" bench-kafka --addr 127.0.0.1:19092 --mode produce \
    --topic "$topic" --partitions "$parts" --clients 16 --in-flight 5 \
    --duration-secs "$DURATION_SECS" --payload-bytes "$payload" $rr_flag
  if [[ "$OPEN_LOOP_RATE" -gt 0 ]]; then
    echo "--- Open-Loop Constant Rate (${OPEN_LOOP_RATE}/s, ${DURATION_SECS}s) ---"
    taskset -c "$CLIENT_CPUS" "$BENCH_BIN" bench-kafka --addr 127.0.0.1:19092 --mode produce \
      --topic "$topic" --partitions "$parts" --clients 16 --in-flight 5 \
      --duration-secs "$DURATION_SECS" --rate-per-sec "$OPEN_LOOP_RATE" --payload-bytes "$payload" $rr_flag
  fi
  echo "--- Fetch All Written Data ---"
  taskset -c "$CLIENT_CPUS" "$BENCH_BIN" bench-kafka --addr 127.0.0.1:19092 --mode fetch \
    --topic "$topic" --partitions "$parts" --clients 16
  print_proc_metrics "Borges[$case_name] end" "$BPID" "$dir"
  stop_proc "$BPID"; BPID=""
  rm -rf "$dir"
}

run_redpanda_case() {
  local case_name="$1" topic="$2" parts="$3" payload="$4" rr_flag="$5"
  local dir="$WORK_DIR/redpanda-$case_name"
  local log="$WORK_DIR/redpanda-$case_name.log"
  mkdir -p "$dir/data"
  assert_port_free 19093

  cat > "$dir/redpanda.yaml" <<EOF
redpanda:
  data_directory: $dir/data
  node_id: 0
  seed_servers: []
  rpc_server:
    address: 127.0.0.1
    port: 33145
  kafka_api:
    - address: 127.0.0.1
      port: 19093
  admin:
    - address: 127.0.0.1
      port: 19644
  developer_mode: true
EOF

  echo ""
  echo "=== REDPANDA [$case_name] (RF=1, --cpuset $BROKER_CPUS, Seastar reactor pinning + polling enabled, default durable) ==="
  "$REDPANDA_DIR/lib/ld.so" --library-path "$REDPANDA_DIR/lib" \
    "$REDPANDA_DIR/libexec/redpanda" \
    --redpanda-cfg "$dir/redpanda.yaml" \
    --cpuset "$BROKER_CPUS" --memory 4G --reserve-memory 0M \
    --default-log-level=warn > "$log" 2>&1 &
  RPID=$!
  wait_port_ready 19093 "$RPID" "$log"
  print_proc_metrics "Redpanda[$case_name] idle" "$RPID" "$dir"

  echo "--- Warmup (${WARMUP_SECS}s) ---"
  taskset -c "$CLIENT_CPUS" "$BENCH_BIN" bench-kafka --addr 127.0.0.1:19093 --mode produce \
    --topic "$topic" --partitions "$parts" --clients 16 --in-flight 5 \
    --duration-secs "$WARMUP_SECS" --payload-bytes "$payload" $rr_flag
  echo "--- Closed-Loop Steady-State (${DURATION_SECS}s) ---"
  taskset -c "$CLIENT_CPUS" "$BENCH_BIN" bench-kafka --addr 127.0.0.1:19093 --mode produce \
    --topic "$topic" --partitions "$parts" --clients 16 --in-flight 5 \
    --duration-secs "$DURATION_SECS" --payload-bytes "$payload" $rr_flag
  if [[ "$OPEN_LOOP_RATE" -gt 0 ]]; then
    echo "--- Open-Loop Constant Rate (${OPEN_LOOP_RATE}/s, ${DURATION_SECS}s) ---"
    taskset -c "$CLIENT_CPUS" "$BENCH_BIN" bench-kafka --addr 127.0.0.1:19093 --mode produce \
      --topic "$topic" --partitions "$parts" --clients 16 --in-flight 5 \
      --duration-secs "$DURATION_SECS" --rate-per-sec "$OPEN_LOOP_RATE" --payload-bytes "$payload" $rr_flag
  fi
  echo "--- Fetch All Written Data ---"
  taskset -c "$CLIENT_CPUS" "$BENCH_BIN" bench-kafka --addr 127.0.0.1:19093 --mode fetch \
    --topic "$topic" --partitions "$parts" --clients 16
  print_proc_metrics "Redpanda[$case_name] end" "$RPID" "$dir"
  stop_proc "$RPID"; RPID=""
  rm -rf "$dir"
}

run_borges_case "16p-4k" "w16" 16 4096 ""
run_borges_case "1000p-512b" "w1000" 1000 512 "--round-robin-partitions"

if [[ "$BORGES_ONLY" -eq 0 ]]; then
  run_redpanda_case "16p-4k" "w16" 16 4096 ""
  run_redpanda_case "1000p-512b" "w1000" 1000 512 "--round-robin-partitions"
fi
