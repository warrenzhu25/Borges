#!/usr/bin/env bash
# Unified, reproducible, Red-Team-audited bare-metal steady-state benchmark harness
# comparing Borges vs Redpanda on identical pinned CPU cores and strict O_DIRECT durability.
#
# Usage:
#   ./benchmarks/run_fair_steady_state.sh
#
# Environment overrides:
#   BROKER_CPUS="0-3"          # Exact CPU cores pinned for each broker
#   CLIENT_CPUS="8-23"         # Isolated CPU cores for bench-kafka client
#   REDPANDA_DIR="/tmp/bench-native/redpanda"
#   WARMUP_16P_PER_CLIENT=125  # 2,000 warmup batches
#   STEADY_16P_PER_CLIENT=5000 # 80,000 steady-state batches (~320 MiB)
#   STEADY_1000P_PER_CLIENT=4000 # 64,000 steady-state batches across 1,000 partitions

set -euo pipefail

BROKER_CPUS="${BROKER_CPUS:-0-3}"
CLIENT_CPUS="${CLIENT_CPUS:-8-23}"
REDPANDA_DIR="${REDPANDA_DIR:-/tmp/bench-native/redpanda}"
WARMUP_16P_PER_CLIENT="${WARMUP_16P_PER_CLIENT:-125}"
STEADY_16P_PER_CLIENT="${STEADY_16P_PER_CLIENT:-5000}"
STEADY_1000P_PER_CLIENT="${STEADY_1000P_PER_CLIENT:-4000}"
BIN="./target/release/borges-broker"

if [[ ! -x "$BIN" ]]; then
  echo "Building release binary..."
  cargo build --release
fi

echo "=== Host & Filesystem Baseline ==="
uname -sr
df -T /tmp | tail -n 1
echo "Broker CPUs: $BROKER_CPUS | Client CPUs: $CLIENT_CPUS"

echo ""
echo "================ 1. BORGES (Bare-Metal, taskset $BROKER_CPUS, DirectSync O_DIRECT|O_DSYNC + Rolling 64 MiB Pool + CRC32C) ================"
rm -rf /tmp/fair-borges && mkdir -p /tmp/fair-borges
TOKIO_WORKER_THREADS=4 taskset -c "$BROKER_CPUS" "$BIN" serve \
  --listen 127.0.0.1:19092 --wal-path /tmp/fair-borges/broker.wal --wal-shards 1 --sync-policy direct-sync \
  > /tmp/fair-borges.log 2>&1 &
BPID=$!
trap 'kill $BPID ${RPID:-} 2>/dev/null || true; rm -rf /tmp/fair-borges /tmp/fair-redpanda' EXIT
for _ in $(seq 1 100); do ss -lnt | grep -q ':19092 ' && break; sleep 0.2; done
echo "Borges idle RSS_KiB=$(awk '/VmRSS/{print $2}' /proc/$BPID/status)"

taskset -c "$CLIENT_CPUS" "$BIN" bench-kafka --addr 127.0.0.1:19092 --mode produce --topic w16 --partitions 16 --clients 16 --in-flight 5 --batches-per-client "$WARMUP_16P_PER_CLIENT" --payload-bytes 4096 >/dev/null
echo "--- Steady-State 16p Durable ---"
taskset -c "$CLIENT_CPUS" "$BIN" bench-kafka --addr 127.0.0.1:19092 --mode produce --topic w16 --partitions 16 --clients 16 --in-flight 5 --batches-per-client "$STEADY_16P_PER_CLIENT" --payload-bytes 4096
echo "Borges after-16p RSS_KiB=$(awk '/VmRSS/{print $2}' /proc/$BPID/status)"

taskset -c "$CLIENT_CPUS" "$BIN" bench-kafka --addr 127.0.0.1:19092 --mode produce --topic w1000 --partitions 1000 --clients 16 --in-flight 5 --batches-per-client 250 --payload-bytes 512 --round-robin-partitions >/dev/null
echo "--- Steady-State 1000p Fan-Out Durable ---"
taskset -c "$CLIENT_CPUS" "$BIN" bench-kafka --addr 127.0.0.1:19092 --mode produce --topic w1000 --partitions 1000 --clients 16 --in-flight 5 --batches-per-client "$STEADY_1000P_PER_CLIENT" --payload-bytes 512 --round-robin-partitions
echo "Borges after-1000p RSS_KiB=$(awk '/VmRSS/{print $2}' /proc/$BPID/status)"
kill "$BPID" 2>/dev/null || true; wait "$BPID" 2>/dev/null || true; rm -rf /tmp/fair-borges

if [[ -x "$REDPANDA_DIR/libexec/redpanda" ]]; then
  echo ""
  echo "================ 2. REDPANDA (Bare-Metal, taskset $BROKER_CPUS, --smp 4, O_DIRECT Durable) ================"
  rm -rf /tmp/fair-redpanda && mkdir -p /tmp/fair-redpanda/data
  cat > /tmp/fair-redpanda/redpanda.yaml <<'EOF'
redpanda:
  data_directory: /tmp/fair-redpanda/data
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
  taskset -c "$BROKER_CPUS" "$REDPANDA_DIR/lib/ld.so" --library-path "$REDPANDA_DIR/lib" \
    "$REDPANDA_DIR/libexec/redpanda" \
    --redpanda-cfg /tmp/fair-redpanda/redpanda.yaml \
    --smp 4 --memory 4G --overprovisioned --reserve-memory 0M \
    --default-log-level=error > /tmp/fair-redpanda.log 2>&1 &
  RPID=$!
  for _ in $(seq 1 100); do ss -lnt | grep -q ':19093 ' && break; sleep 0.2; done
  sleep 1
  echo "Redpanda idle RSS_KiB=$(awk '/VmRSS/{print $2}' /proc/$RPID/status)"

  taskset -c "$CLIENT_CPUS" "$BIN" bench-kafka --addr 127.0.0.1:19093 --mode produce --topic w16 --partitions 16 --clients 16 --in-flight 5 --batches-per-client "$WARMUP_16P_PER_CLIENT" --payload-bytes 4096 --create-wait-ms 500 >/dev/null
  echo "--- Steady-State 16p Durable ---"
  taskset -c "$CLIENT_CPUS" "$BIN" bench-kafka --addr 127.0.0.1:19093 --mode produce --topic w16 --partitions 16 --clients 16 --in-flight 5 --batches-per-client "$STEADY_16P_PER_CLIENT" --payload-bytes 4096
  echo "Redpanda after-16p RSS_KiB=$(awk '/VmRSS/{print $2}' /proc/$RPID/status)"

  taskset -c "$CLIENT_CPUS" "$BIN" bench-kafka --addr 127.0.0.1:19093 --mode produce --topic w1000 --partitions 1000 --clients 16 --in-flight 5 --batches-per-client 250 --payload-bytes 512 --round-robin-partitions --create-wait-ms 3000 >/dev/null
  echo "--- Steady-State 1000p Fan-Out Durable ---"
  taskset -c "$CLIENT_CPUS" "$BIN" bench-kafka --addr 127.0.0.1:19093 --mode produce --topic w1000 --partitions 1000 --clients 16 --in-flight 5 --batches-per-client "$STEADY_1000P_PER_CLIENT" --payload-bytes 512 --round-robin-partitions
  echo "Redpanda after-1000p RSS_KiB=$(awk '/VmRSS/{print $2}' /proc/$RPID/status)"
  kill "$RPID" 2>/dev/null || true; wait "$RPID" 2>/dev/null || true; rm -rf /tmp/fair-redpanda
fi
