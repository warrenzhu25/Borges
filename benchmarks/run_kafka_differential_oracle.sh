#!/usr/bin/env bash
# Boots a real Apache Kafka 4.x KRaft broker alongside a Borges broker and runs the
# stateful raw-wire Differential Oracle (`borges-bench diff-kafka`) comparing both side-by-side.

set -euo pipefail

KAFKA_DIR="${KAFKA_DIR:-/tmp/bench-native/kafka}"
KAFKA_BIN="${KAFKA_BIN:-$KAFKA_DIR/bin}"
BROKER_BIN="${BROKER_BIN:-./target/release/borges-broker}"
BENCH_BIN="${BENCH_BIN:-./target/release/borges-bench}"
WORK="$(mktemp -d /tmp/borges-diff-oracle-XXXXXX)"
KPID=""
BPID=""

cleanup() {
  [[ -n "$BPID" ]] && kill -9 "$BPID" 2>/dev/null || true
  [[ -n "$KPID" ]] && kill -9 "$KPID" 2>/dev/null || true
  rm -rf "$WORK"
}
trap cleanup EXIT

if [[ ! -x "$KAFKA_BIN/kafka-server-start.sh" ]]; then
  echo "ERROR: Apache Kafka 4.x not found at $KAFKA_BIN (set KAFKA_BIN)" >&2
  exit 1
fi

if [[ ! -x "$BROKER_BIN" || ! -x "$BENCH_BIN" ]]; then
  cargo build --release --bin borges-broker --bin borges-bench
fi

# 1. Start real Apache Kafka 4.x KRaft single-node broker on 127.0.0.1:19591
mkdir -p "$WORK/kafka-data"
CLUSTER_ID="$("$KAFKA_BIN/kafka-storage.sh" random-uuid)"
cat >"$WORK/kraft.properties" <<EOF
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:19593
listeners=PLAINTEXT://127.0.0.1:19591,CONTROLLER://127.0.0.1:19593
advertised.listeners=PLAINTEXT://127.0.0.1:19591
controller.listener.names=CONTROLLER
inter.broker.listener.name=PLAINTEXT
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs=$WORK/kafka-data
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
auto.create.topics.enable=false
EOF

"$KAFKA_BIN/kafka-storage.sh" format -t "$CLUSTER_ID" -c "$WORK/kraft.properties" >/dev/null
"$KAFKA_BIN/kafka-server-start.sh" "$WORK/kraft.properties" >"$WORK/kafka.log" 2>&1 &
KPID=$!

# 2. Start Borges broker on 127.0.0.1:19592
mkdir -p "$WORK/borges-obj"
"$BROKER_BIN" serve \
  --listen 127.0.0.1:19592 \
  --wal-path "$WORK/borges.wal" \
  --wal-mode pwritev \
  --sync-policy os-buffered \
  --object-store-dir "$WORK/borges-obj" \
  --meta-path "$WORK/borges-meta.redb" \
  >"$WORK/borges.log" 2>&1 &
BPID=$!

for port in 19591 19592; do
  ready=0
  for _ in $(seq 1 150); do
    if ss -ltn "sport = :$port" | grep -q ":$port"; then
      ready=1
      break
    fi
    sleep 0.2
  done
  if [[ "$ready" -ne 1 ]]; then
    echo "ERROR: broker on port :$port failed to start" >&2
    tail -n 30 "$WORK/kafka.log" "$WORK/borges.log" >&2 || true
    exit 1
  fi
done

echo "=== Running Stateful Differential Oracle (Apache Kafka 4.x KRaft vs Borges) ==="
"$BENCH_BIN" diff-kafka --oracle-addr 127.0.0.1:19591 --target-addr 127.0.0.1:19592 --seed 2026
