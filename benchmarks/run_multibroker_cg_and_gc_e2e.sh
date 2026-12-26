#!/usr/bin/env bash
# End-to-end Multi-Broker Consumer Group (Rendezvous FindCoordinator + NOT_COORDINATOR)
# + Background Lakehouse Compaction & Two-Phase S3 Streamset GC verification
# using 3 Raft Controllers + 100% Stateless Broker #4 + SeaweedFS S3 + official
# Apache Kafka 4.x Java Producer & Consumer.

set -euo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/common.sh"

KAFKA_BIN="${KAFKA_BIN:-/tmp/bench-native/kafka/bin}"
WEED="${WEED:-/tmp/bench-native/weed}"
BIN="./target/release/borges-broker"
WORK="$(mktemp -d /tmp/borges-cg-gc-e2e-XXXXXX)"
WPID=""; B1=""; B2=""; B3=""; B4=""; B5=""

cleanup() {
  for p in "$B5" "$B4" "$B1" "$B2" "$B3" "$WPID"; do
    [[ -n "$p" ]] && kill -9 "$p" 2>/dev/null || true
  done
  rm -rf "$WORK"
}
trap cleanup EXIT

ensure_broker_bin

mkdir -p "$WORK/b1" "$WORK/b2" "$WORK/b3" "$WORK/b4" "$WORK/b5"
start_seaweedfs "$WORK" 19336 18083 18891 18336 WPID

PEERS="1=127.0.0.1:19301,2=127.0.0.1:19302,3=127.0.0.1:19303"
CONTROLLERS="127.0.0.1:19301,127.0.0.1:19302,127.0.0.1:19303"
TOKEN="cg-gc-e2e-secret"

# Start 3 Raft Controller brokers with background Lakehouse compaction + 2s two-phase GC
# (only the active Raft leader runs compaction + GC!).
"$BIN" serve --broker-id 1 --listen 127.0.0.1:19291 --wal-path "$WORK/b1/broker.wal" --wal-mode pwritev --sync-policy os-buffered --wal-shards 2 \
  --s3-endpoint http://127.0.0.1:18336 --s3-bucket borges --ack s3 \
  --gc-interval-secs 2 --gc-grace-secs 2 \
  --raft-listen 127.0.0.1:19301 --raft-peers "$PEERS" --raft-dir "$WORK/b1/raft" --raft-bootstrap --raft-token "$TOKEN" >"$WORK/b1.log" 2>&1 &
B1=$!
"$BIN" serve --broker-id 2 --listen 127.0.0.1:19292 --wal-path "$WORK/b2/broker.wal" --wal-mode pwritev --sync-policy os-buffered --wal-shards 2 \
  --s3-endpoint http://127.0.0.1:18336 --s3-bucket borges --ack s3 \
  --gc-interval-secs 2 --gc-grace-secs 2 \
  --raft-listen 127.0.0.1:19302 --raft-peers "$PEERS" --raft-dir "$WORK/b2/raft" --raft-token "$TOKEN" >"$WORK/b2.log" 2>&1 &
B2=$!
"$BIN" serve --broker-id 3 --listen 127.0.0.1:19293 --wal-path "$WORK/b3/broker.wal" --wal-mode pwritev --sync-policy os-buffered --wal-shards 2 \
  --s3-endpoint http://127.0.0.1:18336 --s3-bucket borges --ack s3 \
  --gc-interval-secs 2 --gc-grace-secs 2 \
  --raft-listen 127.0.0.1:19303 --raft-peers "$PEERS" --raft-dir "$WORK/b3/raft" --raft-token "$TOKEN" >"$WORK/b3.log" 2>&1 &
B3=$!

wait_port_ready_pid 19291 "$B1" "broker-1" "$WORK/b1.log"
wait_port_ready_pid 19292 "$B2" "broker-2" "$WORK/b2.log"
wait_port_ready_pid 19293 "$B3" "broker-3" "$WORK/b3.log"

# Start 100% Stateless Broker #4
"$BIN" serve --broker-id 4 --listen 127.0.0.1:19294 --wal-path "$WORK/b4/broker.wal" --wal-mode pwritev --sync-policy os-buffered --wal-shards 2 \
  --s3-endpoint http://127.0.0.1:18336 --s3-bucket borges --ack s3 \
  --controller-addrs "$CONTROLLERS" --raft-token "$TOKEN" >"$WORK/b4.log" 2>&1 &
B4=$!
wait_port_ready_pid 19294 "$B4" "broker-4" "$WORK/b4.log"
echo "=== 4-broker cluster online (3 Raft Controllers + Stateless Broker #4) ==="

"$KAFKA_BIN/kafka-topics.sh" --bootstrap-server 127.0.0.1:19291 --create --topic cg-gc-e2e --partitions 4 --replication-factor 1
echo "=== Producing 600 verifiable records across 4 brokers (Mode A RPO=0) ==="
"$KAFKA_BIN/kafka-verifiable-producer.sh" \
  --bootstrap-server 127.0.0.1:19291,127.0.0.1:19292,127.0.0.1:19293,127.0.0.1:19294 \
  --topic cg-gc-e2e --max-messages 600 \
  >"$WORK/producer.jsonl" 2>"$WORK/producer.err"

echo "=== Phase 1: Official Kafka 4.x Consumer Group (bootstrapping via Stateless Broker #4) ==="
"$KAFKA_BIN/kafka-console-consumer.sh" \
  --bootstrap-server 127.0.0.1:19294 --group borges-cg-alpha --topic cg-gc-e2e --from-beginning \
  --formatter-property print.partition=true --formatter-property print.offset=true --timeout-ms 12000 \
  >"$WORK/consumed_phase1.tsv" 2>"$WORK/consumer1.err" || true
python3 -O benchmarks/verify_history.py \
  --producer "$WORK/producer.jsonl" \
  --consumed "$WORK/consumed_phase1.tsv" \
  --min-acked 600 --max-producer-errors 0

echo "=== Phase 2: Delete scratch topic to verify single-owner Raft leader two-phase S3 Streamset GC + one-way Lakehouse export ==="
"$KAFKA_BIN/kafka-topics.sh" --bootstrap-server 127.0.0.1:19291 --create --topic gc-scratch --partitions 2 --replication-factor 1
"$KAFKA_BIN/kafka-verifiable-producer.sh" \
  --bootstrap-server 127.0.0.1:19291,127.0.0.1:19292 \
  --topic gc-scratch --max-messages 40 >/dev/null 2>&1
"$KAFKA_BIN/kafka-topics.sh" --bootstrap-server 127.0.0.1:19291 --delete --topic gc-scratch
sleep 6
echo "--- GC & Export logs from Raft Controller leader ---"
grep -h "cycle completed" "$WORK/b1.log" "$WORK/b2.log" "$WORK/b3.log" || true
GC_CONTROLLERS=0
for b_log in "$WORK/b1.log" "$WORK/b2.log" "$WORK/b3.log"; do
  if sed -r 's/\x1b\[[0-9;]*m//g' "$b_log" | grep -qE "gc_deleted=[1-9]"; then
    GC_CONTROLLERS=$((GC_CONTROLLERS + 1))
  fi
done
if [[ "$GC_CONTROLLERS" -ne 1 ]]; then
  echo "ERROR: expected EXACTLY 1 Raft leader to run GC (gc_deleted >= 1), got $GC_CONTROLLERS!" >&2
  grep -h -E "WARN|ERROR|compaction|GC" "$WORK/b1.log" "$WORK/b2.log" "$WORK/b3.log" | tail -n 20 || true
  exit 1
fi

echo "=== Phase 3: Fresh empty-WAL Stateless Broker #5 reading 600 records directly from S3 .bst after one-way Parquet export ==="
"$BIN" serve --broker-id 5 --listen 127.0.0.1:19295 --wal-path "$WORK/b5/broker.wal" --wal-mode pwritev --sync-policy os-buffered --wal-shards 2 \
  --s3-endpoint http://127.0.0.1:18336 --s3-bucket borges --ack s3 \
  --controller-addrs "$CONTROLLERS" --raft-token "$TOKEN" >"$WORK/b5.log" 2>&1 &
B5=$!
wait_port_ready_pid 19295 "$B5" "broker-5" "$WORK/b5.log"

"$KAFKA_BIN/kafka-console-consumer.sh" \
  --bootstrap-server 127.0.0.1:19295 --group borges-cg-cold --topic cg-gc-e2e --from-beginning \
  --formatter-property print.partition=true --formatter-property print.offset=true --timeout-ms 12000 \
  >"$WORK/consumed_phase3.tsv" 2>"$WORK/consumer3.err" || true
python3 -O benchmarks/verify_history.py \
  --producer "$WORK/producer.jsonl" \
  --consumed "$WORK/consumed_phase3.tsv" \
  --min-acked 600 --max-producer-errors 0
echo "=== MULTI-BROKER CG + SINGLE-LEADER GC + COLD S3 .BST FETCH PASSED ==="
