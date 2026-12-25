#!/usr/bin/env bash
# End-to-end Multi-Broker Consumer Group (Rendezvous FindCoordinator + NOT_COORDINATOR)
# + Background Lakehouse Compaction & Two-Phase S3 Streamset GC verification
# using 3 Raft Controllers + 100% Stateless Broker #4 + SeaweedFS S3 + official
# Apache Kafka 4.x Java Producer & Consumer.

set -euo pipefail

KAFKA_BIN="${KAFKA_BIN:-/tmp/bench-native/kafka/bin}"
WEED="${WEED:-/tmp/bench-native/weed}"
BIN="./target/release/borges-broker"
WORK="$(mktemp -d /tmp/borges-cg-gc-e2e-XXXXXX)"
WPID=""; B1=""; B2=""; B3=""; B4=""

cleanup() {
  for p in "$B4" "$B1" "$B2" "$B3" "$WPID"; do
    [[ -n "$p" ]] && kill -9 "$p" 2>/dev/null || true
  done
  rm -rf "$WORK"
}
trap cleanup EXIT

if [[ ! -x "$BIN" ]]; then
  cargo build --release --bin borges-broker
fi

mkdir -p "$WORK/weed" "$WORK/b1" "$WORK/b2" "$WORK/b3" "$WORK/b4"
"$WEED" server \
  -dir="$WORK/weed" -ip=127.0.0.1 \
  -master.port=19336 -volume.port=18083 \
  -filer -filer.port=18891 \
  -s3 -s3.port=18336 -s3.autoCreateBucket -s3.allowEmptyFolder \
  >"$WORK/weed.log" 2>&1 &
WPID=$!
for _ in $(seq 1 80); do ss -ltn "sport = :18336" | grep -q ":18336" && break; sleep 0.1; done
curl -fsS -X PUT http://127.0.0.1:18336/borges >/dev/null 2>&1 || true

PEERS="1=127.0.0.1:19301,2=127.0.0.1:19302,3=127.0.0.1:19303"
CONTROLLERS="127.0.0.1:19301,127.0.0.1:19302,127.0.0.1:19303"
TOKEN="cg-gc-e2e-secret"

# Start 3 Raft Controller brokers with background Lakehouse compaction + 2s two-phase GC
# (only the active Raft leader runs compaction + GC!).
"$BIN" serve --broker-id 1 --listen 127.0.0.1:19291 --wal-path "$WORK/b1/broker.wal" --wal-mode pwritev --sync-policy os-buffered --wal-shards 2 \
  --s3-endpoint http://127.0.0.1:18336 --s3-bucket borges --sync-s3-acks \
  --gc-interval-secs 2 --gc-grace-secs 2 \
  --raft-listen 127.0.0.1:19301 --raft-peers "$PEERS" --raft-dir "$WORK/b1/raft" --raft-bootstrap --raft-token "$TOKEN" >"$WORK/b1.log" 2>&1 &
B1=$!
"$BIN" serve --broker-id 2 --listen 127.0.0.1:19292 --wal-path "$WORK/b2/broker.wal" --wal-mode pwritev --sync-policy os-buffered --wal-shards 2 \
  --s3-endpoint http://127.0.0.1:18336 --s3-bucket borges --sync-s3-acks \
  --gc-interval-secs 2 --gc-grace-secs 2 \
  --raft-listen 127.0.0.1:19302 --raft-peers "$PEERS" --raft-dir "$WORK/b2/raft" --raft-token "$TOKEN" >"$WORK/b2.log" 2>&1 &
B2=$!
"$BIN" serve --broker-id 3 --listen 127.0.0.1:19293 --wal-path "$WORK/b3/broker.wal" --wal-mode pwritev --sync-policy os-buffered --wal-shards 2 \
  --s3-endpoint http://127.0.0.1:18336 --s3-bucket borges --sync-s3-acks \
  --gc-interval-secs 2 --gc-grace-secs 2 \
  --raft-listen 127.0.0.1:19303 --raft-peers "$PEERS" --raft-dir "$WORK/b3/raft" --raft-token "$TOKEN" >"$WORK/b3.log" 2>&1 &
B3=$!

for port in 19291 19292 19293; do
  for _ in $(seq 1 100); do ss -ltn "sport = :$port" | grep -q ":$port" && break; sleep 0.1; done
done

# Start 100% Stateless Broker #4
"$BIN" serve --broker-id 4 --listen 127.0.0.1:19294 --wal-path "$WORK/b4/broker.wal" --wal-mode pwritev --sync-policy os-buffered --wal-shards 2 \
  --s3-endpoint http://127.0.0.1:18336 --s3-bucket borges --sync-s3-acks \
  --controller-addrs "$CONTROLLERS" --raft-token "$TOKEN" >"$WORK/b4.log" 2>&1 &
B4=$!
for _ in $(seq 1 100); do ss -ltn "sport = :19294" | grep -q ":19294" && break; sleep 0.1; done
echo "=== 4-broker cluster online (3 Raft Controllers + Stateless Broker #4) ==="

"$KAFKA_BIN/kafka-topics.sh" --bootstrap-server 127.0.0.1:19291 --create --topic cg-gc-e2e --partitions 4 --replication-factor 1
echo "=== Producing 10,000 records across 4 brokers (Mode A RPO=0) ==="
"$KAFKA_BIN/kafka-producer-perf-test.sh" --topic cg-gc-e2e --num-records 10000 --record-size 256 --throughput -1 \
  --producer-props bootstrap.servers=127.0.0.1:19291,127.0.0.1:19292,127.0.0.1:19293,127.0.0.1:19294 acks=all enable.idempotence=true compression.type=zstd 2>/dev/null | tail -n 1

echo "=== Phase 1: Official Kafka 4.x Consumer Group (bootstrapping via Stateless Broker #4) ==="
"$KAFKA_BIN/kafka-consumer-perf-test.sh" --bootstrap-server 127.0.0.1:19294 --group borges-cg-alpha --topic cg-gc-e2e --messages 10000 --timeout 15000 2>/dev/null

echo "=== Phase 2: Waiting 6s for single-owner Raft leader Lakehouse compaction + two-phase S3 Streamset GC ==="
sleep 6
echo "--- GC & Compaction logs from Raft Controller leader ---"
grep -h "cycle completed" "$WORK/b1.log" "$WORK/b2.log" "$WORK/b3.log" || true
if ! sed -r 's/\x1b\[[0-9;]*m//g' "$WORK/b1.log" "$WORK/b2.log" "$WORK/b3.log" | grep -qE "gc_deleted=[1-9]"; then
  echo "ERROR: expected gc_deleted >= 1 in Raft leader logs!"
  grep -h -E "WARN|ERROR|compaction|GC" "$WORK/b1.log" "$WORK/b2.log" "$WORK/b3.log" | tail -n 20 || true
  exit 1
fi

echo "=== Phase 3: Fresh Consumer Group (bootstrapping via Broker #2) reading 10,000 records after Streamset GC (Parquet Cold Fallback!) ==="
"$KAFKA_BIN/kafka-consumer-perf-test.sh" --bootstrap-server 127.0.0.1:19292 --group borges-cg-cold --topic cg-gc-e2e --messages 10000 --timeout 15000 2>/dev/null
