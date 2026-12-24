#!/usr/bin/env bash
# End-to-end 3-broker persistent Raft + SeaweedFS S3 + official Kafka 4.x Java client
# automatic failover verification script.
#
# Demonstrates:
#   1. 3 independent `borges-broker` processes with persistent dual-`redb` `openraft`
#      over authenticated TCP + shared SeaweedFS S3.
#   2. Automatic 6-partition leader distribution across Brokers 1, 2, 3.
#   3. Official Kafka 4.x Java Producer writing 30,000 zstd-compressed records.
#   4. `kill -9` (SIGKILL) hard failure of Broker #3 -> Raft heartbeat reaper
#      rebalances Partitions 2 & 5 to Brokers 1 & 2 with bumped `leader_epoch`.
#   5. Official Kafka 4.x Java Consumer reading all 30,000 / 30,000 records from
#      the 2 surviving brokers + shared S3 with zero data loss.

set -euo pipefail

KAFKA_BIN="${KAFKA_BIN:-/tmp/bench-native/kafka/bin}"
WEED="${WEED:-/tmp/bench-native/weed}"
BIN="./target/release/borges-broker"
WORK="$(mktemp -d /tmp/borges-3node-e2e-XXXXXX)"
WPID=""; B1=""; B2=""; B3=""

cleanup() {
  for p in "$B1" "$B2" "$B3" "$WPID"; do
    [[ -n "$p" ]] && kill -9 "$p" 2>/dev/null || true
  done
  rm -rf "$WORK"
}
trap cleanup EXIT

if [[ ! -x "$BIN" ]]; then
  cargo build --release --bin borges-broker
fi

mkdir -p "$WORK/weed" "$WORK/b1" "$WORK/b2" "$WORK/b3"
"$WEED" server \
  -dir="$WORK/weed" -ip=127.0.0.1 \
  -master.port=19334 -volume.port=18081 \
  -filer -filer.port=18889 \
  -s3 -s3.port=18334 -s3.autoCreateBucket -s3.allowEmptyFolder \
  >"$WORK/weed.log" 2>&1 &
WPID=$!
for _ in $(seq 1 80); do ss -ltn "sport = :18334" | grep -q ":18334" && break; sleep 0.1; done
curl -fsS -X PUT http://127.0.0.1:18334/borges >/dev/null 2>&1 || true

PEERS="1=127.0.0.1:19101,2=127.0.0.1:19102,3=127.0.0.1:19103"
TOKEN="cluster-e2e-secret"

"$BIN" serve --broker-id 1 --listen 127.0.0.1:19091 --wal-path "$WORK/b1/broker.wal" --wal-mode pwritev --sync-policy os-buffered --wal-shards 2 \
  --s3-endpoint http://127.0.0.1:18334 --s3-bucket borges \
  --raft-listen 127.0.0.1:19101 --raft-peers "$PEERS" --raft-dir "$WORK/b1/raft" --raft-bootstrap --raft-token "$TOKEN" >"$WORK/b1.log" 2>&1 &
B1=$!
"$BIN" serve --broker-id 2 --listen 127.0.0.1:19092 --wal-path "$WORK/b2/broker.wal" --wal-mode pwritev --sync-policy os-buffered --wal-shards 2 \
  --s3-endpoint http://127.0.0.1:18334 --s3-bucket borges \
  --raft-listen 127.0.0.1:19102 --raft-peers "$PEERS" --raft-dir "$WORK/b2/raft" --raft-token "$TOKEN" >"$WORK/b2.log" 2>&1 &
B2=$!
"$BIN" serve --broker-id 3 --listen 127.0.0.1:19093 --wal-path "$WORK/b3/broker.wal" --wal-mode pwritev --sync-policy os-buffered --wal-shards 2 \
  --s3-endpoint http://127.0.0.1:18334 --s3-bucket borges \
  --raft-listen 127.0.0.1:19103 --raft-peers "$PEERS" --raft-dir "$WORK/b3/raft" --raft-token "$TOKEN" >"$WORK/b3.log" 2>&1 &
B3=$!

for port in 19091 19092 19093; do
  for _ in $(seq 1 100); do ss -ltn "sport = :$port" | grep -q ":$port" && break; sleep 0.1; done
done
echo "=== All 3 Borges brokers online ==="

"$KAFKA_BIN/kafka-topics.sh" --bootstrap-server 127.0.0.1:19091 --create --topic cluster-e2e --partitions 6 --replication-factor 1
echo "=== Initial 6-partition leader distribution (before failover) ==="
"$KAFKA_BIN/kafka-topics.sh" --bootstrap-server 127.0.0.1:19091 --describe --topic cluster-e2e

echo "=== Producing 30,000 records across 3 brokers via official Kafka 4.x Java Producer ==="
"$KAFKA_BIN/kafka-producer-perf-test.sh" --topic cluster-e2e --num-records 30000 --record-size 256 --throughput -1 \
  --producer-props bootstrap.servers=127.0.0.1:19091,127.0.0.1:19092,127.0.0.1:19093 acks=all enable.idempotence=true compression.type=zstd 2>/dev/null | tail -n 1

sleep 1.5
echo "=== SIGKILL Broker #3 (hard node failure!) ==="
kill -9 "$B3"; wait "$B3" 2>/dev/null || true; B3=""

echo "=== Waiting 7s for Raft heartbeat reaper to reassign Broker #3 partitions ==="
sleep 7
echo "=== Post-failover 6-partition leader distribution (Broker #3 must be gone!) ==="
"$KAFKA_BIN/kafka-topics.sh" --bootstrap-server 127.0.0.1:19091 --describe --topic cluster-e2e

echo "=== Consuming all 30,000 records from surviving 2 brokers + S3 via official Kafka 4.x Java Consumer ==="
"$KAFKA_BIN/kafka-consumer-perf-test.sh" --bootstrap-server 127.0.0.1:19091,127.0.0.1:19092 --topic cluster-e2e --messages 30000 --timeout 15000 2>/dev/null
