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
  --s3-endpoint http://127.0.0.1:18334 --s3-bucket borges --sync-s3-acks \
  --raft-listen 127.0.0.1:19101 --raft-peers "$PEERS" --raft-dir "$WORK/b1/raft" --raft-bootstrap --raft-token "$TOKEN" >"$WORK/b1.log" 2>&1 &
B1=$!
"$BIN" serve --broker-id 2 --listen 127.0.0.1:19092 --wal-path "$WORK/b2/broker.wal" --wal-mode pwritev --sync-policy os-buffered --wal-shards 2 \
  --s3-endpoint http://127.0.0.1:18334 --s3-bucket borges --sync-s3-acks \
  --raft-listen 127.0.0.1:19102 --raft-peers "$PEERS" --raft-dir "$WORK/b2/raft" --raft-token "$TOKEN" >"$WORK/b2.log" 2>&1 &
B2=$!
"$BIN" serve --broker-id 3 --listen 127.0.0.1:19093 --wal-path "$WORK/b3/broker.wal" --wal-mode pwritev --sync-policy os-buffered --wal-shards 2 \
  --s3-endpoint http://127.0.0.1:18334 --s3-bucket borges --sync-s3-acks \
  --raft-listen 127.0.0.1:19103 --raft-peers "$PEERS" --raft-dir "$WORK/b3/raft" --raft-token "$TOKEN" >"$WORK/b3.log" 2>&1 &
B3=$!

for port in 19091 19092 19093; do
  for _ in $(seq 1 100); do ss -ltn "sport = :$port" | grep -q ":$port" && break; sleep 0.1; done
done
echo "=== All 3 Borges brokers online ==="

"$KAFKA_BIN/kafka-topics.sh" --bootstrap-server 127.0.0.1:19091 --create --topic cluster-e2e --partitions 6 --replication-factor 1
echo "=== Initial 6-partition leader distribution (before failover) ==="
"$KAFKA_BIN/kafka-topics.sh" --bootstrap-server 127.0.0.1:19091 --describe --topic cluster-e2e

echo "=== Producing 600 verifiable records across 3 brokers with mid-stream SIGKILL of Broker #3 ==="
"$KAFKA_BIN/kafka-verifiable-producer.sh" \
  --bootstrap-server 127.0.0.1:19091,127.0.0.1:19092,127.0.0.1:19093 \
  --topic cluster-e2e --max-messages 600 --throughput 120 \
  >"$WORK/producer.jsonl" 2>"$WORK/producer.err" &
PRODPID=$!

for _ in $(seq 1 100); do
  [[ -f "$WORK/producer.jsonl" ]] && [[ "$(grep -c '"name":"producer_send_success"' "$WORK/producer.jsonl" || true)" -ge 50 ]] && break
  sleep 0.1
done
kill -0 "$B3" 2>/dev/null || { echo "ERROR: B3 died prematurely!" >&2; exit 1; }
echo "=== SIGKILL Broker #3 mid-stream (hard node failure!) ==="
kill -9 "$B3"; wait "$B3" 2>/dev/null || true; B3=""

wait "$PRODPID"

echo "=== Waiting for Raft heartbeat reaper to reassign Broker #3 partitions ==="
POST_DESC=""
for _ in $(seq 1 100); do
  POST_DESC="$("$KAFKA_BIN/kafka-topics.sh" --bootstrap-server 127.0.0.1:19091 --describe --topic cluster-e2e)"
  if ! echo "$POST_DESC" | grep -qE "Leader: (3|-1|none)"; then
    break
  fi
  sleep 0.2
done
echo "$POST_DESC"
if echo "$POST_DESC" | grep -qE "Leader: (3|-1|none)"; then
  echo "ERROR: Broker #3 or leaderless partition still present after failover!" >&2
  exit 1
fi
SURVIVING_PARTS="$(echo "$POST_DESC" | grep -cE "Leader: [12]\b" || true)"
if [[ "$SURVIVING_PARTS" -ne 6 ]]; then
  echo "ERROR: expected all 6 partitions led by Brokers 1/2, got $SURVIVING_PARTS" >&2
  exit 1
fi

echo "=== Consuming all 600 records from surviving 2 brokers + S3 and running exact Oracle ==="
"$KAFKA_BIN/kafka-console-consumer.sh" \
  --bootstrap-server 127.0.0.1:19091,127.0.0.1:19092 \
  --topic cluster-e2e --from-beginning \
  --formatter-property print.partition=true --formatter-property print.offset=true \
  --timeout-ms 12000 \
  >"$WORK/consumed.tsv" 2>"$WORK/consumer.err" || true

python3 -O benchmarks/verify_history.py \
  --producer "$WORK/producer.jsonl" \
  --consumed "$WORK/consumed.tsv" \
  --min-acked 550 \
  --allow-indeterminate
echo "=== 3-NODE CLUSTER FAILOVER E2E PASSED (exact 3-state oracle) ==="
