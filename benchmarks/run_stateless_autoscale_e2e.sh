#!/usr/bin/env bash
# End-to-end 3-node Raft Controller + 100% Stateless Data Broker (#4) dynamic
# autoscaling (`3 -> 4 -> 3`) verification with SeaweedFS S3 and official
# Apache Kafka 4.x Java Producer & Consumer.

set -euo pipefail

KAFKA_BIN="${KAFKA_BIN:-/tmp/bench-native/kafka/bin}"
WEED="${WEED:-/tmp/bench-native/weed}"
BIN="./target/release/borges-broker"
WORK="$(mktemp -d /tmp/borges-stateless-e2e-XXXXXX)"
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
  -master.port=19335 -volume.port=18082 \
  -filer -filer.port=18890 \
  -s3 -s3.port=18335 -s3.autoCreateBucket -s3.allowEmptyFolder \
  >"$WORK/weed.log" 2>&1 &
WPID=$!
for _ in $(seq 1 80); do ss -ltn "sport = :18335" | grep -q ":18335" && break; sleep 0.1; done
curl -fsS -X PUT http://127.0.0.1:18335/borges >/dev/null 2>&1 || true

PEERS="1=127.0.0.1:19201,2=127.0.0.1:19202,3=127.0.0.1:19203"
CONTROLLERS="127.0.0.1:19201,127.0.0.1:19202,127.0.0.1:19203"
TOKEN="stateless-e2e-secret"

"$BIN" serve --broker-id 1 --listen 127.0.0.1:19191 --wal-path "$WORK/b1/broker.wal" --wal-mode pwritev --sync-policy os-buffered --wal-shards 2 \
  --s3-endpoint http://127.0.0.1:18335 --s3-bucket borges --sync-s3-acks \
  --raft-listen 127.0.0.1:19201 --raft-peers "$PEERS" --raft-dir "$WORK/b1/raft" --raft-bootstrap --raft-token "$TOKEN" >"$WORK/b1.log" 2>&1 &
B1=$!
"$BIN" serve --broker-id 2 --listen 127.0.0.1:19192 --wal-path "$WORK/b2/broker.wal" --wal-mode pwritev --sync-policy os-buffered --wal-shards 2 \
  --s3-endpoint http://127.0.0.1:18335 --s3-bucket borges --sync-s3-acks \
  --raft-listen 127.0.0.1:19202 --raft-peers "$PEERS" --raft-dir "$WORK/b2/raft" --raft-token "$TOKEN" >"$WORK/b2.log" 2>&1 &
B2=$!
"$BIN" serve --broker-id 3 --listen 127.0.0.1:19193 --wal-path "$WORK/b3/broker.wal" --wal-mode pwritev --sync-policy os-buffered --wal-shards 2 \
  --s3-endpoint http://127.0.0.1:18335 --s3-bucket borges --sync-s3-acks \
  --raft-listen 127.0.0.1:19203 --raft-peers "$PEERS" --raft-dir "$WORK/b3/raft" --raft-token "$TOKEN" >"$WORK/b3.log" 2>&1 &
B3=$!

for port in 19191 19192 19193; do
  for _ in $(seq 1 100); do ss -ltn "sport = :$port" | grep -q ":$port" && break; sleep 0.1; done
done
echo "=== 3 Raft Controller brokers online ==="

"$KAFKA_BIN/kafka-topics.sh" --bootstrap-server 127.0.0.1:19191 --create --topic elastic-e2e --partitions 8 --replication-factor 1
echo "=== Initial 8-partition distribution across 3 brokers ==="
"$KAFKA_BIN/kafka-topics.sh" --bootstrap-server 127.0.0.1:19191 --describe --topic elastic-e2e

echo "=== Producing 1,000 verifiable records across 3 brokers ==="
"$KAFKA_BIN/kafka-verifiable-producer.sh" \
  --bootstrap-server 127.0.0.1:19191,127.0.0.1:19192,127.0.0.1:19193 \
  --topic elastic-e2e --max-messages 1000 --value-prefix 100 \
  >"$WORK/prod1.jsonl"

echo "=== SCALE-OUT (3 -> 4): Starting 100% Stateless Data Broker #4 (zero Raft, zero redb!) ==="
"$BIN" serve --broker-id 4 --listen 127.0.0.1:19194 --wal-path "$WORK/b4/broker.wal" --wal-mode pwritev --sync-policy os-buffered --wal-shards 2 \
  --s3-endpoint http://127.0.0.1:18335 --s3-bucket borges --sync-s3-acks \
  --controller-addrs "$CONTROLLERS" --raft-token "$TOKEN" >"$WORK/b4.log" 2>&1 &
B4=$!
for _ in $(seq 1 100); do ss -ltn "sport = :19194" | grep -q ":19194" && break; sleep 0.1; done

echo "=== Post-scale-out 8-partition distribution across 4 brokers (expected Broker #4 active!) ==="
SCALE_OUT_DESC="$("$KAFKA_BIN/kafka-topics.sh" --bootstrap-server 127.0.0.1:19194 --describe --topic elastic-e2e)"
echo "$SCALE_OUT_DESC"
echo "$SCALE_OUT_DESC" | grep -q "Leader: 4" || { echo "ERROR: Broker #4 did not take over any partitions on scale-out!" >&2; exit 1; }

echo "=== Producing 1,000 more verifiable records across 4 brokers (including Stateless Broker #4) ==="
"$KAFKA_BIN/kafka-verifiable-producer.sh" \
  --bootstrap-server 127.0.0.1:19191,127.0.0.1:19192,127.0.0.1:19193,127.0.0.1:19194 \
  --topic elastic-e2e --max-messages 1000 --value-prefix 200 \
  >"$WORK/prod2.jsonl"

sleep 1.0
echo "=== SCALE-IN (4 -> 3): Sending SIGTERM to Stateless Broker #4 (instant DrainBroker!) ==="
kill -TERM "$B4"; wait "$B4" 2>/dev/null || true; B4=""

echo "=== Post-drain 8-partition distribution across 3 brokers (Broker #4 must be gone!) ==="
SCALE_IN_DESC="$("$KAFKA_BIN/kafka-topics.sh" --bootstrap-server 127.0.0.1:19191 --describe --topic elastic-e2e)"
echo "$SCALE_IN_DESC"
if echo "$SCALE_IN_DESC" | grep -q "Leader: 4"; then
  echo "ERROR: Broker #4 still listed as partition leader after SIGTERM drain!" >&2
  exit 1
fi

echo "=== Consuming all 2,000 verifiable records from surviving 3 brokers + S3 ==="
"$KAFKA_BIN/kafka-console-consumer.sh" \
  --bootstrap-server 127.0.0.1:19191,127.0.0.1:19192,127.0.0.1:19193 \
  --topic elastic-e2e --from-beginning \
  --formatter-property print.partition=true --formatter-property print.offset=true \
  --timeout-ms 10000 \
  >"$WORK/consumed.tsv" 2>"$WORK/consumer.err" || true

python3 benchmarks/verify_history.py \
  --producer "$WORK/prod1.jsonl" \
  --producer "$WORK/prod2.jsonl" \
  --consumed "$WORK/consumed.tsv" \
  --min-acked 2000
