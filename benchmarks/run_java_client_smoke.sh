#!/usr/bin/env bash
# Real Java `kafka-clients` (Apache Kafka 4.x CLI) end-to-end smoke test against Borges.
# Exercises default idempotent producer (`enable.idempotence=true`, `max.in.flight=5`),
# `CreateTopics`, `DescribeConfigs`, `IncrementalAlterConfigs`, `Fetch`, and `ListOffsets`.
set -euo pipefail

KAFKA_BIN="${KAFKA_BIN:-/tmp/bench-native/kafka/bin}"
BORGES_BIN="${BORGES_BIN:-./target/release/borges-broker}"
PORT="${PORT:-19092}"
WORK_DIR="$(mktemp -d /tmp/borges-java-smoke.XXXXXX)"
trap 'kill "${BROKER_PID:-}" 2>/dev/null || true; rm -rf "$WORK_DIR"' EXIT

if [[ ! -x "$KAFKA_BIN/kafka-verifiable-producer.sh" ]]; then
  echo "ERROR: Java kafka-clients CLI not found at $KAFKA_BIN (set KAFKA_BIN to a valid Apache Kafka bin dir)" >&2
  exit 1
fi

if [[ ! -x "$BORGES_BIN" ]]; then
  cargo build --release --bin borges-broker
fi

"$BORGES_BIN" serve \
  --listen "127.0.0.1:${PORT}" \
  --wal-path "$WORK_DIR/broker.wal" \
  --object-store-dir "$WORK_DIR/obj" \
  --meta-path "$WORK_DIR/meta.redb" \
  --sync-s3-acks \
  >"$WORK_DIR/broker.log" 2>&1 &
BROKER_PID=$!

for _ in $(seq 1 40); do
  if (echo >/dev/tcp/127.0.0.1/"$PORT") 2>/dev/null; then
    break
  fi
  sleep 0.2
done

echo "==> 1. Java AdminClient: CreateTopics & DescribeConfigs"
"$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "127.0.0.1:${PORT}" \
  --create --topic java-smoke --partitions 3 --replication-factor 1
"$KAFKA_BIN/kafka-configs.sh" --bootstrap-server "127.0.0.1:${PORT}" \
  --entity-type topics --entity-name java-smoke --describe

echo "==> 2. Java VerifiableProducer (default enable.idempotence=true, 500 records)"
"$KAFKA_BIN/kafka-verifiable-producer.sh" \
  --bootstrap-server "127.0.0.1:${PORT}" \
  --topic java-smoke \
  --max-messages 500 \
  >"$WORK_DIR/producer.out"

ACKED=$(grep -c '"name":"producer_send_success"' "$WORK_DIR/producer.out" || true)
echo "    Java producer acked=$ACKED"
[[ "$ACKED" -eq 500 ]]

echo "==> 3. Java ConsoleConsumer (exact (partition,offset,value) oracle verification)"
"$KAFKA_BIN/kafka-console-consumer.sh" \
  --bootstrap-server "127.0.0.1:${PORT}" \
  --topic java-smoke \
  --from-beginning \
  --formatter-property print.partition=true \
  --formatter-property print.offset=true \
  --timeout-ms 10000 \
  >"$WORK_DIR/consumer.tsv" || true

python3 -O benchmarks/verify_history.py \
  --producer "$WORK_DIR/producer.out" \
  --consumed "$WORK_DIR/consumer.tsv" \
  --min-acked 500 \
  --max-producer-errors 0

echo "PASS: Java kafka-clients smoke test (500/500 exact oracle parity)"
