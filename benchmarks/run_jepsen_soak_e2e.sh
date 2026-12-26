#!/usr/bin/env bash
# Jepsen-style live fault-injection + endurance soak harness for Borges:
#   - Boots SeaweedFS S3 + 3-node persistent Raft cluster + Stateless Data Broker #4
#     with Mode A (`--sync-s3-acks`, RPO=0) and Prometheus metrics.
#   - Drives sustained verifiable Java producer traffic (`enable.idempotence=true`) for
#     `SOAK_SECS` (default 45s for CI/local; set `SOAK_SECS=3600`+ for multi-hour soak).
#   - Nemesis repeatedly injects real `SIGKILL` crashes & restarts of Stateless Broker #4
#     and Controller Broker #3 while recording VmRSS, open FDs, and `raft-sm.redb` size.
#   - Verifies 0 data loss, 0 duplicates, 0 phantoms, and strictly contiguous per-partition
#     offsets via `benchmarks/verify_history.py`.

set -euo pipefail
shopt -s inherit_errexit

KAFKA_BIN="${KAFKA_BIN:-/tmp/bench-native/kafka/bin}"
WEED="${WEED:-/tmp/bench-native/weed}"
BIN="${BIN:-./target/release/borges-broker}"
SOAK_SECS="${SOAK_SECS:-45}"
THROUGHPUT="${THROUGHPUT:-40}"
WORK="$(mktemp -d /tmp/borges-jepsen-soak-XXXXXX)"
WPID=""; B1=""; B2=""; B3=""; B4=""; PPID_PROD=""

cleanup() {
  for p in "$PPID_PROD" "$B4" "$B3" "$B2" "$B1" "$WPID"; do
    [[ -n "$p" ]] && kill -9 "$p" 2>/dev/null || true
  done
  rm -rf "$WORK"
}
trap cleanup EXIT

if [[ ! -x "$KAFKA_BIN/kafka-verifiable-producer.sh" ]]; then
  echo "ERROR: Apache Kafka 4.x CLI not found at $KAFKA_BIN" >&2
  exit 1
fi
if [[ ! -x "$WEED" ]]; then
  echo "ERROR: SeaweedFS binary not found at $WEED" >&2
  exit 1
fi
if [[ ! -x "$BIN" ]]; then
  cargo build --release --bin borges-broker
fi

wait_port() {
  local port="$1"
  for _ in $(seq 1 150); do
    ss -ltn "sport = :$port" | grep -q ":$port" && return 0
    sleep 0.1
  done
  echo "ERROR: port :$port did not open in time" >&2
  tail -n 30 "$WORK"/b*.log "$WORK/weed.log" >&2 || true
  exit 1
}

sample_resources() {
  local tag="$1"
  echo "--- Resource snapshot [$tag] ---"
  for pair in "b1:$B1" "b2:$B2" "b3:$B3" "b4:$B4"; do
    local name="${pair%%:*}" pid="${pair##*:}"
    if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
      local rss fds sm_kb
      rss="$(awk '/VmRSS/{print $2}' "/proc/$pid/status" 2>/dev/null || echo 0)"
      fds="$(ls "/proc/$pid/fd" 2>/dev/null | wc -l || echo 0)"
      sm_kb="$(du -sk "$WORK/$name/raft/raft-sm.redb" 2>/dev/null | awk '{print $1}' || echo 0)"
      echo "  $name (pid=$pid): VmRSS=${rss}KiB open_fds=${fds} raft_sm=${sm_kb}KiB"
    fi
  done
}

mkdir -p "$WORK/weed" "$WORK/b1" "$WORK/b2" "$WORK/b3" "$WORK/b4"
"$WEED" server \
  -dir="$WORK/weed" -ip=127.0.0.1 \
  -master.port=19337 -volume.port=18084 \
  -filer -filer.port=18892 \
  -s3 -s3.port=18337 -s3.autoCreateBucket -s3.allowEmptyFolder \
  >"$WORK/weed.log" 2>&1 &
WPID=$!
wait_port 18337
curl -fsS -X PUT http://127.0.0.1:18337/borges >/dev/null 2>&1 || true

PEERS="1=127.0.0.1:19401,2=127.0.0.1:19402,3=127.0.0.1:19403"
CONTROLLERS="127.0.0.1:19401,127.0.0.1:19402,127.0.0.1:19403"
TOKEN="jepsen-soak-token"

start_b3_async() {
  "$BIN" serve --broker-id 3 --listen 127.0.0.1:19393 --metrics-listen 127.0.0.1:19903 \
    --wal-path "$WORK/b3/broker.wal" --wal-mode pwritev --sync-policy os-buffered --wal-shards 2 \
    --s3-endpoint http://127.0.0.1:18337 --s3-bucket borges --sync-s3-acks \
    --raft-listen 127.0.0.1:19403 --raft-peers "$PEERS" --raft-dir "$WORK/b3/raft" \
    --raft-token "$TOKEN" >>"$WORK/b3.log" 2>&1 &
  B3=$!
}

start_b3() {
  start_b3_async
  wait_port 19393
}

start_b4() {
  rm -rf "$WORK/b4" && mkdir -p "$WORK/b4"
  "$BIN" serve --broker-id 4 --listen 127.0.0.1:19394 --metrics-listen 127.0.0.1:19904 \
    --wal-path "$WORK/b4/broker.wal" --wal-mode pwritev --sync-policy os-buffered --wal-shards 2 \
    --s3-endpoint http://127.0.0.1:18337 --s3-bucket borges --sync-s3-acks \
    --controller-addrs "$CONTROLLERS" --raft-token "$TOKEN" >>"$WORK/b4.log" 2>&1 &
  B4=$!
  wait_port 19394
}

"$BIN" serve --broker-id 1 --listen 127.0.0.1:19391 --metrics-listen 127.0.0.1:19901 \
  --wal-path "$WORK/b1/broker.wal" --wal-mode pwritev --sync-policy os-buffered --wal-shards 2 \
  --s3-endpoint http://127.0.0.1:18337 --s3-bucket borges --sync-s3-acks \
  --raft-listen 127.0.0.1:19401 --raft-peers "$PEERS" --raft-dir "$WORK/b1/raft" \
  --raft-bootstrap --raft-token "$TOKEN" >"$WORK/b1.log" 2>&1 &
B1=$!
"$BIN" serve --broker-id 2 --listen 127.0.0.1:19392 --metrics-listen 127.0.0.1:19902 \
  --wal-path "$WORK/b2/broker.wal" --wal-mode pwritev --sync-policy os-buffered --wal-shards 2 \
  --s3-endpoint http://127.0.0.1:18337 --s3-bucket borges --sync-s3-acks \
  --raft-listen 127.0.0.1:19402 --raft-peers "$PEERS" --raft-dir "$WORK/b2/raft" \
  --raft-token "$TOKEN" >"$WORK/b2.log" 2>&1 &
B2=$!
start_b3_async
wait_port 19391
wait_port 19392
wait_port 19393
start_b4

"$KAFKA_BIN/kafka-topics.sh" --bootstrap-server 127.0.0.1:19391 \
  --create --topic jepsen-soak --partitions 8 --replication-factor 1 >/dev/null

TOTAL_MSGS=$((SOAK_SECS * THROUGHPUT))
echo "=== Starting Jepsen Soak (${SOAK_SECS}s, ~${TOTAL_MSGS} verifiable records across 4 brokers) ==="
sample_resources "start"

"$KAFKA_BIN/kafka-verifiable-producer.sh" \
  --bootstrap-server 127.0.0.1:19391,127.0.0.1:19392,127.0.0.1:19393,127.0.0.1:19394 \
  --topic jepsen-soak \
  --max-messages "$TOTAL_MSGS" \
  --throughput "$THROUGHPUT" \
  >"$WORK/producer.jsonl" 2>"$WORK/producer.err" &
PPID_PROD=$!

FAULTS_INJECTED=0
END_TS=$(( $(date +%s) + SOAK_SECS ))
ROUND=0
while kill -0 "$PPID_PROD" 2>/dev/null && [[ "$(date +%s)" -lt "$END_TS" ]]; do
  sleep 8
  kill -0 "$PPID_PROD" 2>/dev/null || break
  # Verify non-target controllers B1 & B2 never crashed on their own.
  kill -0 "$B1" 2>/dev/null || { echo "ERROR: Controller B1 died unexpectedly!" >&2; exit 1; }
  kill -0 "$B2" 2>/dev/null || { echo "ERROR: Controller B2 died unexpectedly!" >&2; exit 1; }
  ROUND=$((ROUND + 1))
  if (( ROUND % 2 == 1 )); then
    echo "=== [Nemesis #$ROUND] SIGKILL Stateless Broker #4 + fresh stateless restart ==="
    kill -0 "$B4" 2>/dev/null || { echo "ERROR: B4 was already dead before Nemesis kill!" >&2; exit 1; }
    kill -9 "$B4"; wait "$B4" 2>/dev/null || true; B4=""
    FAULTS_INJECTED=$((FAULTS_INJECTED + 1))
    sleep 4
    start_b4
  else
    echo "=== [Nemesis #$ROUND] SIGKILL Controller/Broker #3 + redb recovery restart ==="
    kill -0 "$B3" 2>/dev/null || { echo "ERROR: B3 was already dead before Nemesis kill!" >&2; exit 1; }
    kill -9 "$B3"; wait "$B3" 2>/dev/null || true; B3=""
    FAULTS_INJECTED=$((FAULTS_INJECTED + 1))
    sleep 4
    start_b3
  fi
  sample_resources "round-$ROUND"
done

wait "$PPID_PROD"
PPID_PROD=""
kill -0 "$B1" 2>/dev/null || { echo "ERROR: Controller B1 died during soak!" >&2; exit 1; }
kill -0 "$B2" 2>/dev/null || { echo "ERROR: Controller B2 died during soak!" >&2; exit 1; }
sample_resources "end"

# Assert bounded RSS (< 512 MiB) and open FDs (< 256) across all live brokers.
for pid_check in "$B1" "$B2" "$B3" "$B4"; do
  if [[ -n "$pid_check" ]] && [[ -r "/proc/$pid_check/status" ]]; then
    rss_kb="$(awk '/^VmRSS:/ {print $2}' "/proc/$pid_check/status" || echo 0)"
    fds="$(ls "/proc/$pid_check/fd" 2>/dev/null | wc -l || echo 0)"
    if [[ "$rss_kb" -gt 524288 ]]; then
      echo "ERROR: memory leak gate tripped on pid $pid_check (VmRSS=${rss_kb}KiB > 512MiB)" >&2
      exit 1
    fi
    if [[ "$fds" -gt 256 ]]; then
      echo "ERROR: FD leak gate tripped on pid $pid_check (open_fds=$fds > 256)" >&2
      exit 1
    fi
  fi
done

if [[ "$FAULTS_INJECTED" -lt 2 ]]; then
  echo "ERROR: positive evidence violated — expected >= 2 injected SIGKILL faults, got $FAULTS_INJECTED" >&2
  exit 1
fi
echo "=== Confirmed faults injected: $FAULTS_INJECTED ==="

echo "=== Consuming all records and verifying exact (partition,offset,value) parity ==="
"$KAFKA_BIN/kafka-console-consumer.sh" \
  --bootstrap-server 127.0.0.1:19391,127.0.0.1:19392,127.0.0.1:19393,127.0.0.1:19394 \
  --topic jepsen-soak --from-beginning \
  --formatter-property print.partition=true --formatter-property print.offset=true \
  --timeout-ms 12000 \
  >"$WORK/consumed.tsv" 2>"$WORK/consumer.err" || true

MIN_ACKED=$(( TOTAL_MSGS * 9 / 10 ))
if [[ "$MIN_ACKED" -lt 1 ]]; then MIN_ACKED=1; fi
python3 -O benchmarks/verify_history.py --self-test
python3 -O benchmarks/verify_history.py \
  --producer "$WORK/producer.jsonl" \
  --consumed "$WORK/consumed.tsv" \
  --min-acked "$MIN_ACKED" \
  --allow-indeterminate
echo "=== JEPSEN SOAK E2E PASSED (faults=$FAULTS_INJECTED) ==="
