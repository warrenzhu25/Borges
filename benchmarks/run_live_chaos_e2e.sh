#!/usr/bin/env bash
# Live 4-Broker Chaos & Observability Harness:
# - 3 Raft Controllers + 1 Stateless Data Broker + SeaweedFS S3 behind a TCP Chaos Proxy
# - Official Apache Kafka 4.x `kafka-verifiable-producer.sh` & `kafka-verifiable-consumer.sh`
# - Live faults during continuous Mode A (`RPO=0`, idempotent) writes:
#     1. `kill -9` Stateless Partition Owner (#4)
#     2. `kill -9` live Raft Controller Leader (discovered via `/metrics`)
#     3. 2.5s S3 TCP blackhole + recovery via Chaos Proxy
# - Oracle asserts: 0 lost acked records, 0 out-of-order offsets, 0 idempotent duplicates.
# - Also runs `twmb/franz-go` conformance suite against the live 3-broker Raft cluster.

set -euo pipefail
shopt -s inherit_errexit

KAFKA_BIN="${KAFKA_BIN:-/tmp/bench-native/kafka/bin}"
WEED="${WEED:-/tmp/bench-native/weed}"
FRANZ_DIR="${FRANZ_DIR:-/tmp/franz-go-conformance}"
BIN="./target/release/borges-broker"
WORK="$(mktemp -d /tmp/borges-live-chaos-XXXXXX)"
WPID=""; PPID_PROXY=""; B1=""; B2=""; B3=""; B4=""; PRODPID=""

cleanup() {
  for p in "$PRODPID" "$B4" "$B1" "$B2" "$B3" "$PPID_PROXY" "$WPID"; do
    [[ -n "$p" ]] && kill -9 "$p" 2>/dev/null || true
  done
  rm -rf "$WORK"
}
trap cleanup EXIT

if [[ ! -x "$BIN" ]]; then
  cargo build --release --bin borges-broker
fi

mkdir -p "$WORK/weed" "$WORK/b1" "$WORK/b2" "$WORK/b3" "$WORK/b4"

# 1. Start SeaweedFS S3 on 18338
"$WEED" server \
  -dir="$WORK/weed" -ip=127.0.0.1 \
  -master.port=19338 -volume.port=18088 \
  -filer -filer.port=18898 \
  -s3 -s3.port=18338 -s3.autoCreateBucket -s3.allowEmptyFolder \
  >"$WORK/weed.log" 2>&1 &
WPID=$!
for _ in $(seq 1 80); do ss -ltn "sport = :18338" | grep -q ":18338" && break; sleep 0.1; done
curl -fsS -X PUT http://127.0.0.1:18338/borges >/dev/null 2>&1 || true

# 2. Start lightweight Python TCP Chaos Proxy (18339 -> 18338) for S3 outage injection
python3 - "$WORK/s3_blackhole" >"$WORK/proxy.log" 2>&1 <<'PY' &
import asyncio, os, sys

flag = sys.argv[1]
active_writers = set()

async def pipe(reader, writer):
    try:
        while True:
            if os.path.exists(flag):
                break
            data = await reader.read(65536)
            if not data:
                break
            writer.write(data)
            await writer.drain()
    except Exception:
        pass
    finally:
        try:
            writer.close()
        except Exception:
            pass

async def handle(cr, cw):
    if os.path.exists(flag):
        cw.close()
        return
    try:
        ur, uw = await asyncio.open_connection("127.0.0.1", 18338)
    except Exception:
        cw.close()
        return
    active_writers.add(cw)
    active_writers.add(uw)
    try:
        await asyncio.gather(pipe(cr, uw), pipe(ur, cw))
    finally:
        active_writers.discard(cw)
        active_writers.discard(uw)

async def reaper():
    while True:
        await asyncio.sleep(0.05)
        if os.path.exists(flag):
            for w in list(active_writers):
                try:
                    w.close()
                except Exception:
                    pass

async def main():
    srv = await asyncio.start_server(handle, "127.0.0.1", 18339)
    asyncio.create_task(reaper())
    async with srv:
        await srv.serve_forever()

asyncio.run(main())
PY
PPID_PROXY=$!
for _ in $(seq 1 50); do ss -ltn "sport = :18339" | grep -q ":18339" && break; sleep 0.1; done

PEERS="1=127.0.0.1:19701,2=127.0.0.1:19702,3=127.0.0.1:19703"
CONTROLLERS="127.0.0.1:19701,127.0.0.1:19702,127.0.0.1:19703"
TOKEN="live-chaos-secret"

start_controller() {
  local id="$1" kport="$2" rport="$3" mport="$4" extra="${5:-}"
  "$BIN" serve --broker-id "$id" --listen "127.0.0.1:$kport" \
    --wal-path "$WORK/b$id/broker.wal" --wal-mode pwritev --sync-policy os-buffered --wal-shards 2 \
    --s3-endpoint http://127.0.0.1:18339 --s3-bucket borges --sync-s3-acks --s3-sync-coalesce-ms 10 \
    --raft-listen "127.0.0.1:$rport" --raft-peers "$PEERS" --raft-dir "$WORK/b$id/raft" \
    --raft-token "$TOKEN" --metrics-listen "127.0.0.1:$mport" $extra \
    >>"$WORK/b$id.log" 2>&1 &
  echo $!
}

B1=$(start_controller 1 19691 19701 19801 "--raft-bootstrap")
B2=$(start_controller 2 19692 19702 19802 "")
B3=$(start_controller 3 19693 19703 19803 "")

for port in 19691 19692 19693 19801 19802 19803; do
  for _ in $(seq 1 100); do ss -ltn "sport = :$port" | grep -q ":$port" && break; sleep 0.1; done
done

# Start Stateless Data Broker #4
"$BIN" serve --broker-id 4 --listen 127.0.0.1:19694 \
  --wal-path "$WORK/b4/broker.wal" --wal-mode pwritev --sync-policy os-buffered --wal-shards 2 \
  --s3-endpoint http://127.0.0.1:18339 --s3-bucket borges --sync-s3-acks --s3-sync-coalesce-ms 10 \
  --controller-addrs "$CONTROLLERS" --raft-token "$TOKEN" --metrics-listen 127.0.0.1:19804 \
  >"$WORK/b4.log" 2>&1 &
B4=$!
for port in 19694 19804; do
  for _ in $(seq 1 100); do ss -ltn "sport = :$port" | grep -q ":$port" && break; sleep 0.1; done
done

echo "=== [1/5] Verifying /healthz, /readyz, and Prometheus /metrics on all 4 brokers ==="
for mport in 19801 19802 19803 19804; do
  curl -fsS "http://127.0.0.1:$mport/healthz" | grep -qx "ok"
  curl -fsS "http://127.0.0.1:$mport/readyz" | grep -qx "ready"
  curl -fsS "http://127.0.0.1:$mport/metrics" | grep -q "borges_broker_lease_valid 1"
done
echo "All 4 brokers passed /healthz, /readyz, and /metrics checks."

"$KAFKA_BIN/kafka-topics.sh" --bootstrap-server 127.0.0.1:19691 --create --topic chaos-verify --partitions 8 --replication-factor 1 >/dev/null

# Prepare producer config with idempotence + acks=all + generous retry window across faults
cat >"$WORK/prod.properties" <<'EOF'
acks=all
enable.idempotence=true
retries=2147483647
delivery.timeout.ms=45000
request.timeout.ms=8000
retry.backoff.ms=150
reconnect.backoff.ms=100
linger.ms=10
compression.type=zstd
EOF

echo "=== [2/5] Starting Kafka 4.x VerifiableProducer (1,200 msgs, Mode A RPO=0, idempotent) ==="
"$KAFKA_BIN/kafka-verifiable-producer.sh" \
  --bootstrap-server 127.0.0.1:19691,127.0.0.1:19692,127.0.0.1:19693,127.0.0.1:19694 \
  --topic chaos-verify \
  --max-messages 1200 \
  --throughput 160 \
  --producer.config "$WORK/prod.properties" \
  >"$WORK/producer.jsonl" 2>"$WORK/producer.err" &
PRODPID=$!

# Wait until producer has genuinely started writing (>= 30 acks) before Fault 1.
for _ in $(seq 1 100); do
  [[ -f "$WORK/producer.jsonl" ]] && [[ "$(grep -c '"name":"producer_send_success"' "$WORK/producer.jsonl" || true)" -ge 30 ]] && break
  sleep 0.1
done
kill -0 "$B4" 2>/dev/null || { echo "ERROR: B4 died prematurely before Fault 1!" >&2; exit 1; }
kill -0 "$PRODPID" 2>/dev/null || { echo "ERROR: producer exited prematurely before Fault 1!" >&2; exit 1; }
echo "=== [3/5] CHAOS FAULT 1: kill -9 Stateless Data Broker #4 mid-stream ==="
kill -9 "$B4"; wait "$B4" 2>/dev/null || true; B4=""

sleep 1.5
# Discover current Raft Leader dynamically from Prometheus /metrics and verify NO split-brain!
LEADER_ID=""
LEADER_COUNT=0
for id in 1 2 3; do
  if curl -fsS "http://127.0.0.1:1980$id/metrics" | grep -qx "borges_raft_is_leader 1"; then
    LEADER_ID="$id"
    LEADER_COUNT=$((LEADER_COUNT + 1))
  fi
done
if [[ "$LEADER_COUNT" -ne 1 ]]; then
  echo "ERROR: expected exactly 1 Raft leader, found $LEADER_COUNT!" >&2
  exit 1
fi
echo "=== [3/5] CHAOS FAULT 2: kill -9 live Raft Controller Leader (Broker #$LEADER_ID) mid-stream ==="
if [[ "$LEADER_ID" == "1" ]]; then kill -9 "$B1"; wait "$B1" 2>/dev/null || true; B1="";
elif [[ "$LEADER_ID" == "2" ]]; then kill -9 "$B2"; wait "$B2" 2>/dev/null || true; B2="";
elif [[ "$LEADER_ID" == "3" ]]; then kill -9 "$B3"; wait "$B3" 2>/dev/null || true; B3="";
else echo "ERROR: Could not find Raft leader from /metrics!"; exit 1; fi

sleep 1.5
echo "=== [3/5] CHAOS FAULT 3: Injecting 2.5s S3 TCP blackhole via Chaos Proxy ==="
touch "$WORK/s3_blackhole"
sleep 0.4
ACKED_DURING_START="$(grep -c '"name":"producer_send_success"' "$WORK/producer.jsonl" || true)"
sleep 2.1
ACKED_DURING_END="$(grep -c '"name":"producer_send_success"' "$WORK/producer.jsonl" || true)"
rm -f "$WORK/s3_blackhole"
BLACKHOLE_DELTA=$((ACKED_DURING_END - ACKED_DURING_START))
echo "S3 Chaos Proxy restored (acks during S3 blackhole window: delta=$BLACKHOLE_DELTA)."
if [[ "$BLACKHOLE_DELTA" -gt 10 ]]; then
  echo "ERROR: Mode A fake-ACK suspected — $BLACKHOLE_DELTA acks succeeded during S3 blackhole!" >&2
  exit 1
fi

# Restart killed Raft controller from its persistent redb directory
if [[ -n "$LEADER_ID" ]]; then
  echo "Restarting Raft Controller #$LEADER_ID from persistent redb..."
  new_pid=$(start_controller "$LEADER_ID" "1969$LEADER_ID" "1970$LEADER_ID" "1980$LEADER_ID" "")
  eval "B$LEADER_ID=$new_pid"
  for _ in $(seq 1 100); do ss -ltn "sport = :1969$LEADER_ID" | grep -q ":1969$LEADER_ID" && break; sleep 0.1; done
  ss -ltn "sport = :1969$LEADER_ID" | grep -q ":1969$LEADER_ID" || { echo "ERROR: restarted controller #$LEADER_ID failed to open port!" >&2; exit 1; }
fi

echo "Waiting for VerifiableProducer to complete all 1,200 messages..."
wait "$PRODPID"
PRODPID=""

echo "=== [4/5] Running Kafka 4.x ConsoleConsumer + Exact Value-Set History Oracle ==="
"$KAFKA_BIN/kafka-console-consumer.sh" \
  --bootstrap-server 127.0.0.1:19691,127.0.0.1:19692,127.0.0.1:19693 \
  --topic chaos-verify \
  --from-beginning \
  --formatter-property print.partition=true \
  --formatter-property print.offset=true \
  --timeout-ms 10000 \
  >"$WORK/consumed.tsv" 2>"$WORK/consumer.err" || true

python3 -O benchmarks/verify_history.py --self-test
python3 -O benchmarks/verify_history.py \
  --producer "$WORK/producer.jsonl" \
  --consumed "$WORK/consumed.tsv" \
  --min-acked 900 \
  --allow-indeterminate

# Verify Prometheus counters incremented on surviving brokers
TOTAL_PRODUCE=$(
  for mport in 19801 19802 19803; do
    curl -fsS "http://127.0.0.1:$mport/metrics" | awk '/^borges_produce_requests_total / {print $2}'
  done | awk '{s+=$1} END {print s}'
)
echo "Prometheus aggregate borges_produce_requests_total = $TOTAL_PRODUCE"
[[ "$TOTAL_PRODUCE" -gt 0 ]]

echo "=== [5/5] Running twmb/franz-go conformance suite against LIVE 3-broker Raft cluster ==="
FRANZ_COMMIT="${FRANZ_COMMIT:-d440928ec96bbadbacbaa3b80cb7913627e0d25b}"
if [[ ! -d "$FRANZ_DIR/.git" ]]; then
  git clone --no-checkout https://github.com/twmb/franz-go.git "$FRANZ_DIR"
fi
git -C "$FRANZ_DIR" checkout --force --detach "$FRANZ_COMMIT" >/dev/null 2>&1
(
  cd "$FRANZ_DIR"
  KGO_SEEDS=127.0.0.1:19691,127.0.0.1:19692,127.0.0.1:19693 KGO_TEST_RF=1 KGO_TEST_RECORDS=200 \
    go test -count=1 -v -timeout 45s ./pkg/kgo \
    -run "^(TestPing|TestUnknownGroupOffsetFetchPinned|TestGroupSimple|TestConsumeTopicRetrieval|TestDirectPartitionPurge|TestPooling|TestAddRemovePartitions)$" \
    | tee "$WORK/franz_7.log"
)
if grep -q "no tests to run" "$WORK/franz_7.log"; then
  echo "ERROR: franz-go 7-test suite matched 0 tests!" >&2
  exit 1
fi
FRANZ7_PASS="$(grep -c '^--- PASS:' "$WORK/franz_7.log" || true)"
if [[ "$FRANZ7_PASS" -lt 7 ]]; then
  echo "ERROR: expected 7 franz-go tests to pass, got $FRANZ7_PASS" >&2
  exit 1
fi
echo "=== LIVE 4-BROKER CHAOS + OBSERVABILITY + 3-BROKER FRANZ-GO SUITE PASSED ($FRANZ7_PASS/7) ==="
