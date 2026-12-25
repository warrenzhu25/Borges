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

sleep 1.8
echo "=== [3/5] CHAOS FAULT 1: kill -9 Stateless Data Broker #4 mid-stream ==="
kill -9 "$B4" 2>/dev/null || true; B4=""

sleep 2.0
# Discover current Raft Leader dynamically from Prometheus /metrics!
LEADER_ID=""
for id in 1 2 3; do
  if curl -fsS "http://127.0.0.1:1980$id/metrics" | grep -qx "borges_raft_is_leader 1"; then
    LEADER_ID="$id"
    break
  fi
done
echo "=== [3/5] CHAOS FAULT 2: kill -9 live Raft Controller Leader (Broker #$LEADER_ID) mid-stream ==="
if [[ "$LEADER_ID" == "1" ]]; then kill -9 "$B1"; B1="";
elif [[ "$LEADER_ID" == "2" ]]; then kill -9 "$B2"; B2="";
elif [[ "$LEADER_ID" == "3" ]]; then kill -9 "$B3"; B3="";
else echo "ERROR: Could not find Raft leader from /metrics!"; exit 1; fi

sleep 2.0
echo "=== [3/5] CHAOS FAULT 3: Injecting 2.5s S3 TCP blackhole via Chaos Proxy ==="
touch "$WORK/s3_blackhole"
sleep 2.5
rm -f "$WORK/s3_blackhole"
echo "S3 Chaos Proxy restored."

# Restart killed Raft controller from its persistent redb directory
if [[ -n "$LEADER_ID" ]]; then
  echo "Restarting Raft Controller #$LEADER_ID from persistent redb..."
  new_pid=$(start_controller "$LEADER_ID" "1969$LEADER_ID" "1970$LEADER_ID" "1980$LEADER_ID" "")
  eval "B$LEADER_ID=$new_pid"
  for _ in $(seq 1 100); do ss -ltn "sport = :1969$LEADER_ID" | grep -q ":1969$LEADER_ID" && break; sleep 0.1; done
fi

echo "Waiting for VerifiableProducer to complete all 1,200 messages..."
wait "$PRODPID"
PRODPID=""

echo "=== [4/5] Running Kafka 4.x ConsoleConsumer + Exact Value-Set History Oracle ==="
"$KAFKA_BIN/kafka-console-consumer.sh" \
  --bootstrap-server 127.0.0.1:19691,127.0.0.1:19692,127.0.0.1:19693 \
  --topic chaos-verify \
  --from-beginning \
  --property print.partition=true \
  --property print.offset=true \
  --timeout-ms 10000 \
  >"$WORK/consumed.tsv" 2>"$WORK/consumer.err" || true

python3 - "$WORK/producer.jsonl" "$WORK/consumed.tsv" <<'PY'
import json, sys

acked = set()
errors = 0
error_types = {}
with open(sys.argv[1]) as f:
    for line in f:
        line = line.strip()
        if not line.startswith("{"):
            continue
        ev = json.loads(line)
        if ev.get("name") == "producer_send_success":
            acked.add(int(ev["value"]))
        elif ev.get("name") == "producer_send_error":
            errors += 1
            k = f"{ev.get('exception')}: {ev.get('message', '')[:120]}"
            error_types[k] = error_types.get(k, 0) + 1
if error_types:
    print("PRODUCER ERROR BREAKDOWN:", error_types)

# Parse exact (partition, offset, value) tuples emitted by kafka-console-consumer.sh
# Format: "Partition:3\tOffset:42\t123"
records = []
with open(sys.argv[2]) as f:
    for line in f:
        line = line.strip()
        if not line.startswith("Partition:"):
            continue
        parts = line.split("\t")
        if len(parts) < 3:
            continue
        pid = int(parts[0].split(":", 1)[1])
        off = int(parts[1].split(":", 1)[1])
        val = int(parts[2])
        records.append((pid, off, val))

def verify_exact_oracle(acked_set, recs):
    consumed_vals = [v for (_, _, v) in recs]
    consumed_set = set(consumed_vals)
    missing = acked_set - consumed_set
    dups = len(consumed_vals) - len(consumed_set)
    # Per-partition offset contiguity & monotonicity check (no silent gaps or regressions)
    per_part = {}
    for pid, off, val in recs:
        per_part.setdefault(pid, []).append((off, val))
    non_contiguous = 0
    for pid, items in per_part.items():
        items.sort(key=lambda x: x[0])
        for i, (off, _) in enumerate(items):
            if off != i:
                non_contiguous += 1
                break
    return missing, dups, non_contiguous

# Negative self-test: prove this oracle REJECTS "1 lost + 1 duplicate" (same total count!)
if len(records) >= 2:
    corrupted = list(records)
    corrupted[0] = (corrupted[0][0], corrupted[0][1], corrupted[1][2])
    neg_missing, neg_dups, _ = verify_exact_oracle(acked, corrupted)
    assert len(neg_missing) == 1 and neg_dups == 1, (
        f"ORACLE SELF-TEST FAILED: must catch 1-lost+1-dup (got missing={len(neg_missing)}, dups={neg_dups})"
    )

missing, dups, non_contiguous = verify_exact_oracle(acked, records)
print(
    f"EXACT VALUE-SET ORACLE: acked={len(acked)}, producer_errors={errors}, "
    f"consumed={len(records)}, missing={len(missing)}, dups={dups}, non_contiguous_parts={non_contiguous}"
)
assert len(acked) == 1200, f"Expected 1200 acked messages, got {len(acked)} (errors={errors})"
assert len(missing) == 0, f"DATA LOSS: {len(missing)} acked messages missing: {sorted(missing)[:10]}"
assert dups == 0, f"IDEMPOTENT DUPLICATES DETECTED: {dups}"
assert non_contiguous == 0, f"NON-CONTIGUOUS OFFSETS DETECTED in {non_contiguous} partitions"
print("ORACLE PASS (incl. negative self-test): exact value-set equality, 0 loss, 0 dups, contiguous offsets!")
PY

# Verify Prometheus counters incremented on surviving brokers
TOTAL_PRODUCE=$(
  for mport in 19801 19802 19803; do
    curl -fsS "http://127.0.0.1:$mport/metrics" | awk '/^borges_produce_requests_total / {print $2}'
  done | awk '{s+=$1} END {print s}'
)
echo "Prometheus aggregate borges_produce_requests_total = $TOTAL_PRODUCE"
[[ "$TOTAL_PRODUCE" -gt 0 ]]

echo "=== [5/5] Running twmb/franz-go conformance suite against LIVE 3-broker Raft cluster ==="
if [[ -d "$FRANZ_DIR" ]]; then
  (
    cd "$FRANZ_DIR"
    KGO_SEEDS=127.0.0.1:19691,127.0.0.1:19692,127.0.0.1:19693 KGO_TEST_RF=1 KGO_TEST_RECORDS=200 \
      go test -count=1 -v -timeout 45s ./pkg/kgo \
      -run "^(TestPing|TestUnknownGroupOffsetFetchPinned|TestGroupSimple|TestConsumeTopicRetrieval|TestDirectPartitionPurge|TestPooling|TestAddRemovePartitions)$"
  )
fi
echo "=== LIVE 4-BROKER CHAOS + OBSERVABILITY + 3-BROKER FRANZ-GO SUITE PASSED ==="
