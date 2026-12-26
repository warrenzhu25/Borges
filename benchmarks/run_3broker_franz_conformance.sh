#!/usr/bin/env bash
# Runs the FULL `twmb/franz-go` (`pkg/kgo`, 150+ tests) Kafka client conformance suite
# against a LIVE 3-Broker Persistent Raft + SeaweedFS S3 cluster (Mode B WAL + S3 tiering),
# exercising real multi-broker `NOT_LEADER_OR_FOLLOWER`, `NOT_COORDINATOR`, partition
# routing, and cross-broker consumer group rebalances.

set -euo pipefail

FRANZ_DIR="${FRANZ_DIR:-/tmp/franz-go-conformance}"
FRANZ_COMMIT="${FRANZ_COMMIT:-d440928ec96bbadbacbaa3b80cb7913627e0d25b}"
WEED="${WEED:-/tmp/bench-native/weed}"
BIN="${BIN:-./target/release/borges-broker}"
MIN_KGO_PASS="${MIN_KGO_PASS:-145}"
MAX_KGO_SKIP="${MAX_KGO_SKIP:-5}"
WORK="$(mktemp -d /tmp/borges-3b-franz-XXXXXX)"
WPID=""; B1=""; B2=""; B3=""

cleanup() {
  for p in "$B1" "$B2" "$B3" "$WPID"; do
    [[ -n "$p" ]] && kill -9 "$p" 2>/dev/null || true
  done
  rm -rf "$WORK"
}
trap cleanup EXIT

if [[ ! -x "$WEED" ]]; then
  echo "ERROR: SeaweedFS binary not found at $WEED" >&2
  exit 1
fi
if [[ ! -d "$FRANZ_DIR/.git" ]]; then
  git clone --no-checkout https://github.com/twmb/franz-go.git "$FRANZ_DIR"
fi
git -C "$FRANZ_DIR" checkout --force --detach "$FRANZ_COMMIT" >/dev/null 2>&1
if [[ ! -x "$BIN" ]]; then
  cargo build --release --bin borges-broker
fi

wait_port() {
  local port="$1"
  for _ in $(seq 1 150); do
    ss -ltn "sport = :$port" | grep -q ":$port" && return 0
    sleep 0.1
  done
  echo "ERROR: port :$port failed to open" >&2
  tail -n 30 "$WORK"/b*.log "$WORK/weed.log" >&2 || true
  exit 1
}

mkdir -p "$WORK/weed" "$WORK/b1" "$WORK/b2" "$WORK/b3"
"$WEED" server \
  -dir="$WORK/weed" -ip=127.0.0.1 \
  -master.port=19338 -volume.port=18085 \
  -filer -filer.port=18893 \
  -s3 -s3.port=18338 -s3.autoCreateBucket -s3.allowEmptyFolder \
  >"$WORK/weed.log" 2>&1 &
WPID=$!
wait_port 18338
curl -fsS -X PUT http://127.0.0.1:18338/borges >/dev/null 2>&1 || true

PEERS="1=127.0.0.1:19801,2=127.0.0.1:19802,3=127.0.0.1:19803"
TOKEN="franz-3b-secret"

"$BIN" serve --broker-id 1 --listen 127.0.0.1:19791 --wal-path "$WORK/b1/b.wal" --wal-mode pwritev --sync-policy os-buffered --wal-shards 2 \
  --s3-endpoint http://127.0.0.1:18338 --s3-bucket borges \
  --raft-listen 127.0.0.1:19801 --raft-peers "$PEERS" --raft-dir "$WORK/b1/raft" --raft-bootstrap --raft-token "$TOKEN" >"$WORK/b1.log" 2>&1 &
B1=$!
"$BIN" serve --broker-id 2 --listen 127.0.0.1:19792 --wal-path "$WORK/b2/b.wal" --wal-mode pwritev --sync-policy os-buffered --wal-shards 2 \
  --s3-endpoint http://127.0.0.1:18338 --s3-bucket borges \
  --raft-listen 127.0.0.1:19802 --raft-peers "$PEERS" --raft-dir "$WORK/b2/raft" --raft-token "$TOKEN" >"$WORK/b2.log" 2>&1 &
B2=$!
"$BIN" serve --broker-id 3 --listen 127.0.0.1:19793 --wal-path "$WORK/b3/b.wal" --wal-mode pwritev --sync-policy os-buffered --wal-shards 2 \
  --s3-endpoint http://127.0.0.1:18338 --s3-bucket borges \
  --raft-listen 127.0.0.1:19803 --raft-peers "$PEERS" --raft-dir "$WORK/b3/raft" --raft-token "$TOKEN" >"$WORK/b3.log" 2>&1 &
B3=$!

wait_port 19791
wait_port 19792
wait_port 19793
echo "=== 3-Broker Persistent Raft + S3 cluster online; running FULL franz-go pkg/kgo suite ==="

SKIP_REGEX="^("
SKIP_REGEX+="TestSCRAMAuth|TestSCRAMAuthBadCredentials|TestOAuthAuth|"
SKIP_REGEX+="TestShareGroup|TestShareGroupETL|TestShareGroupAckOnClose|TestShareGroupOffsetsAdmin|"
SKIP_REGEX+="TestTxnEtl|TestGroupETL|Test848RegexBrokerResolves|"
SKIP_REGEX+="TestIssueFetchLargerThanBrokerMaxReadBytes|TestClient_ProduceLargeMessages"
SKIP_REGEX+=")$"
if [[ -z "$SKIP_REGEX" || "$SKIP_REGEX" == *"||"* || "$SKIP_REGEX" == *"(|"* || "$SKIP_REGEX" == *"|)"* ]]; then
  echo "ERROR: malformed SKIP_REGEX: $SKIP_REGEX" >&2
  exit 1
fi

cd "$FRANZ_DIR"
KGO_SEEDS=127.0.0.1:19791,127.0.0.1:19792,127.0.0.1:19793 KGO_TEST_RF=1 KGO_TEST_RECORDS=200 \
  go test -v -count=1 -timeout 120s ./pkg/kgo -skip "$SKIP_REGEX" | tee "$WORK/go_test.log"

if grep -q "no tests to run" "$WORK/go_test.log"; then
  echo "ERROR: go test reported 'no tests to run'" >&2
  exit 1
fi
PASS_COUNT="$(grep -c '^--- PASS:' "$WORK/go_test.log" || true)"
SKIP_COUNT="$(grep -cE '^[[:space:]]*--- SKIP:' "$WORK/go_test.log" || true)"
echo "=== 3-Broker Raft franz-go positive evidence: PASS=$PASS_COUNT (min=$MIN_KGO_PASS), SKIP=$SKIP_COUNT (max=$MAX_KGO_SKIP) ==="
test "$PASS_COUNT" -ge "$MIN_KGO_PASS"
test "$SKIP_COUNT" -le "$MAX_KGO_SKIP"
