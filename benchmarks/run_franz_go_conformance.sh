#!/usr/bin/env bash
# Runs the FULL `twmb/franz-go` (`pkg/kgo`, 140+ tests) Kafka client conformance
# suite against a live Borges broker using an EXPLICIT documented `-skip` list
# (never a cherry-picked allowlist).

set -euo pipefail

FRANZ_DIR="${FRANZ_DIR:-/tmp/franz-go-conformance}"
FRANZ_COMMIT="${FRANZ_COMMIT:-d440928ec96bbadbacbaa3b80cb7913627e0d25b}"
MIN_KGO_PASS="${MIN_KGO_PASS:-145}"
MAX_KGO_SKIP="${MAX_KGO_SKIP:-5}"
BIN="./target/release/borges-broker"
WORK="$(mktemp -d /tmp/borges-franz-e2e-XXXXXX)"
BPID=""

cleanup() {
  [[ -n "$BPID" ]] && kill -9 "$BPID" 2>/dev/null || true
  rm -rf "$WORK"
}
trap cleanup EXIT

if [[ ! -d "$FRANZ_DIR/.git" ]]; then
  git clone --no-checkout https://github.com/twmb/franz-go.git "$FRANZ_DIR"
fi
git -C "$FRANZ_DIR" checkout --force --detach "$FRANZ_COMMIT" >/dev/null 2>&1

if [[ ! -x "$BIN" ]]; then
  cargo build --release --bin borges-broker
fi

"$BIN" serve --listen 127.0.0.1:19492 --wal-path "$WORK/b.wal" --wal-mode pwritev --sync-policy os-buffered >"$WORK/b.log" 2>&1 &
BPID=$!
for _ in $(seq 1 50); do ss -ltn "sport = :19492" | grep -q ":19492" && break; sleep 0.1; done
ss -ltn "sport = :19492" | grep -q ":19492" || { echo "ERROR: borges-broker failed to listen on :19492" >&2; tail -n 30 "$WORK/b.log" >&2 || true; exit 1; }

# Explicit documented skip-list (every skipped test is a deliberate non-goal):
# - SCRAM/OAuth: SASL/SCRAM & OAuth deferred (Borges implements SASL/PLAIN + TLS)
# - ShareGroup*: KIP-932 Share Groups (not implemented)
# - TxnEtl: Kafka Transactions / EOS (explicitly deferred out of scope)
# - GroupETL / 848Regex*: KIP-848 ConsumerGroupHeartbeat / multi-broker heavy ETL harness
# - FetchLargerThanBrokerMaxReadBytes / ProduceLargeMessages: broker max-read-bytes > 64MiB config test
SKIP_REGEX="^("
SKIP_REGEX+="TestSCRAMAuth|TestSCRAMAuthBadCredentials|TestOAuthAuth|"
SKIP_REGEX+="TestShareGroup|TestShareGroupETL|TestShareGroupAckOnClose|TestShareGroupOffsetsAdmin|"
SKIP_REGEX+="TestTxnEtl|TestGroupETL|Test848RegexBrokerResolves|"
SKIP_REGEX+="TestIssueFetchLargerThanBrokerMaxReadBytes|TestClient_ProduceLargeMessages"
SKIP_REGEX+=")$"

if [[ -z "$SKIP_REGEX" || "$SKIP_REGEX" == *"||"* || "$SKIP_REGEX" == *"(|"* || "$SKIP_REGEX" == *"|)"* ]]; then
  echo "ERROR: malformed SKIP_REGEX would silently match all tests: $SKIP_REGEX" >&2
  exit 1
fi

cd "$FRANZ_DIR"
KGO_SEEDS=127.0.0.1:19492 KGO_TEST_RF=1 KGO_TEST_RECORDS=200 \
  go test -v -count=1 -timeout 90s ./pkg/kgo -skip "$SKIP_REGEX" | tee "$WORK/go_test.log"

if grep -q "no tests to run" "$WORK/go_test.log"; then
  echo "ERROR: go test reported 'no tests to run' (false-green guard triggered)" >&2
  exit 1
fi

PASS_COUNT="$(grep -c '^--- PASS:' "$WORK/go_test.log" || true)"
SKIP_COUNT="$(grep -cE '^[[:space:]]*--- SKIP:' "$WORK/go_test.log" || true)"
echo "=== franz-go positive evidence: PASS=$PASS_COUNT (min=$MIN_KGO_PASS), SKIP=$SKIP_COUNT (max=$MAX_KGO_SKIP) ==="

if [[ "$PASS_COUNT" -lt "$MIN_KGO_PASS" ]]; then
  echo "ERROR: franz-go PASS_COUNT=$PASS_COUNT < MIN_KGO_PASS=$MIN_KGO_PASS" >&2
  exit 1
fi
if [[ "$SKIP_COUNT" -gt "$MAX_KGO_SKIP" ]]; then
  echo "ERROR: franz-go SKIP_COUNT=$SKIP_COUNT > MAX_KGO_SKIP=$MAX_KGO_SKIP (skiplist drift)" >&2
  exit 1
fi
