#!/usr/bin/env bash
# Runs the industry-standard `twmb/franz-go` Kafka client conformance tests
# against a live Borges broker process.

set -euo pipefail

FRANZ_DIR="${FRANZ_DIR:-/tmp/franz-go-conformance}"
BIN="./target/release/borges-broker"
WORK="$(mktemp -d /tmp/borges-franz-e2e-XXXXXX)"
BPID=""

cleanup() {
  [[ -n "$BPID" ]] && kill -9 "$BPID" 2>/dev/null || true
  rm -rf "$WORK"
}
trap cleanup EXIT

if [[ ! -d "$FRANZ_DIR" ]]; then
  git clone --depth 1 https://github.com/twmb/franz-go.git "$FRANZ_DIR"
fi

if [[ ! -x "$BIN" ]]; then
  cargo build --release --bin borges-broker
fi

"$BIN" serve --listen 127.0.0.1:19492 --wal-path "$WORK/b.wal" --wal-mode pwritev --sync-policy os-buffered >"$WORK/b.log" 2>&1 &
BPID=$!
for _ in $(seq 1 50); do ss -ltn "sport = :19492" | grep -q ":19492" && break; sleep 0.1; done

cd "$FRANZ_DIR"
KGO_SEEDS=127.0.0.1:19492 KGO_TEST_RF=1 KGO_TEST_RECORDS=200 \
  go test -count=1 -v -timeout 45s ./pkg/kgo \
  -run "^(TestPing|TestUnknownGroupOffsetFetchPinned|TestGroupSimple|TestConsumeTopicRetrieval|TestDirectPartitionPurge|TestPooling|TestAddRemovePartitions)$"
