#!/usr/bin/env bash
# Multi-client librdkafka / kcat compatibility smoke test against a live Borges broker:
# verifies ApiVersions negotiation, Metadata, SASL/PLAIN, Produce (gzip/snappy/lz4/zstd),
# and exact round-trip Fetch via librdkafka (`kcat`).

set -euo pipefail

KCAT="$(command -v kcat || command -v kafkacat || true)"
if [[ -z "$KCAT" ]]; then
  echo "ERROR: kcat (librdkafka CLI) not found in PATH; install with 'apt-get install -y kcat'" >&2
  exit 1
fi

BIN="./target/release/borges-broker"
WORK="$(mktemp -d /tmp/borges-kcat-smoke-XXXXXX)"
BPID=""

cleanup() {
  [[ -n "$BPID" ]] && kill -9 "$BPID" 2>/dev/null || true
  rm -rf "$WORK"
}
trap cleanup EXIT

if [[ ! -x "$BIN" ]]; then
  cargo build --release --bin borges-broker
fi

"$BIN" serve --listen 127.0.0.1:19495 --wal-path "$WORK/b.wal" --wal-mode pwritev \
  --sync-policy os-buffered --sasl-users "alice:s3cr3t,bob:pw2" --sasl-admins "alice" \
  >"$WORK/b.log" 2>&1 &
BPID=$!
for _ in $(seq 1 50); do ss -ltn "sport = :19495" | grep -q ":19495" && break; sleep 0.1; done

AUTH_FLAGS=(-X security.protocol=SASL_PLAINTEXT -X sasl.mechanism=PLAIN -X sasl.username=alice -X sasl.password=s3cr3t)

echo "=== [1/4] kcat (librdkafka) Metadata & SASL/PLAIN positive check ==="
meta_out=$("$KCAT" -b 127.0.0.1:19495 "${AUTH_FLAGS[@]}" -L)
echo "$meta_out"
echo "$meta_out" | grep -q "1 brokers:" || { echo "ERROR: unexpected kcat metadata output" >&2; exit 1; }

echo "=== [2/4] kcat (librdkafka) SASL/PLAIN bad-password negative check ==="
BAD_AUTH_FLAGS=(-X security.protocol=SASL_PLAINTEXT -X sasl.mechanism=PLAIN -X sasl.username=alice -X sasl.password=wrong-pw)
if bad_out=$("$KCAT" -b 127.0.0.1:19495 "${BAD_AUTH_FLAGS[@]}" -L 2>&1); then
  echo "ERROR: kcat with wrong SASL password unexpectedly succeeded" >&2
  exit 1
fi
if ! echo "$bad_out" | grep -qiE "auth|sasl|failed"; then
  echo "ERROR: kcat bad-password failed for unexpected reason: $bad_out" >&2
  exit 1
fi

echo "=== [3/4] kcat (librdkafka) Produce across all 5 codecs ==="
for codec in none gzip snappy lz4 zstd; do
  printf "msg-%s-1\nmsg-%s-2\n" "$codec" "$codec" | \
    "$KCAT" -b 127.0.0.1:19495 "${AUTH_FLAGS[@]}" -t "kcat-$codec" -P -X "compression.codec=$codec"
done

echo "=== [4/4] kcat (librdkafka) Consume exact round-trip verification ==="
for codec in none gzip snappy lz4 zstd; do
  got=$("$KCAT" -b 127.0.0.1:19495 "${AUTH_FLAGS[@]}" -t "kcat-$codec" -C -o beginning -c 2 -e)
  expected=$(printf "msg-%s-1\nmsg-%s-2" "$codec" "$codec")
  if [[ "$got" != "$expected" ]]; then
    echo "MISMATCH on codec=$codec: got=[$got] expected=[$expected]" >&2
    exit 1
  fi
done
echo "=== kcat (librdkafka) 5-codec + SASL/PLAIN smoke PASSED ==="
