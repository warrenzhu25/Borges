#!/usr/bin/env bash
# Shared E2E harness helpers for Borges multi-node cluster, chaos, and conformance scripts.
set -euo pipefail

# Always rebuild `borges-broker` in release mode (fast no-op when up to date) so stale
# binaries never mask CLI flag or code regressions.
ensure_broker_bin() {
  if [[ "${BORGES_SKIP_BUILD:-0}" != "1" ]]; then
    cargo build --release --bin borges-broker
  fi
}

# Wait for TCP port `$1` owned by child PID `$2` (`$3` label, `$4` log file, optional `$5` max ticks).
# Fails hard if the child exits prematurely or times out.
wait_port_ready_pid() {
  local port="$1" pid="$2" label="$3" logfile="${4:-}" max_ticks="${5:-100}"
  for _ in $(seq 1 "$max_ticks"); do
    if ! kill -0 "$pid" 2>/dev/null; then
      echo "ERROR: $label (pid=$pid) exited before listening on :$port" >&2
      [[ -n "$logfile" && -f "$logfile" ]] && tail -n 30 "$logfile" >&2
      return 1
    fi
    if ss -ltn "sport = :$port" | grep -q ":$port"; then
      return 0
    fi
    sleep 0.1
  done
  echo "ERROR: timed out waiting for $label (pid=$pid) on :$port" >&2
  [[ -n "$logfile" && -f "$logfile" ]] && tail -n 30 "$logfile" >&2
  return 1
}

# Start a local SeaweedFS S3 server, wait until ready, create the `borges` bucket,
# and store its PID into the variable named by `$6`.
start_seaweedfs() {
  local work="$1" mport="$2" vport="$3" fport="$4" s3port="$5" pid_var="$6"
  mkdir -p "$work/weed"
  "${WEED:-/tmp/bench-native/weed}" server \
    -dir="$work/weed" -ip=127.0.0.1 \
    -master.port="$mport" -volume.port="$vport" \
    -filer -filer.port="$fport" \
    -s3 -s3.port="$s3port" -s3.autoCreateBucket -s3.allowEmptyFolder \
    >"$work/weed.log" 2>&1 &
  local wpid=$!
  printf -v "$pid_var" '%s' "$wpid"
  wait_port_ready_pid "$s3port" "$wpid" "seaweedfs-s3" "$work/weed.log" 100
  curl -fsS -X PUT "http://127.0.0.1:$s3port/borges" >/dev/null 2>&1 || true
}
