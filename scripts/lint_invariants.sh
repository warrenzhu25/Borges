#!/usr/bin/env bash
# Fast (~1s) static guardrail for Borges shell harnesses and CI scripts.
# Rust determinism invariants (`HashMap`, `SystemTime::now`, `Instant::now`) are
# enforced at AST level via `crates/borges-storage/clippy.toml` + `#[deny(...)]`.
set -euo pipefail

fail=0

# 1. Every shell script under benchmarks/ and scripts/ must enforce strict mode.
for f in benchmarks/*.sh scripts/*.sh; do
  if ! head -n 30 "$f" | grep -qE '^set -euo pipefail$'; then
    echo "FAIL: $f is missing 'set -euo pipefail' in top 30 lines" >&2
    fail=1
  fi
  if ! bash -n "$f"; then
    echo "FAIL: $f failed bash -n syntax check" >&2
    fail=1
  fi
  # 2. Prevent silent false-green skips (`SKIP: ...` followed by `exit 0`).
  if grep -nE 'echo "SKIP:' "$f" >/dev/null && grep -nE '^\s*exit 0\s*$' "$f" >/dev/null; then
    echo "FAIL: $f contains a silent SKIP + exit 0 false-green pattern" >&2
    fail=1
  fi
done

# 3. Run shellcheck if available (pre-installed on GitHub Actions ubuntu-latest).
if command -v shellcheck >/dev/null 2>&1; then
  shellcheck -S warning benchmarks/*.sh scripts/*.sh || fail=1
elif [[ "${CI:-}" == "true" ]]; then
  echo "FAIL: shellcheck not found in CI environment" >&2
  fail=1
fi

# 4. Run shared E2E history verifier negative self-test (<0.05s).
python3 benchmarks/verify_history.py --self-test || fail=1

if [[ "$fail" -ne 0 ]]; then
  exit 1
fi
echo "OK: lint_invariants.sh passed"
