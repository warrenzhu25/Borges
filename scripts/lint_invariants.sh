#!/usr/bin/env bash
# Fast (~1s) static guardrail for Borges shell harnesses, Rust determinism attributes,
# and E2E oracle self-tests.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

fail=0

# 1. Discover all tracked shell scripts recursively across the repo.
mapfile -t SH_FILES < <(git ls-files '*.sh')
if [[ "${#SH_FILES[@]}" -eq 0 ]]; then
  echo "FAIL: no shell scripts found" >&2
  exit 1
fi

for f in "${SH_FILES[@]}"; do
  if ! head -n 30 "$f" | grep -qE '^set -euo pipefail$'; then
    echo "FAIL: $f is missing 'set -euo pipefail' in top 30 lines" >&2
    fail=1
  fi
  if grep -nE '^\s*set\s+\+[a-z]*[eu]|^\s*set\s+\+o\s+pipefail' "$f" >/dev/null; then
    echo "FAIL: $f disables strict error handling (set +e/+u/+o pipefail)" >&2
    fail=1
  fi
  if ! bash -n "$f"; then
    echo "FAIL: $f failed bash -n syntax check" >&2
    fail=1
  fi
  # Prevent silent false-green skips (`SKIP:` with `exit 0`).
  if grep -niE '(echo|printf)[[:space:]]+["'\'']SKIP:' "$f" >/dev/null && grep -nE '^\s*exit\s+0(\s|#|$)' "$f" >/dev/null; then
    echo "FAIL: $f contains a silent SKIP + exit 0 false-green pattern" >&2
    fail=1
  fi
done

# 2. Prevent bypassing Clippy determinism denials in crates/.
grep_rc=0
grep -rnE '#\[allow\(clippy::disallowed_(types|methods)' crates/ >/dev/null || grep_rc=$?
if [[ "$grep_rc" -eq 0 ]]; then
  echo "FAIL: found #[allow(clippy::disallowed_*)] bypass in crates/" >&2
  fail=1
elif [[ "$grep_rc" -gt 1 ]]; then
  echo "FAIL: grep failed scanning crates/ (exit=$grep_rc)" >&2
  fail=1
fi

# 3. Run shellcheck if available (pre-installed on GitHub Actions ubuntu-latest).
if command -v shellcheck >/dev/null 2>&1; then
  shellcheck -S warning "${SH_FILES[@]}" || fail=1
elif [[ "${CI:-}" == "true" ]]; then
  echo "FAIL: shellcheck not found in CI environment" >&2
  fail=1
else
  echo "WARN: shellcheck not installed locally; skipping shellcheck (enforced in CI)" >&2
fi

# 4. Run shared E2E history verifier unit + CLI self-test under -O (strips Python assert).
python3 -O benchmarks/verify_history.py --self-test || fail=1

if [[ "$fail" -ne 0 ]]; then
  exit 1
fi
echo "OK: lint_invariants.sh passed (${#SH_FILES[@]} shell scripts checked)"
