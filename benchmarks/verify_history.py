#!/usr/bin/env python3
"""Exact value-set + per-partition contiguous-offset verifier for Kafka E2E harnesses.

Supports both integer values (`kafka-verifiable-producer.sh`) and prefixed string values.
Run with `--self-test` to verify the oracle rejects loss, duplicates, phantom records,
offset gaps, and empty histories.
"""
import argparse
import json
import sys


def verify_records(acked_set, records, min_acked=1):
    """Returns a list of violation strings (empty list means PASS)."""
    violations = []
    if len(acked_set) < min_acked:
        violations.append(f"EMPTY_OR_SHORT_HISTORY: acked={len(acked_set)} < min_acked={min_acked}")

    consumed_vals = [v for (_, _, v) in records]
    consumed_set = set(consumed_vals)
    missing = acked_set - consumed_set
    unexpected = consumed_set - acked_set
    dups = len(consumed_vals) - len(consumed_set)

    if missing:
        violations.append(f"DATA_LOSS: {len(missing)} acked values missing (sample={sorted(missing)[:5]})")
    if dups > 0:
        violations.append(f"DUPLICATES: {dups} duplicate values detected")
    if unexpected:
        violations.append(f"PHANTOM_RECORDS: {len(unexpected)} unacked values consumed")

    per_part = {}
    for pid, off, val in records:
        per_part.setdefault(pid, []).append((off, val))
    for pid, items in per_part.items():
        items.sort(key=lambda x: x[0])
        for i, (off, _) in enumerate(items):
            if off != i:
                violations.append(f"OFFSET_GAP: partition {pid} expected offset {i}, got {off}")
                break
    return violations


def run_self_test():
    acked = {"0", "1", "2", "3"}
    good = [(0, 0, "0"), (0, 1, "1"), (1, 0, "2"), (1, 1, "3")]
    assert verify_records(acked, good, min_acked=4) == [], "valid control must pass"

    # 1. 1 lost + 1 duplicate (same total count — fools count-only checks!)
    v = verify_records(acked, [(0, 0, "0"), (0, 1, "0"), (1, 0, "2"), (1, 1, "3")], min_acked=4)
    assert any("DATA_LOSS" in x for x in v) and any("DUPLICATES" in x for x in v), v

    # 2. Per-partition offset gap
    v = verify_records(acked, [(0, 0, "0"), (0, 2, "1"), (1, 0, "2"), (1, 1, "3")], min_acked=4)
    assert any("OFFSET_GAP" in x for x in v), v

    # 3. Phantom/unacked value
    v = verify_records(acked, good + [(1, 2, "999")], min_acked=4)
    assert any("PHANTOM_RECORDS" in x for x in v), v

    # 4. Empty / short history
    v = verify_records(set(), [], min_acked=1)
    assert any("EMPTY_OR_SHORT_HISTORY" in x for x in v), v

    print("OK: verify_history.py --self-test passed (5/5 oracle checks)")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--self-test", action="store_true")
    ap.add_argument("--producer", action="append", default=[])
    ap.add_argument("--consumed")
    ap.add_argument("--min-acked", type=int, default=1)
    args = ap.parse_args()

    if args.self_test:
        run_self_test()
        return

    if not args.producer or not args.consumed:
        ap.error("--producer and --consumed are required unless --self-test is set")

    acked = set()
    errors = 0
    for path in args.producer:
        with open(path) as f:
            for line in f:
                line = line.strip()
                if not line.startswith("{"):
                    continue
                ev = json.loads(line)
                if ev.get("name") == "producer_send_success":
                    acked.add(str(ev["value"]))
                elif ev.get("name") == "producer_send_error":
                    errors += 1

    records = []
    with open(args.consumed) as f:
        for line in f:
            line = line.strip()
            if not line.startswith("Partition:"):
                continue
            parts = line.split("\t")
            if len(parts) < 3:
                continue
            records.append((int(parts[0].split(":", 1)[1]), int(parts[1].split(":", 1)[1]), parts[2]))

    violations = verify_records(acked, records, min_acked=args.min_acked)
    print(f"EXACT VALUE-SET ORACLE: acked={len(acked)}, producer_errors={errors}, consumed={len(records)}")
    if violations:
        for v in violations:
            print(f"ORACLE VIOLATION: {v}", file=sys.stderr)
        sys.exit(1)
    print("ORACLE PASS: exact value-set equality, 0 loss, 0 dups, 0 phantoms, contiguous offsets!")


if __name__ == "__main__":
    main()
