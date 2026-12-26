#!/usr/bin/env python3
"""Exact (partition, offset, value) + contiguous-order verifier for Kafka E2E harnesses.

Enforces:
  1. Every acknowledged `(partition, offset, value)` from `producer_send_success` is
     present at the exact same `(partition, offset)` with the exact same `value`.
  2. Within each partition, consumed records arrive in strictly contiguous ascending
     order `0, 1, 2, ...` WITHOUT sorting first (catching out-of-order delivery,
     duplicate offsets, and offset gaps while allowing legal cross-partition interleaving).
  3. Three-state Jepsen history semantics `A <= R <= A U U` when `--allow-indeterminate`
     is enabled: acked values (A) must never be lost, indeterminate values (U) may appear
     at most once, and unrequested phantom values are always rejected.
  4. Strict consumer line parsing: malformed/corrupted lines fail instead of being skipped.

Run with `--self-test` to execute unit + end-to-end CLI positive and negative self-tests.
"""
import argparse
import json
import os
import subprocess
import sys
import tempfile


def require(cond, msg):
    """Unconditional assertion that cannot be stripped by `python -O`."""
    if not cond:
        raise RuntimeError(f"SELF-TEST FAILED: {msg}")


def parse_producer_files(paths):
    """Parses kafka-verifiable-producer JSONL files.

    Returns `(acked_set, acked_positions, indeterminate_set, errors)`.
    `acked_positions` maps `(partition, offset) -> value` when partition/offset are present.
    """
    acked = set()
    acked_positions = {}
    indeterminate = set()
    errors = 0
    for path in paths:
        with open(path, encoding="utf-8") as f:
            for lineno, raw in enumerate(f, 1):
                line = raw.strip()
                if not line.startswith("{"):
                    continue
                ev = json.loads(line)
                name = ev.get("name")
                if name == "producer_send_success":
                    val = str(ev["value"])
                    acked.add(val)
                    if "partition" not in ev or "offset" not in ev:
                        raise ValueError(
                            f"{path}:{lineno}: producer_send_success missing partition/offset: {ev!r}"
                        )
                    key = (int(ev["partition"]), int(ev["offset"]))
                    if key in acked_positions and acked_positions[key] != val:
                        raise ValueError(
                            f"{path}:{lineno}: conflicting producer ACK at {key}: "
                            f"{acked_positions[key]!r} vs {val!r}"
                        )
                    acked_positions[key] = val
                elif name == "producer_send_error":
                    errors += 1
                    if "value" in ev and ev["value"] is not None:
                        indeterminate.add(str(ev["value"]))
    # A value that later succeeded on retry is definitively Acked, not Indeterminate.
    indeterminate -= acked
    return acked, acked_positions, indeterminate, errors


def parse_consumed_file(path):
    """Parses `kafka-console-consumer.sh --property print.partition=true --property print.offset=true`.

    Returns `(records, parse_violations)`. Does NOT silently skip corrupted lines.
    """
    records = []
    violations = []
    with open(path, encoding="utf-8") as f:
        for lineno, raw in enumerate(f, 1):
            line = raw.rstrip("\r\n")
            if not line:
                violations.append(f"MALFORMED_CONSUMER_LINE: empty line at {path}:{lineno}")
                continue
            if line.startswith("Processed a total of "):
                continue
            if not line.startswith("Partition:"):
                violations.append(
                    f"MALFORMED_CONSUMER_LINE: unexpected line at {path}:{lineno}: {line[:80]!r}"
                )
                continue
            parts = line.split("\t")
            if len(parts) != 3:
                violations.append(
                    f"MALFORMED_CONSUMER_LINE: expected 3 tab-separated columns at {path}:{lineno}, "
                    f"got {len(parts)}: {line[:80]!r}"
                )
                continue
            try:
                p_prefix, p_num = parts[0].split(":", 1)
                o_prefix, o_num = parts[1].split(":", 1)
                if p_prefix != "Partition" or o_prefix != "Offset":
                    raise ValueError("bad prefix")
                pid = int(p_num)
                off = int(o_num)
            except ValueError:
                violations.append(
                    f"MALFORMED_CONSUMER_LINE: bad partition/offset header at {path}:{lineno}: {line[:80]!r}"
                )
                continue
            records.append((pid, off, parts[2]))
    return records, violations


def verify_records(
    acked_set,
    records,
    min_acked=1,
    acked_positions=None,
    indeterminate_set=None,
    allow_indeterminate=False,
    max_producer_errors=None,
    producer_errors=0,
    expected_partitions=None,
):
    """Returns a list of violation strings (empty list means PASS)."""
    violations = []
    if len(acked_set) < min_acked:
        violations.append(
            f"EMPTY_OR_SHORT_HISTORY: acked={len(acked_set)} < min_acked={min_acked}"
        )
    if max_producer_errors is not None and producer_errors > max_producer_errors:
        violations.append(
            f"PRODUCER_ERRORS_EXCEEDED: errors={producer_errors} > max={max_producer_errors}"
        )

    allowed_set = set(acked_set)
    if allow_indeterminate and indeterminate_set:
        allowed_set |= set(indeterminate_set)

    consumed_vals = [v for (_, _, v) in records]
    consumed_set = set(consumed_vals)
    missing = acked_set - consumed_set
    unexpected = consumed_set - allowed_set
    dups = len(consumed_vals) - len(consumed_set)

    if missing:
        violations.append(
            f"DATA_LOSS: {len(missing)} acked values missing (sample={sorted(missing)[:5]})"
        )
    if dups > 0:
        violations.append(f"DUPLICATES: {dups} duplicate values detected")
    if unexpected:
        violations.append(
            f"PHANTOM_RECORDS: {len(unexpected)} unacked values consumed (sample={sorted(unexpected)[:5]})"
        )

    consumed_positions = {}
    per_part_seen = {}
    per_part_expected_next = {}
    per_part_order_flagged = set()
    for pid, off, val in records:
        seen_offs = per_part_seen.setdefault(pid, set())
        if off in seen_offs:
            violations.append(f"DUPLICATE_OFFSET: partition {pid} duplicate offset {off}")
        else:
            seen_offs.add(off)
            consumed_positions[(pid, off)] = val

        expected_next = per_part_expected_next.get(pid, 0)
        if pid not in per_part_order_flagged:
            if off < expected_next:
                violations.append(
                    f"OUT_OF_ORDER_DELIVERY: partition {pid} expected offset {expected_next}, got {off}"
                )
                per_part_order_flagged.add(pid)
            elif off > expected_next:
                violations.append(
                    f"OFFSET_GAP: partition {pid} expected offset {expected_next}, got {off}"
                )
                per_part_order_flagged.add(pid)
            else:
                per_part_expected_next[pid] = expected_next + 1

    if acked_positions:
        mismatches = 0
        sample = []
        for (pid, off), expected_val in acked_positions.items():
            actual_val = consumed_positions.get((pid, off))
            if actual_val != expected_val:
                mismatches += 1
                if len(sample) < 5:
                    sample.append((pid, off, expected_val, actual_val))
        if mismatches > 0:
            violations.append(
                f"ACK_POSITION_MISMATCH: {mismatches} acked (partition, offset) mismatches "
                f"(sample={sample})"
            )

    if expected_partitions is not None and len(per_part_seen) < expected_partitions:
        violations.append(
            f"MISSING_PARTITIONS: observed {len(per_part_seen)} < expected {expected_partitions}"
        )

    return violations


def violation_tags(violations):
    return {v.split(":", 1)[0] for v in violations}


def run_self_test():
    acked = {"0", "1", "2", "3"}
    acked_pos = {(0, 0): "0", (0, 1): "1", (1, 0): "2", (1, 1): "3"}
    # Positive 1: legal cross-partition interleaving must PASS.
    interleaved = [(0, 0, "0"), (1, 0, "2"), (0, 1, "1"), (1, 1, "3")]
    require(
        verify_records(acked, interleaved, min_acked=4, acked_positions=acked_pos) == [],
        "legal cross-partition interleaving must pass",
    )

    # Positive 2 & 3: Indeterminate ACK (Jepsen A <= R <= A U U) — both present and absent pass.
    indet = {"4"}
    require(
        verify_records(
            acked,
            interleaved + [(1, 2, "4")],
            min_acked=4,
            acked_positions=acked_pos,
            indeterminate_set=indet,
            allow_indeterminate=True,
        )
        == [],
        "indeterminate record appearing once must pass",
    )
    require(
        verify_records(
            acked,
            interleaved,
            min_acked=4,
            acked_positions=acked_pos,
            indeterminate_set=indet,
            allow_indeterminate=True,
        )
        == [],
        "indeterminate record absent must pass",
    )

    # Negative 1: 1 lost + 1 duplicate (exact tag match).
    v = verify_records(
        acked, [(0, 0, "0"), (0, 1, "0"), (1, 0, "2"), (1, 1, "3")], min_acked=4
    )
    require(violation_tags(v) == {"DATA_LOSS", "DUPLICATES"}, f"neg1 got {v}")

    # Negative 2: Per-partition offset gap.
    v = verify_records(
        acked, [(0, 0, "0"), (0, 2, "1"), (1, 0, "2"), (1, 1, "3")], min_acked=4
    )
    require(violation_tags(v) == {"OFFSET_GAP"}, f"neg2 got {v}")

    # Negative 3: Out-of-order delivery within a partition (caught because we do NOT sort!).
    v = verify_records(
        acked, [(0, 1, "1"), (0, 0, "0"), (1, 0, "2"), (1, 1, "3")], min_acked=4
    )
    require(violation_tags(v) == {"OFFSET_GAP"}, f"neg3a got {v}")
    v = verify_records(
        {"0", "1", "2"},
        [(0, 0, "0"), (0, 1, "1"), (0, 0, "2")],
        min_acked=3,
    )
    require(
        violation_tags(v) == {"DUPLICATE_OFFSET", "OUT_OF_ORDER_DELIVERY"},
        f"neg3b got {v}",
    )

    # Negative 4: Same-partition FIFO swap (offsets 0,1 contiguous, values swapped!).
    v = verify_records(
        acked,
        [(0, 0, "1"), (0, 1, "0"), (1, 0, "2"), (1, 1, "3")],
        min_acked=4,
        acked_positions=acked_pos,
    )
    require(violation_tags(v) == {"ACK_POSITION_MISMATCH"}, f"neg4 got {v}")

    # Negative 5: Cross-partition drift (values swapped across partitions 0 and 1!).
    v = verify_records(
        acked,
        [(0, 0, "2"), (0, 1, "1"), (1, 0, "0"), (1, 1, "3")],
        min_acked=4,
        acked_positions=acked_pos,
    )
    require(violation_tags(v) == {"ACK_POSITION_MISMATCH"}, f"neg5 got {v}")

    # Negative 6: Phantom / unacked record (even when allow_indeterminate=True).
    v = verify_records(
        acked,
        interleaved + [(1, 2, "999")],
        min_acked=4,
        acked_positions=acked_pos,
        indeterminate_set=indet,
        allow_indeterminate=True,
    )
    require(violation_tags(v) == {"PHANTOM_RECORDS"}, f"neg6 got {v}")

    # Negative 7: Short (non-empty) history & producer error cap.
    v = verify_records({"0"}, [(0, 0, "0")], min_acked=2)
    require(violation_tags(v) == {"EMPTY_OR_SHORT_HISTORY"}, f"neg7a got {v}")
    v = verify_records(
        acked, interleaved, min_acked=4, max_producer_errors=0, producer_errors=1
    )
    require(violation_tags(v) == {"PRODUCER_ERRORS_EXCEEDED"}, f"neg7b got {v}")

    # Negative 8: End-to-end CLI subprocess tests (parser corruption + exit code 0 vs 1).
    script = os.path.abspath(__file__)
    with tempfile.TemporaryDirectory(prefix="borges-oracle-selftest-") as td:
        prod_path = os.path.join(td, "prod.jsonl")
        good_cons = os.path.join(td, "good.tsv")
        corrupt_cons = os.path.join(td, "corrupt.tsv")
        with open(prod_path, "w", encoding="utf-8") as f:
            f.write('{"name":"producer_send_success","partition":0,"offset":0,"value":"a"}\n')
            f.write('{"name":"producer_send_success","partition":1,"offset":0,"value":"b"}\n')
        with open(good_cons, "w", encoding="utf-8") as f:
            f.write("Partition:0\tOffset:0\ta\nPartition:1\tOffset:0\tb\nProcessed a total of 2 messages\n")
        with open(corrupt_cons, "w", encoding="utf-8") as f:
            # Extra tab corruption AND stray garbage line must BOTH be rejected!
            f.write("Partition:0\tOffset:0\ta\tCORRUPT\nGARBAGE_LINE\nPartition:1\tOffset:0\tb\n")

        r_ok = subprocess.run(
            [sys.executable, script, "--producer", prod_path, "--consumed", good_cons, "--min-acked", "2"],
            capture_output=True,
            text=True,
        )
        require(r_ok.returncode == 0, f"CLI valid case failed: {r_ok.stderr}")

        r_bad = subprocess.run(
            [sys.executable, "-O", script, "--producer", prod_path, "--consumed", corrupt_cons, "--min-acked", "2"],
            capture_output=True,
            text=True,
        )
        require(r_bad.returncode != 0, "CLI corrupt consumer output MUST fail with non-zero exit")
        require(
            "MALFORMED_CONSUMER_LINE" in r_bad.stderr,
            f"CLI corrupt consumer output missing tag: {r_bad.stderr}",
        )

        # 13. Producer ACK missing partition/offset MUST fail (never silently downgrade to value-only).
        missing_coord_prod = os.path.join(td, "missing_coord_prod.jsonl")
        with open(missing_coord_prod, "w", encoding="utf-8") as f:
            f.write('{"name":"producer_send_success","value":"a"}\n')
        r_missing = subprocess.run(
            [sys.executable, "-O", script, "--producer", missing_coord_prod, "--consumed", good_cons, "--min-acked", "1"],
            capture_output=True,
            text=True,
        )
        require(r_missing.returncode != 0, "ACK missing partition/offset MUST fail")

    print("OK: verify_history.py --self-test passed (13/13 unit + CLI oracle checks)")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--self-test", action="store_true")
    ap.add_argument("--producer", action="append", default=[])
    ap.add_argument("--consumed")
    ap.add_argument("--min-acked", type=int, default=1)
    ap.add_argument("--max-producer-errors", type=int, default=None)
    ap.add_argument("--allow-indeterminate", action="store_true")
    ap.add_argument("--expected-partitions", type=int, default=None)
    args = ap.parse_args()

    if args.self_test:
        run_self_test()
        return

    if not args.producer or not args.consumed:
        ap.error("--producer and --consumed are required unless --self-test is set")
    if args.min_acked < 0:
        ap.error("--min-acked must be >= 0")

    acked, acked_positions, indeterminate, errors = parse_producer_files(args.producer)
    records, parse_violations = parse_consumed_file(args.consumed)

    violations = parse_violations + verify_records(
        acked,
        records,
        min_acked=args.min_acked,
        acked_positions=acked_positions,
        indeterminate_set=indeterminate,
        allow_indeterminate=args.allow_indeterminate,
        max_producer_errors=args.max_producer_errors,
        producer_errors=errors,
        expected_partitions=args.expected_partitions,
    )
    print(
        f"EXACT VALUE-SET ORACLE: acked={len(acked)}, acked_pos={len(acked_positions)}, "
        f"indeterminate={len(indeterminate)}, producer_errors={errors}, consumed={len(records)}"
    )
    if violations:
        for v in violations:
            print(f"ORACLE VIOLATION: {v}", file=sys.stderr)
        sys.exit(1)
    print(
        "ORACLE PASS: exact (partition, offset, value) parity, 0 loss, 0 dups, 0 phantoms, contiguous FIFO order!"
    )


if __name__ == "__main__":
    main()
