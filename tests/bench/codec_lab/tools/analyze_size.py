#!/usr/bin/env python3
"""Summarize a codec_lab size pass: per dataset and value class, totals per arm, auto against the per-column best
(oracle), how often each arm is the smallest, and auto's encode cost."""
import csv
import statistics
import sys
from collections import defaultdict


def value_class(type_name):
    t = type_name.upper()
    if t.startswith("VARCHAR") or t.startswith("BLOB"):
        return "text"
    if t in ("FLOAT", "DOUBLE") or t.startswith("DECIMAL"):
        return "float/decimal"
    if t.startswith("TIMESTAMP") or t in ("DATE", "TIME", "INTERVAL"):
        return "temporal"
    if t == "BOOLEAN":
        return "bool"
    return "integer"


def main(path, arm_filter=None):
    columns = defaultdict(dict)
    meta = {}
    for row in csv.DictReader(open(path)):
        if row["error"] or not row["bytes"]:
            continue
        key = (row["dataset"], row["table"], row["column"])
        size = int(row["bytes"]) + int(row["validity_bytes"] or 0)
        columns[key][row["arm"]] = (size, float(row["encode_ns_row"] or 0), row["chosen"])
        meta[key] = (row["type"], int(row["rows"]), int(row["raw_bytes"] or 0), int(row["distinct"] or 0))
    groups = defaultdict(list)
    for key, arms in columns.items():
        if "auto" not in arms:
            continue
        groups[(key[0], value_class(meta[key][0]))].append(key)
        groups[("ALL", value_class(meta[key][0]))].append(key)
    for (dataset, klass) in sorted(groups):
        keys = groups[(dataset, klass)]
        raw = sum(meta[k][2] for k in keys)
        auto = sum(columns[k]["auto"][0] for k in keys)
        best = sum(min(v[0] for v in columns[k].values()) for k in keys)
        ratios = [columns[k]["auto"][0] / max(1, min(v[0] for v in columns[k].values())) for k in keys]
        wins = defaultdict(int)
        win_bytes = defaultdict(int)
        for k in keys:
            arm, (size, _, _) = min(columns[k].items(), key=lambda kv: (kv[1][0], kv[0] != "auto"))
            wins[arm] += 1
            win_bytes[arm] += size
        enc_auto = statistics.median(columns[k]["auto"][1] for k in keys)
        print(f"== {dataset} / {klass}: {len(keys)} columns, raw {raw / 1e6:.1f} MB, auto {auto / 1e6:.2f} MB "
              f"(x{raw / max(1, auto):.2f}), per-column best {best / 1e6:.2f} MB (auto +{(auto / max(1, best) - 1) * 100:.1f}%)")
        print(f"   auto/best per column: median {statistics.median(ratios):.3f}, p90 "
              f"{sorted(ratios)[int(len(ratios) * 0.9) - 1 if len(ratios) > 1 else 0]:.3f}, max {max(ratios):.2f}; "
              f"within 5%: {sum(r <= 1.05 for r in ratios) * 100 / len(ratios):.0f}%; auto encode median {enc_auto:.1f} ns/row")
        top = sorted(wins.items(), key=lambda kv: -kv[1])[:8]
        print("   smallest arm (columns): " + ", ".join(f"{a} {n}" for a, n in top))


if __name__ == "__main__":
    main(sys.argv[1])
