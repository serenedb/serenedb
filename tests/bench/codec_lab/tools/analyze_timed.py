#!/usr/bin/env python3
"""Summarize codec_lab timed passes: per value class, for every arm over the columns that arm applies to, the
compression ratio (raw / bytes) and the total time per row of scans, flattened scans, gathers, point reads, equality
filters and encoding (sums over columns, so large and small columns weigh by their rows)."""
import csv
import sys
from collections import defaultdict

from analyze_size import value_class

METRICS = ("scan_ns_row", "flat_ns_row", "gather_ns_row", "point_ns_row", "filter_eq_ns_row", "encode_ns_row")


def main(paths, only_classes=None):
    columns = defaultdict(dict)
    meta = {}
    for path in paths:
        for row in csv.DictReader(open(path)):
            if row["error"] or not row["bytes"]:
                continue
            key = (row["dataset"], row["table"], row["column"])
            columns[key][row["arm"]] = row
            meta[key] = (value_class(row["type"]), int(row["rows"]), int(row["raw_bytes"] or 0))
    by_class = defaultdict(list)
    for key in columns:
        by_class[meta[key][0]].append(key)
    for klass, keys in sorted(by_class.items()):
        if only_classes and klass not in only_classes:
            continue
        arms = sorted({a for k in keys for a in columns[k]})
        lines = []
        for arm in arms:
            ks = [k for k in keys if arm in columns[k]]
            if len(ks) < len(keys) * 0.5:
                continue
            raw = sum(meta[k][2] for k in ks)
            size = sum(int(columns[k][arm]["bytes"]) + int(columns[k][arm]["validity_bytes"] or 0) for k in ks)
            rows = sum(meta[k][1] for k in ks)
            totals = {m: sum(float(columns[k][arm][m] or 0) * meta[k][1] for k in ks) / rows for m in METRICS}
            lines.append((size / max(1, raw), arm, len(ks), raw / max(1, size), totals))
        print(f"== {klass}: {len(keys)} columns")
        print(f"   {'arm':<16}{'cols':>6}{'ratio':>8}{'scan':>8}{'flat':>8}{'gather':>8}{'point':>8}{'eq':>8}{'encode':>8}  (ns/row)")
        for _, arm, n, ratio, t in sorted(lines):
            print(f"   {arm:<16}{n:>6}{ratio:>8.2f}{t['scan_ns_row']:>8.2f}{t['flat_ns_row']:>8.2f}{t['gather_ns_row']:>8.1f}"
                  f"{t['point_ns_row']:>8.1f}{t['filter_eq_ns_row']:>8.2f}{t['encode_ns_row']:>8.1f}")


if __name__ == "__main__":
    main(sys.argv[1:])
