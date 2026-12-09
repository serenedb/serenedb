#!/usr/bin/env python3
"""Gather costs per arm: total size and ns per gathered row at each density (50%, 10%, 1%, 0.1%, 0.01% of rows),
weighted by column rows, over the columns every listed file has for that arm; optionally one value class only.

usage: gather.py CSV... [--class text|integer|float/decimal|temporal]
"""
import argparse
import csv
import os
import sys
from collections import defaultdict

sys.path.insert(0, os.path.dirname(__file__))
from analyze_size import value_class  # noqa: E402

DENSITIES = ("gather_50", "gather_10", "gather_1", "gather_01", "gather_001")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("files", nargs="+")
    p.add_argument("--class", dest="klass", default="")
    args = p.parse_args()
    cols, rows = defaultdict(dict), {}
    for path in args.files:
        for r in csv.DictReader(open(path)):
            if r["error"] or not r.get("gather_50") or not r["scan_ns_row"]:
                continue
            if args.klass and value_class(r["type"]) != args.klass:
                continue
            k = (r["dataset"], r["table"], r["column"])
            cols[k][r["arm"]] = [int(r["bytes"]) + int(r["validity_bytes"] or 0), float(r["scan_ns_row"])] + [
                float(r[d]) for d in DENSITIES]
            rows[k] = int(r["rows"])
    arms = sorted({a for k in cols for a in cols[k]})
    common = [k for k in cols if all(a in cols[k] for a in arms)]
    total = sum(rows[k] for k in common)
    print(f"{len(common)} columns with every arm, {total} rows")
    print(f"   {'arm':<30}{'MB':>9}{'scan':>7}" + "".join(f"{d[7:] + '%':>9}" for d in DENSITIES) + "   (ns per row)")
    for a in arms:
        size = sum(cols[k][a][0] for k in common)
        vals = [sum(cols[k][a][i] * rows[k] for k in common) / max(1, total) for i in range(1, 2 + len(DENSITIES))]
        print(f"   {a:<30}{size / 1e6:>9.1f}" + "".join(f"{v:>9.2f}" if i else f"{v:>7.2f}" for i, v in enumerate(vals)))


if __name__ == "__main__":
    main()
