#!/usr/bin/env python3
"""Experimental (x:) arms against main's codecs on the same columns.

Per value class: for every x arm, total bytes (+ validity) over the columns it ran on, next to main's auto, main's
per-column best, and the per-column minimum over the x arms; with timed files, rows-weighted scan / point / eq ns per
row.

usage: analyze_x.py X_CSV... [--main size_main.csv] [--classes integer,text]
"""
import argparse
import csv
import os
import sys
from collections import defaultdict

sys.path.insert(0, os.path.dirname(__file__))
from analyze_size import value_class  # noqa: E402

R = "/home/mbkkt/data/codec/results"


def main():
    p = argparse.ArgumentParser()
    p.add_argument("files", nargs="+")
    p.add_argument("--main", default=f"{R}/size_main.csv")
    p.add_argument("--classes", default="")
    args = p.parse_args()
    x, meta = defaultdict(dict), {}
    errors = 0
    for path in args.files:
        for row in csv.DictReader(open(path)):
            key = (row["dataset"], row["table"], row["column"])
            if row["error"]:
                errors += 1
                continue
            if not row["arm"].startswith("x:"):
                continue
            x[key][row["arm"]] = row
            meta[key] = (value_class(row["type"]), int(row["rows"]), int(row["raw_bytes"] or 0))
    main_size = defaultdict(dict)
    for row in csv.DictReader(open(args.main)):
        key = (row["dataset"], row["table"], row["column"])
        if key in x and not row["error"] and row["bytes"]:
            main_size[key][row["arm"]] = int(row["bytes"]) + int(row["validity_bytes"] or 0)
    size = lambda r: int(r["bytes"]) + int(r["validity_bytes"] or 0)
    by_class = defaultdict(list)
    for key in x:
        by_class[meta[key][0]].append(key)
    print(f"x rows with errors: {errors}")
    for klass, keys in sorted(by_class.items()):
        if args.classes and klass not in args.classes.split(","):
            continue
        with_main = [k for k in keys if "auto" in main_size[k]]
        raw = sum(meta[k][2] for k in with_main)
        auto = sum(main_size[k]["auto"] for k in with_main)
        best = sum(min(main_size[k].values()) for k in with_main)
        xbest = sum(min(size(r) for r in x[k].values()) for k in with_main)
        print(f"== {klass}: {len(keys)} cols ({len(with_main)} with main) raw {raw / 1e6:.1f} MB | main auto "
              f"{auto / 1e6:.2f} best {best / 1e6:.2f} | min over x arms {xbest / 1e6:.2f}")
        arms = sorted({a for k in keys for a in x[k]})
        lines = []
        for arm in arms:
            ks = [k for k in with_main if arm in x[k]]
            if not ks:
                continue
            total = sum(size(x[k][arm]) for k in ks)
            a = sum(main_size[k]["auto"] for k in ks)
            b = sum(min(main_size[k].values()) for k in ks)
            rows = sum(meta[k][1] for k in ks)
            t = {m: sum(float(x[k][arm][m] or 0) * meta[k][1] for k in ks) / max(1, rows)
                 for m in ("scan_ns_row", "point_ns_row", "filter_eq_ns_row", "encode_ns_row")}
            lines.append((total / max(1, b), arm, len(ks), total, a, b, t))
        print(f"   {'arm':<28}{'cols':>5}{'MB':>9}{'vs auto':>9}{'vs best':>9}{'scan':>8}{'point':>8}{'eq':>8}{'enc':>8}")
        for _, arm, n, total, a, b, t in sorted(lines):
            print(f"   {arm:<28}{n:>5}{total / 1e6:>9.2f}{total / max(1, a):>9.3f}{total / max(1, b):>9.3f}"
                  f"{t['scan_ns_row']:>8.2f}{t['point_ns_row']:>8.1f}{t['filter_eq_ns_row']:>8.2f}{t['encode_ns_row']:>8.1f}")


if __name__ == "__main__":
    main()
