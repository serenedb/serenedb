#!/usr/bin/env python3
"""What a size/speed bias would trade: per column, among the single x arms, take the fastest scan within N% of the
smallest size; total bytes and rows-weighted scan / point / eq ns per row for each N. Main's auto and per-column best
from the timed baseline are printed on the same columns for reference.

usage: bias.py X_TIMED_CSV... [--exclude GLOB,...] [--prefix x:]
"""
import argparse
import csv
import fnmatch
import glob
from collections import defaultdict

R = "/home/mbkkt/data/codec/results"


def main():
    p = argparse.ArgumentParser()
    p.add_argument("files", nargs="+")
    p.add_argument("--exclude", default="x:best,x:best_enc,x:f_best,x:f_best_enc")
    p.add_argument("--prefix", default="x:")
    args = p.parse_args()
    excluded = args.exclude.split(",")
    cols, rows = defaultdict(dict), {}
    for path in args.files:
        for r in csv.DictReader(open(path)):
            if r["error"] or not r["arm"].startswith(args.prefix) or not r["scan_ns_row"]:
                continue
            if any(fnmatch.fnmatch(r["arm"], g) for g in excluded):
                continue
            k = (r["dataset"], r["table"], r["column"])
            cols[k][r["arm"]] = (int(r["bytes"]) + int(r["validity_bytes"] or 0), float(r["scan_ns_row"]),
                                 float(r["point_ns_row"] or 0), float(r["filter_eq_ns_row"] or 0))
            rows[k] = int(r["rows"])
    main = defaultdict(dict)
    for path in glob.glob(f"{R}/timed_*.csv"):
        for r in csv.DictReader(open(path)):
            k = (r["dataset"], r["table"], r["column"])
            if k in cols and not r["error"] and r["bytes"] and r["scan_ns_row"]:
                main[k][r["arm"]] = (int(r["bytes"]) + int(r["validity_bytes"] or 0), float(r["scan_ns_row"]),
                                     float(r["point_ns_row"] or 0), float(r["filter_eq_ns_row"] or 0))
    keys = [k for k in cols if "auto" in main[k]]
    total_rows = sum(rows[k] for k in keys)

    def line(name, pick):
        size = sum(pick(k)[0] for k in keys)
        scan = sum(pick(k)[1] * rows[k] for k in keys) / total_rows
        point = sum(pick(k)[2] * rows[k] for k in keys) / total_rows
        eq = sum(pick(k)[3] * rows[k] for k in keys) / total_rows
        print(f"   {name:<26}{size / 1e6:>10.2f}{scan:>8.2f}{point:>9.1f}{eq:>8.2f}")

    print(f"{len(keys)} columns, {total_rows} rows")
    print(f"   {'choice':<26}{'MB':>10}{'scan':>8}{'point':>9}{'eq':>8}   (ns/row)")
    line("main auto", lambda k: main[k]["auto"])
    line("main smallest", lambda k: min(main[k].values(), key=lambda v: v[0]))
    for n in (0, 1, 2, 5, 10, 20, 50, 100, 1000):
        def pick(k, n=n):
            smallest = min(v[0] for v in cols[k].values())
            return min((v for v in cols[k].values() if v[0] <= smallest * (1 + n / 100)), key=lambda v: v[1])
        line(f"x fastest within {n}%", pick)
    counts = defaultdict(int)
    for k in keys:
        smallest = min(v[0] for v in cols[k].values())
        arm = min((a for a, v in cols[k].items() if v[0] <= smallest * 1.05), key=lambda a: cols[k][a][1])
        counts[arm] += 1
    print("   picks within 5%:", dict(sorted(counts.items(), key=lambda kv: -kv[1])))


if __name__ == "__main__":
    main()
