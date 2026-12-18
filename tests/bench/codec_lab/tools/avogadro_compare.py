#!/usr/bin/env python3
"""Per-column sizes of one corpus table: AvogadroDB column files against ours (auto, per-column best), Vortex and
ClickHouse.

usage: avogadro_compare.py DATASET TABLE AVOGADRO_TABLE_DIR
"""
import csv
import os
import sys
from collections import defaultdict

R = "/home/mbkkt/data/codec/results"


def main(dataset, table, adir):
    avo = {f[:-5]: os.path.getsize(os.path.join(adir, f)) for f in os.listdir(adir) if f.endswith(".edqs")}
    ours, meta = defaultdict(dict), {}
    for row in csv.DictReader(open(f"{R}/size_main.csv")):
        if row["dataset"] != dataset or row["table"] != table or row["error"] or not row["bytes"]:
            continue
        ours[row["column"]][row["arm"]] = int(row["bytes"]) + int(row["validity_bytes"] or 0)
        meta[row["column"]] = (row["type"], int(row["rows"]), int(row["distinct"] or 0), int(row["runs"] or 0),
                               int(row["raw_bytes"] or 0))
    vortex = defaultdict(dict)
    for row in csv.DictReader(open(f"{R}/vortex_size.csv")):
        if row["dataset"] == dataset and row["table"] == table and not row["error"]:
            vortex[row["column"]][row["arm"]] = int(row["bytes"])
    ch = defaultdict(dict)
    for path in (f"{R}/ch_size.csv", f"{R}/ch_size_lowcard.csv"):
        for row in csv.DictReader(open(path)):
            if row["dataset"] == dataset and row["table"] == table and not row["error"] and row["bytes"]:
                ch[row["column"]][row["chain"]] = int(row["bytes"])
    cols = sorted(ours, key=lambda c: -(min(ours[c].values()) - avo.get(c, 0)))
    tot = defaultdict(int)
    print(f"{'column':<22}{'type':<10}{'distinct':>9}{'runs':>9}{'raw':>10}{'avogadro':>10}{'auto':>10}{'best':>10}"
          f" {'best arm':<16}{'vtx_cmp':>10}{'ch_best':>10} {'ch chain':<16}")
    for c in cols:
        t, rows, distinct, runs, raw = meta[c]
        a = avo.get(c)
        best_arm, best = min(ours[c].items(), key=lambda kv: kv[1])
        vc = vortex[c].get("vortex_compact")
        chb = min(ch[c].items(), key=lambda kv: kv[1]) if ch[c] else ("", None)
        tot["raw"] += raw
        tot["avo"] += a or 0
        tot["auto"] += ours[c].get("auto", 0)
        tot["best"] += best
        tot["vc"] += vc or 0
        tot["ch"] += chb[1] or 0
        print(f"{c:<22}{t[:9]:<10}{distinct:>9}{runs:>9}{raw:>10}{a or -1:>10}{ours[c].get('auto', -1):>10}{best:>10}"
              f" {best_arm:<16}{vc or -1:>10}{chb[1] or -1:>10} {chb[0]:<16}")
    missing = sorted(set(avo) - set(ours) - {"_meta"})
    print(f"TOTAL raw {tot['raw']} avogadro {tot['avo']} (+_meta {avo.get('_meta', 0)}) auto {tot['auto']} best "
          f"{tot['best']} vortex_compact {tot['vc']} ch_best {tot['ch']}; avogadro-only files: {missing}")


if __name__ == "__main__":
    main(*sys.argv[1:])
