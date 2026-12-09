#!/usr/bin/env python3
"""One table per value class on common columns: our presets (best_speed, best_size) vs main auto, Vortex,
ClickHouse (best chain per column and its default LZ4) and pco. Sizes in MB, ratios vs raw."""
import csv
import glob
import os
import sys
from collections import defaultdict

sys.path.insert(0, os.path.dirname(__file__))
from analyze_size import value_class  # noqa: E402

R = "/home/mbkkt/data/codec/results"


def load(path, arm_key="arm", size_key="bytes", validity=True):
    out = defaultdict(dict)
    for r in csv.DictReader(open(path)):
        if r.get("error") or not r.get(size_key):
            continue
        v = int(r[size_key]) + (int(r.get("validity_bytes") or 0) if validity else 0)
        out[(r["dataset"], r["table"], r["column"])][r[arm_key]] = v
    return out


main, meta = defaultdict(dict), {}
for r in csv.DictReader(open(f"{R}/size_main.csv")):
    if r["error"] or not r["bytes"]:
        continue
    k = (r["dataset"], r["table"], r["column"])
    main[k][r["arm"]] = int(r["bytes"]) + int(r["validity_bytes"] or 0)
    meta[k] = (value_class(r["type"]), int(r["raw_bytes"] or 0))
ours = defaultdict(dict)
for p in (f"{R}/colblock_rlz_size2.csv", f"{R}/colblock_size.csv", f"{R}/colblock_fsst_size.csv",
          f"{R}/colblock_final_size.csv", f"{R}/colblock_final_size2.csv", f"{R}/colblock_offsets_size.csv"):
    for k, arms in load(p).items():
        ours[k].update(arms)
for p in (f"{R}/lab_subagent/sweep_final.int.csv", f"{R}/lab_subagent/sweep_final.float.csv",
          f"{R}/numeric_final_size.csv", f"{R}/numeric_split_size.csv"):
    for k, arms in load(p).items():
        ours[k].update(arms)
vortex = load(f"{R}/vortex_size.csv", validity=False)
ch = defaultdict(dict)
for p in (f"{R}/ch_size.csv", f"{R}/ch_size_lowcard.csv"):
    for k, arms in load(p, arm_key="chain", validity=False).items():
        ch[k].update(arms)
pco = defaultdict(dict)
for d in ("pco", "pco_parts", "pco_pbi"):
    for path in glob.glob(f"{R}/{d}/*.csv"):
        dataset, table = os.path.basename(path)[:-4].split("__", 1)
        for line in open(path).read().splitlines()[1:]:
            parts = line.split(",")
            name = ",".join(parts[:-5]).strip('"')
            pco[(dataset, table, name.split("_", 1)[1])][parts[-5]] = int(parts[-2])


def presets(k, klass):
    o = ours[k]
    if klass == "text":
        need = ("x:t_cb512i_si", "x:t_cb512_rfsep_szi", "x:t_cb512_rlze_szi")
        if not all(a in o for a in need):
            return None
        return (o["x:t_cb512i_si"], min(o["x:t_cb512_rfsep_szi"], o["x:t_cb512_rlze_szi"]))
    if klass in ("integer", "temporal"):
        if "x:auto_l1_a10_plain_n0.0005" in o and "x:auto_l0_a1" in o:
            return (o["x:auto_l1_a10_plain_n0.0005"], o["x:auto_l0_a1"])
        return None
    if klass == "float/decimal":
        if "x:f_auto_l1_a10_plain_n0.0005" in o and "x:f_auto_l0_a1" in o:
            return (o["x:f_auto_l1_a10_plain_n0.0005"], o["x:f_auto_l0_a1"])
        return None
    return None


for klass in ("text", "integer", "temporal", "float/decimal"):
    keys = [k for k in meta if meta[k][0] == klass and "auto" in main[k] and presets(k, klass)]
    if not keys:
        continue
    raw = sum(meta[k][1] for k in keys)
    rows = [("main auto", sum(main[k]["auto"] for k in keys)),
            ("main best of 35 codecs", sum(min(main[k].values()) for k in keys)),
            ("best_speed (ours)", sum(presets(k, klass)[0] for k in keys)),
            ("best_size (ours)", sum(presets(k, klass)[1] for k in keys))]
    print(f"== {klass}: {len(keys)} columns, raw {raw / 1e6:.0f} MB")
    for name, v in rows:
        print(f"   {name:<28}{v / 1e6:>10.1f} MB  {raw / max(1, v):>6.2f}x")
    for label, src, pick in (("vortex default", vortex, "vortex_default"), ("vortex compact", vortex, "vortex_compact"),
                             ("clickhouse lz4 (default)", ch, "lz4"), ("clickhouse best chain", ch, None),
                             ("pco", pco, "pco")):
        ks = [k for k in keys if src.get(k) and (pick is None or pick in src[k])]
        if len(ks) < len(keys) * 0.3:
            continue
        r2 = sum(meta[k][1] for k in ks)
        theirs = sum(min(src[k].values()) if pick is None else src[k][pick] for k in ks)
        auto = sum(main[k]["auto"] for k in ks)
        sp = sum(presets(k, klass)[0] for k in ks)
        sz = sum(presets(k, klass)[1] for k in ks)
        print(f"   vs {label:<24} on {len(ks):>4} cols: theirs {theirs / 1e6:9.1f} ({r2 / max(1, theirs):5.2f}x) | auto {auto / 1e6:8.1f} | speed {sp / 1e6:8.1f} | size {sz / 1e6:8.1f}")
