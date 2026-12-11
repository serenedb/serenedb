#!/usr/bin/env python3
"""Size and speed per value class on common columns: our presets (best_speed, best_size), main auto and
Vortex (default, compact). Scan = decode every block (Vortex: deserialize + canonicalize, and canonicalize alone);
gathers = ns per gathered row at 50%, 10%, 1%, 0.1%, 0.01% of rows. Times weighted by column rows.

usage: vortex_speed.py [cold|warm]   (warm: our shared per-segment models stay open between repetitions)"""
import csv
import os
import sys
from collections import defaultdict

sys.path.insert(0, os.path.dirname(__file__))
from analyze_size import value_class  # noqa: E402

R = "/home/mbkkt/data/codec/results"
G = ("gather_50", "gather_10", "gather_1", "gather_01", "gather_001")
SPEED_LAMBDA = 1.0
SIZE_LAMBDA = 0.0075


def lab(paths):
    out, rows = defaultdict(dict), {}
    for p in paths:
        for r in csv.DictReader(open(f"{R}/{p}")):
            if r["error"] or not r.get("gather_50") or not r["scan_ns_row"]:
                continue
            k = (r["dataset"], r["table"], r["column"])
            size = int(r["bytes"]) + int(r["validity_bytes"] or 0)
            out[k][r["arm"]] = (size, float(r["scan_ns_row"]), [float(r[g]) for g in G])
            rows[k] = (int(r["rows"]), value_class(r["type"]))
    return out, rows


TEXT = {"cold": ["text_final_timed.csv", "text_fsst_timed.csv"],
        "warm": ["text_final_timed_warm.csv", "text_fsst_timed_warm.csv"]}
mode = sys.argv[1] if len(sys.argv) > 1 else "cold"
main, rows = lab(["gather_main_cold.csv"])
ours, ours_rows = lab(TEXT[mode] + ["numeric_split_timed.csv"])
print(f"text arms: {mode} ({', '.join(TEXT[mode])})")
rows.update(ours_rows)
vortex = defaultdict(dict)
for r in csv.DictReader(open(f"{R}/vortex_gather.csv")):
    if r["error"]:
        continue
    k = (r["dataset"], r["table"], r["column"])
    vortex[k][r["arm"]] = (int(r["bytes"]), float(r["decode_ns_row"]) + float(r["open_ns_row"]),
                           [float(r[g]) for g in G], float(r["decode_ns_row"]))


def pick(o, arms, n=0):
    if isinstance(arms, tuple):
        return next((m for m in (pick(o, a, n) for a in arms) if m), None)
    if isinstance(arms, dict):
        if not all(a in o for a in arms["arms"]):
            return None
        time = (lambda m: m[2][1]) if arms.get("time") == "g10" else (lambda m: m[1])
        return min((o[a] for a in arms["arms"]), key=lambda m: m[0] + arms["lambda"] * time(m) * n)
    if not all(a in o for a in arms):
        return None
    return min((o[a] for a in arms), key=lambda m: m[0])


PRESETS = {
    "text": {"best_speed": {"arms": ["x:t_cb512i_si", "x:t_cb512_rlz_si", "x:t_cb512i_fsst_si"],
                            "lambda": SPEED_LAMBDA},
             "OnPair16 indexed only": ["x:t_cb512i_si"],
             "best_size": {"arms": ["x:t_cb512_rfsep_szi", "x:t_cb512_rlze_szi", "x:t_cb512i_si",
                                    "x:t_cb512i_fsst_si"], "lambda": SIZE_LAMBDA, "time": "g10"},
             "best_size, bytes only": ["x:t_cb512_rfsep_szi", "x:t_cb512_rlze_szi"]},
    "integer": {"best_speed": ["x:auto_l1_a10_plain_n0.0005"], "best_size": ["x:auto_l0_a1"]},
    "temporal": {"best_speed": ["x:auto_l1_a10_plain_n0.0005"], "best_size": ["x:auto_l0_a1"]},
    "float/decimal": {"best_speed": (["x:f_auto_l1_a10_plain_n0.0005"], ["x:auto_l1_a10_plain_n0.0005"]),
                      "best_size": (["x:f_auto_l0_a1"], ["x:auto_l0_a1"])},
}

for klass, presets in PRESETS.items():
    keys = []
    for k, (n, c) in rows.items():
        if c != klass or "auto" not in main.get(k, {}):
            continue
        if not all(a in vortex.get(k, {}) for a in ("vortex_default", "vortex_compact")):
            continue
        if not all(pick(ours.get(k, {}), arms, n) for arms in presets.values()):
            continue
        keys.append(k)
    if not keys:
        continue
    total = sum(rows[k][0] for k in keys)
    print(f"\n{klass}: {len(keys)} columns, {total} rows; MB, then ns per row")
    print(f"   {'':<24}{'MB':>9}{'scan':>8}" + "".join(f"{g[7:] + '%':>9}" for g in G))

    def line(label, get):
        ms = [(rows[k][0], get(k)) for k in keys]
        size = sum(m[0] for _, m in ms) / 1e6
        scan = sum(n * m[1] for n, m in ms) / total
        gathers = [sum(n * m[2][i] for n, m in ms) / total for i in range(len(G))]
        print(f"   {label:<24}{size:9.1f}{scan:8.2f}" + "".join(f"{g:9.2f}" for g in gathers))

    line("main auto", lambda k: main[k]["auto"])
    for name, arms in presets.items():
        line(name, lambda k, arms=arms: pick(ours[k], arms, rows[k][0]))
    for arm in ("vortex_default", "vortex_compact"):
        line(arm, lambda k, arm=arm: vortex[k][arm])
