#!/usr/bin/env python3
"""Compare codec_lab (ours) with ClickHouse and pcodec on the same corpus columns.

Sizes per dataset and value class, totalled over the columns every compared source has: ours (auto, per-column best
over our codecs), ClickHouse (per-column best chain, ZSTD(1)), pcodec (pco level 8 and 4, OpenZL, zstd 3 over the whole
column). Decode: ours = single-threaded scan of the column (timed passes), pcodec = its decompress time; ns per row.
"""
import csv
import glob
import os
import sys
from collections import defaultdict

sys.path.insert(0, os.path.dirname(__file__))
from analyze_size import value_class  # noqa: E402

R = "/home/mbkkt/data/codec/results"


def load_ours():
    size, scan, meta = defaultdict(dict), defaultdict(dict), {}
    for row in csv.DictReader(open(f"{R}/size_main.csv")):
        if row["error"] or not row["bytes"]:
            continue
        key = (row["dataset"], row["table"], row["column"])
        size[key][row["arm"]] = int(row["bytes"]) + int(row["validity_bytes"] or 0)
        meta[key] = (value_class(row["type"]), int(row["rows"]), int(row["raw_bytes"] or 0))
    for path in glob.glob(f"{R}/timed_*.csv"):
        for row in csv.DictReader(open(path)):
            if row["error"] or not row["scan_ns_row"]:
                continue
            scan[(row["dataset"], row["table"], row["column"])][row["arm"]] = float(row["scan_ns_row"])
    return size, scan, meta


def load_ch():
    size = defaultdict(dict)
    for path in (f"{R}/ch_size.csv", f"{R}/ch_size_lowcard.csv"):
        for row in csv.DictReader(open(path)):
            if row["error"] or not row["bytes"]:
                continue
            size[(row["dataset"], row["table"], row["column"])][row["chain"]] = int(row["bytes"])
    return size


def load_pco():
    size, dec = defaultdict(dict), defaultdict(dict)
    for path in glob.glob(f"{R}/pco/*.csv"):
        dataset, table = os.path.basename(path)[:-4].split("__", 1)
        for row in csv.DictReader(open(path)):
            column = row["input"].split("_", 1)[1]
            key = (dataset, table, column)
            size[key][row["codec"]] = int(row["compressed_size"])
            dec[key][row["codec"]] = float(row["decompress_dt"])
    return size, dec


def load_vortex():
    size, dec = defaultdict(dict), defaultdict(dict)
    for row in csv.DictReader(open(f"{R}/vortex_size.csv")):
        if not row["error"]:
            size[(row["dataset"], row["table"], row["column"])][row["arm"]] = int(row["bytes"])
    for row in csv.DictReader(open(f"{R}/vortex_timed.csv")):
        if not row["error"] and row["decode_ns_row"]:
            dec[(row["dataset"], row["table"], row["column"])][row["arm"]] = float(row["decode_ns_row"])
    return size, dec


def vortex_summary(ours, scan, meta, vortex, vortex_dec):
    print("== Vortex against ours, same columns (MB; ns/row decode/scan where timed)")
    by = defaultdict(list)
    for key in ours:
        if "auto" in ours[key] and key in vortex:
            by[meta[key][0]].append(key)
            by["ALL"].append(key)
    for klass, keys in sorted(by.items()):
        raw = sum(meta[k][2] for k in keys)
        auto = sum(ours[k]["auto"] for k in keys)
        best = sum(min(ours[k].values()) for k in keys)
        vd = sum(vortex[k].get("vortex_default", 0) for k in keys)
        vc = sum(vortex[k].get("vortex_compact", 0) for k in keys)
        timed = [k for k in keys if "auto" in scan.get(k, {}) and "vortex_default" in vortex_dec.get(k, {})]
        rows = max(1, sum(meta[k][1] for k in timed))
        t_auto = sum(scan[k]["auto"] * meta[k][1] for k in timed) / rows
        t_vd = sum(vortex_dec[k]["vortex_default"] * meta[k][1] for k in timed) / rows
        t_vc = sum(vortex_dec[k].get("vortex_compact", 0) * meta[k][1] for k in timed) / rows
        print(f"   {klass:<14}{len(keys):>5} cols raw {raw / 1e6:>8.0f} | ours auto {auto / 1e6:>7.1f} ({raw / max(1, auto):.2f}x) "
              f"best {best / 1e6:>7.1f} | vortex default {vd / 1e6:>7.1f} ({raw / max(1, vd):.2f}x) compact {vc / 1e6:>7.1f} "
              f"({raw / max(1, vc):.2f}x) | timed {len(timed)} cols: auto {t_auto:.2f} default {t_vd:.2f} compact {t_vc:.2f}")


def main():
    ours, scan, meta = load_ours()
    ch = load_ch()
    pco, pco_dec = load_pco()
    vortex, vortex_dec = load_vortex()
    vortex_summary(ours, scan, meta, vortex, vortex_dec)
    groups = defaultdict(list)
    for key in ours:
        if "auto" in ours[key]:
            groups[(key[0], meta[key][0])].append(key)
            groups[("ALL", meta[key][0])].append(key)
    for (dataset, klass), keys in sorted(groups.items()):
        with_ch = [k for k in keys if ch.get(k)]
        with_pco = [k for k in keys if "pco" in pco.get(k, {})]
        raw = sum(meta[k][2] for k in with_ch)
        if not with_ch:
            continue
        auto = sum(ours[k]["auto"] for k in with_ch)
        best = sum(min(ours[k].values()) for k in with_ch)
        ch_best = sum(min(ch[k].values()) for k in with_ch)
        ch_zstd1 = sum(ch[k].get("zstd1", 0) for k in with_ch)
        line = (f"== {dataset} / {klass}: {len(with_ch)} cols, raw {raw / 1e6:.0f} MB | ours auto {auto / 1e6:.1f} best "
                f"{best / 1e6:.1f} | CH best {ch_best / 1e6:.1f} zstd1 {ch_zstd1 / 1e6:.1f} MB")
        print(line)
        if with_pco and klass != "text":
            rows = sum(meta[k][1] for k in with_pco)
            a = sum(ours[k]["auto"] for k in with_pco)
            b = sum(min(ours[k].values()) for k in with_pco)
            c = sum(min(ch[k].values()) for k in with_pco if ch.get(k))
            parts = []
            for codec in ("pco", "pco:level=4", "openzl", "zstd"):
                total = sum(pco[k].get(codec, 0) for k in with_pco)
                dec = sum(pco_dec[k].get(codec, 0) for k in with_pco) * 1e9 / max(1, rows)
                parts.append(f"{codec} {total / 1e6:.1f} MB ({dec:.2f} ns/row)")
            timed = [k for k in with_pco if "auto" in scan.get(k, {})]
            auto_scan = (sum(scan[k]["auto"] * meta[k][1] for k in timed) / max(1, sum(meta[k][1] for k in timed)))
            print(f"   numeric with pco ({len(with_pco)} cols): ours auto {a / 1e6:.1f} MB ({auto_scan:.2f} ns/row scan), "
                  f"ours best {b / 1e6:.1f}, CH best {c / 1e6:.1f} | " + ", ".join(parts))


if __name__ == "__main__":
    main()
