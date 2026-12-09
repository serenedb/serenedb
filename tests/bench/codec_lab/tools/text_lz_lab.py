#!/usr/bin/env python3
"""Sizes of zstd-based layouts for exported text columns (CSV, one value per row, in row order).

Layout spec KIND:FRAME:LEVEL[:wWINDOW_LOG][:ldm], FRAME = rows per frame or "all":
  rows         values of a frame concatenated, lengths (u32) as their own zstd stream
  rows_sep     values of a frame joined by NUL bytes, one zstd stream
  rows_dict    as rows, every frame compressed with one 110 KiB dictionary trained on a value sample, stored once
  dict_first   distinct values in first-occurrence order, one zstd stream for the whole column (values + lengths),
               codes (u32 per row) per frame
  dict_sorted  as dict_first with the distinct values sorted
  dict_freq    as dict_first with the distinct values by descending frequency (small codes are frequent)

usage: text_lz_lab.py --out CSV --jobs N COLUMN_CSV... -- LAYOUT...
"""
import argparse
import csv
import os
import random
import struct
import sys
from collections import Counter
from concurrent.futures import ProcessPoolExecutor

import zstandard


def load(path):
    with open(path, encoding="utf-8", errors="surrogateescape", newline="") as f:
        return [row[0].encode("utf-8", "surrogateescape") if row else b"" for row in csv.reader(f)]


def compressor(level, window, ldm, dict_data=None):
    params = zstandard.ZstdCompressionParameters.from_level(
        level, window_log=window or 0, enable_ldm=ldm, write_content_size=False, write_checksum=False,
        write_dict_id=False)
    return zstandard.ZstdCompressor(compression_params=params, dict_data=dict_data)


def frames(values, frame):
    step = len(values) if frame == "all" else int(frame)
    for i in range(0, len(values), step):
        yield values[i:i + step]


def u32s(xs):
    return struct.pack(f"<{len(xs)}I", *xs)


def run(job):
    path, spec = job
    parts = spec.split(":")
    kind, frame, level = parts[0], parts[1], int(parts[2])
    window = next((int(p[1:]) for p in parts[3:] if p.startswith("w")), 0)
    ldm = "ldm" in parts[3:]
    values = load(path)
    c = compressor(level, window, ldm)
    out = {"data": 0, "lengths": 0, "codes": 0, "dictionary": 0}
    if kind in ("rows", "rows_sep", "rows_dict"):
        if kind == "rows_dict":
            rng = random.Random(1)
            sample = [v for v in rng.sample(values, min(len(values), 200000)) if v]
            d = zstandard.train_dictionary(112640, sample, level=level)
            out["dictionary"] = len(d.as_bytes())
            c = compressor(level, window, ldm, d)
        for chunk in frames(values, frame):
            if kind == "rows_sep":
                out["data"] += len(c.compress(b"\0".join(chunk)))
            else:
                out["data"] += len(c.compress(b"".join(chunk)))
                out["lengths"] += len(c.compress(u32s([len(v) for v in chunk])))
    else:
        if kind == "dict_freq":
            distinct = [v for v, _ in Counter(values).most_common()]
        else:
            distinct = list(dict.fromkeys(values))
            if kind == "dict_sorted":
                distinct.sort()
        code = {v: i for i, v in enumerate(distinct)}
        big = compressor(level, window or 27, True)
        out["dictionary"] = len(big.compress(b"".join(distinct))) + len(big.compress(u32s([len(v) for v in distinct])))
        for chunk in frames(values, frame):
            out["codes"] += len(c.compress(u32s([code[v] for v in chunk])))
    raw = sum(len(v) for v in values)
    total = sum(out.values())
    return [os.path.basename(path)[:-4], spec, len(values), raw, total, out["data"], out["lengths"], out["codes"],
            out["dictionary"]]


def main():
    argv = sys.argv[1:]
    split = argv.index("--")
    p = argparse.ArgumentParser()
    p.add_argument("--out", required=True)
    p.add_argument("--jobs", type=int, default=8)
    p.add_argument("columns", nargs="+")
    args = p.parse_args(argv[:split])
    layouts = argv[split + 1:]
    jobs = [(c, l) for c in args.columns for l in layouts]
    with open(args.out, "w", newline="") as f, ProcessPoolExecutor(args.jobs) as pool:
        w = csv.writer(f)
        w.writerow(["column", "layout", "rows", "raw", "bytes", "data", "lengths", "codes", "dictionary"])
        for row in pool.map(run, jobs):
            w.writerow(row)
            f.flush()


if __name__ == "__main__":
    main()
