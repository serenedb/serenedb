#!/usr/bin/env python3
"""Column-wide string dictionary: sizes of the dictionary bytes and of the row codes under several models.

Dictionary (distinct values in first-occurrence order, "sorted" = byte order):
  zstd whole L19, zstd per 64/16/4 KiB block L19, order-0 entropy of the bytes (Huffman bound), front coding of the
  sorted values (shared-prefix lengths as u8/u16 + suffix bytes) then zstd per 64 KiB block.
Codes (one per row, first-occurrence order, frames of 65536 rows):
  fixed width, order-0 entropy over the column, "new or seen" model: a flag per row (order-0 entropy) plus seen
  codes coded by move-to-front rank in log2 bins (bin entropy + raw offset bits), zstd L19 of u32 codes per frame.

usage: text_dict_lab.py --out CSV --jobs N COLUMN_CSV...
"""
import argparse
import csv
import math
import os
import struct
from collections import Counter
from concurrent.futures import ProcessPoolExecutor

import zstandard

FRAME = 65536


def load(path):
    with open(path, encoding="utf-8", errors="surrogateescape", newline="") as f:
        return [row[0].encode("utf-8", "surrogateescape") if row else b"" for row in csv.reader(f)]


def z(data, level=19, window=27):
    params = zstandard.ZstdCompressionParameters.from_level(level, window_log=window, enable_ldm=True,
                                                            write_content_size=False, write_checksum=False)
    return len(zstandard.ZstdCompressor(compression_params=params).compress(data)) if data else 0


def entropy_bits(counter, total):
    return sum(-c * math.log2(c / total) for c in counter.values() if c)


def blocks(values, limit):
    out, cur, size = [], [], 0
    for v in values:
        cur.append(v)
        size += len(v) + 1
        if size >= limit:
            out.append(cur)
            cur, size = [], 0
    if cur:
        out.append(cur)
    return out


def lengths_and_bytes(vs):
    return z(struct.pack(f"<{len(vs)}I", *[len(v) for v in vs]), 19, 0) + z(b"".join(vs), 19, 0)


def front_coded(vs):
    prefix, suffix = [], []
    prev = b""
    for v in vs:
        n = 0
        limit = min(len(v), len(prev), 65535)
        while n < limit and v[n] == prev[n]:
            n += 1
        prefix.append(n)
        suffix.append(v[n:])
        prev = v
    return prefix, suffix


def run(path):
    values = load(path)
    rows = len(values)
    first = list(dict.fromkeys(values))
    ordered = sorted(first)
    code = {v: i for i, v in enumerate(first)}
    codes = [code[v] for v in values]
    raw_dict = sum(len(v) for v in first)
    res = {"column": os.path.basename(path)[:-4], "rows": rows, "distinct": len(first), "raw": sum(len(v) for v in values),
           "dict_raw": raw_dict}
    res["dict_zstd_whole"] = z(b"\0".join(first))
    res["dict_sorted_zstd_whole"] = z(b"\0".join(ordered))
    for kb in (64, 16, 4):
        res[f"dict_zstd_{kb}k"] = sum(z(b"\0".join(b), 19, 0) for b in blocks(first, kb * 1024))
        res[f"dict_sorted_zstd_{kb}k"] = sum(z(b"\0".join(b), 19, 0) for b in blocks(ordered, kb * 1024))
    byte_counts = Counter()
    for v in first:
        byte_counts.update(v)
    res["dict_huf_bound"] = int(entropy_bits(byte_counts, raw_dict) / 8) + 4 * len(first)
    prefix, suffix = front_coded(ordered)
    suffix_bytes = sum(len(s) for s in suffix)
    res["dict_front_suffix_raw"] = suffix_bytes
    total = 0
    for i in range(0, len(ordered), 4096):
        p = prefix[i:i + 4096]
        s = suffix[i:i + 4096]
        total += z(struct.pack(f"<{len(p)}H", *p), 19, 0) + z(b"\0".join(s), 19, 0)
    res["dict_front_zstd_4k_entries"] = total
    suffix_counts = Counter()
    for s in suffix:
        suffix_counts.update(s)
    res["dict_front_huf_bound"] = (int(entropy_bits(suffix_counts, max(1, suffix_bytes)) / 8)
                                   + int(entropy_bits(Counter(prefix), len(prefix)) / 8) + 2 * len(first))
    width = max(1, math.ceil(math.log2(max(2, len(first)))))
    res["codes_fixed"] = rows * width // 8
    res["codes_order0"] = int(entropy_bits(Counter(codes), rows) / 8)
    flags = Counter()
    bins = Counter()
    offset_bits = 0
    seen_max = -1
    last_use = {}
    tree = [0] * (rows + 2)
    alive = 0

    def add(i, d):
        while i <= rows:
            tree[i] += d
            i += i & -i

    def prefix_sum(i):
        s = 0
        while i > 0:
            s += tree[i]
            i -= i & -i
        return s

    for clock, c in enumerate(codes, 1):
        if c > seen_max:
            flags["new"] += 1
            seen_max = c
            alive += 1
        else:
            flags["seen"] += 1
            stamp = last_use[c]
            rank = alive - prefix_sum(stamp)
            b = rank.bit_length()
            bins[b] += 1
            offset_bits += max(0, b - 1)
            add(stamp, -1)
        last_use[c] = clock
        add(clock, 1)
    res["codes_new_mtf_bound"] = int((entropy_bits(flags, rows) + entropy_bits(bins, max(1, sum(bins.values())))
                                      + offset_bits) / 8)
    res["codes_zstd_frames"] = sum(z(struct.pack(f"<{len(codes[i:i + FRAME])}I", *codes[i:i + FRAME]), 19, 0)
                                   for i in range(0, rows, FRAME))
    return res


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--out", required=True)
    p.add_argument("--jobs", type=int, default=8)
    p.add_argument("columns", nargs="+")
    args = p.parse_args()
    with ProcessPoolExecutor(args.jobs) as pool:
        results = list(pool.map(run, args.columns))
    keys = list(results[0].keys())
    with open(args.out, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=keys)
        w.writeheader()
        w.writerows(results)


if __name__ == "__main__":
    main()
