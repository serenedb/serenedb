#!/usr/bin/env python3
"""Random-access compression of a column-wide string dictionary against a shared reference (the Relative Lempel-Ziv
idea, approximated with zstd raw-content dictionaries).

For each column: distinct values (first-occurrence order or sorted); a reference made of evenly spaced distinct values
up to REF bytes; chunks of N values compressed independently with the reference as a raw-content dictionary.
Total = chunks + reference (stored once, zstd whole) + 4 bytes per chunk (offsets).

usage: text_ref_lab.py --out CSV --jobs N COLUMN_CSV... -- SPEC...   SPEC = order:ref_mb:values_per_chunk:level
"""
import argparse
import csv
import os
import sys
from concurrent.futures import ProcessPoolExecutor

import zstandard


def load(path):
    with open(path, encoding="utf-8", errors="surrogateescape", newline="") as f:
        return [row[0].encode("utf-8", "surrogateescape") if row else b"" for row in csv.reader(f)]


def plain(level):
    params = zstandard.ZstdCompressionParameters.from_level(level, window_log=27, enable_ldm=True,
                                                            write_content_size=False, write_checksum=False)
    return zstandard.ZstdCompressor(compression_params=params)


def run(job):
    path, spec = job
    order, ref_mb, per_chunk, level = spec.split(":")
    ref_bytes, per_chunk, level = int(float(ref_mb) * 1024 * 1024), int(per_chunk), int(level)
    distinct = list(dict.fromkeys(load(path)))
    if order == "sorted":
        distinct.sort()
    raw = sum(len(v) for v in distinct)
    stride = max(1, raw // max(1, ref_bytes))
    ref_parts, size, acc = [], 0, 0
    for v in distinct:
        acc += len(v)
        if acc >= stride and size < ref_bytes:
            ref_parts.append(v)
            size += len(v) + 1
            acc = 0
    reference = b"\0".join(ref_parts)
    stored_ref = len(plain(19).compress(reference)) if reference else 0
    cdict = zstandard.ZstdCompressionDict(reference, dict_type=zstandard.DICT_TYPE_RAWCONTENT) if reference else None
    params = zstandard.ZstdCompressionParameters.from_level(level, window_log=max(10, min(27, (len(reference) + 1).bit_length() + 1)),
                                                            write_content_size=False, write_checksum=False,
                                                            write_dict_id=False, format=zstandard.FORMAT_ZSTD1_MAGICLESS)
    c = zstandard.ZstdCompressor(compression_params=params, dict_data=cdict)
    chunks = 0
    data = 0
    for i in range(0, len(distinct), per_chunk):
        part = b"\0".join(distinct[i:i + per_chunk])
        data += len(c.compress(part))
        chunks += 1
    total = data + stored_ref + 4 * chunks
    return [os.path.basename(path)[:-4], spec, len(distinct), raw, len(reference), stored_ref, chunks, data, total]


def main():
    argv = sys.argv[1:]
    split = argv.index("--")
    p = argparse.ArgumentParser()
    p.add_argument("--out", required=True)
    p.add_argument("--jobs", type=int, default=8)
    p.add_argument("columns", nargs="+")
    args = p.parse_args(argv[:split])
    jobs = [(c, s) for c in args.columns for s in argv[split + 1:]]
    with open(args.out, "w", newline="") as f, ProcessPoolExecutor(args.jobs) as pool:
        w = csv.writer(f)
        w.writerow(["column", "spec", "distinct", "dict_raw", "ref_raw", "ref_stored", "chunks", "chunk_bytes", "total"])
        for row in pool.map(run, jobs):
            w.writerow(row)
            f.flush()


if __name__ == "__main__":
    main()
