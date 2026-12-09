#!/usr/bin/env python3
"""ClickHouse codec baseline over the codec corpus.

For every corpus table and codec chain: a MergeTree table (wide parts, no sparse serialization) whose columns use the
chain where ClickHouse accepts it for the column's type, loaded from the Parquet file and merged into one part; the
compressed bytes of every column come from system.columns. With --timed, each column of each chain is read whole on
one thread (sum of cityHash64), best of 3, giving ns per row.

usage: ch_lab.py --corpus DIR --out CSV [--tables GLOB,...] [--jobs N] [--timed] [--cpus 0,8,...]
"""
import argparse
import csv
import fnmatch
import os
import shutil
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor

CH = "/home/mbkkt/bench/ClickBench/clickhouse-docker/clickhouse"

INT = ("Int8", "Int16", "Int32", "Int64", "UInt8", "UInt16", "UInt32", "UInt64")
TEMPORAL = ("Date", "Date32", "DateTime", "DateTime64")
FLOAT = ("Float32", "Float64")

# chain name -> (codec expression, predicate on the base type name)
CHAINS = {
    "lz4": ("LZ4", lambda t: True),
    "zstd1": ("ZSTD(1)", lambda t: True),
    "zstd3": ("ZSTD(3)", lambda t: True),
    "zstd9": ("ZSTD(9)", lambda t: True),
    "t64_zstd1": ("T64, ZSTD(1)", lambda t: t.startswith(INT) or t.startswith(TEMPORAL)),
    "delta_zstd1": ("Delta, ZSTD(1)", lambda t: t.startswith(INT + TEMPORAL + FLOAT) or t.startswith("Decimal")),
    "doubledelta_zstd1": ("DoubleDelta, ZSTD(1)", lambda t: t.startswith(INT + TEMPORAL) or t.startswith("Decimal")),
    "gcd_zstd1": ("GCD, ZSTD(1)", lambda t: t.startswith(INT + TEMPORAL) or t.startswith("Decimal")),
    "gorilla_zstd1": ("Gorilla, ZSTD(1)", lambda t: t.startswith(FLOAT)),
    "fpc": ("FPC", lambda t: t.startswith(FLOAT)),
    "alp": ("ALP", lambda t: t.startswith(FLOAT)),
    "pco": ("PCO", lambda t: t.startswith(INT + TEMPORAL + FLOAT)),
    "lowcard_zstd1": ("ZSTD(1)", lambda t: t == "String"),
}


def base_type(t):
    while True:
        for wrapper in ("Nullable(", "LowCardinality("):
            if t.startswith(wrapper):
                t = t[len(wrapper):-1]
                break
        else:
            return t


def ch(args, path, query, timeout=3600):
    res = subprocess.run(
        [CH, "local", "--path", path, "--multiquery", "--allow_experimental_codecs", "1", "--enable_alp_codec", "1",
         "--enable_pco_codec", "1", "--allow_suspicious_codecs", "1",
         "--max_threads", str(args.threads), "--format", "TSVRaw", "-q", query],
        capture_output=True, text=True, timeout=timeout)
    if res.returncode != 0:
        raise RuntimeError(res.stderr.strip().splitlines()[-1] if res.stderr.strip() else "clickhouse failed")
    return res.stdout


def quote(name):
    return "`" + name.replace("`", "``") + "`"


def run_table(args, dataset, table, file, writer, lock):
    work = tempfile.mkdtemp(prefix=f"chlab_{dataset}_{table}_", dir="/dev/shm")
    try:
        schema = [line.split("\t")[:2] for line in
                  ch(args, work, f"DESCRIBE file('{file}', Parquet)").splitlines() if line]
        for chain, (expr, applies) in CHAINS.items():
            if args.chains and chain not in args.chains.split(","):
                continue
            cols = []
            measured = []
            for name, t in schema:
                b = base_type(t)
                if chain == "lowcard_zstd1":
                    if b != "String":
                        cols.append(f"{quote(name)} {t}")
                        continue
                    t = f"LowCardinality({t})"
                ok = applies(b)
                cols.append(f"{quote(name)} {t}" + (f" CODEC({expr})" if ok else ""))
                if ok:
                    measured.append(name)
            if not measured:
                continue
            tname = f"t_{chain}"
            try:
                ch(args, work,
                   f"CREATE TABLE {tname} ({', '.join(cols)}) ENGINE = MergeTree ORDER BY tuple() "
                   f"SETTINGS min_bytes_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1;"
                   f"INSERT INTO {tname} SELECT * FROM file('{file}', Parquet);"
                   f"OPTIMIZE TABLE {tname} FINAL;")
                rows = int(ch(args, work, f"SELECT count() FROM {tname}").strip())
                sizes = {}
                for line in ch(args, work,
                               f"SELECT name, data_compressed_bytes, data_uncompressed_bytes FROM system.columns "
                               f"WHERE table = '{tname}'").splitlines():
                    n, c, u = line.split("\t")
                    sizes[n] = (int(c), int(u))
                for name in measured:
                    ns = ""
                    if args.timed:
                        best = None
                        for _ in range(3):
                            start = time.perf_counter_ns()
                            ch(args, work, f"SELECT sum(cityHash64({quote(name)})) FROM {tname} FORMAT Null")
                            el = time.perf_counter_ns() - start
                            best = el if best is None else min(best, el)
                        ns = f"{best / max(1, rows):.3f}"
                    c, u = sizes.get(name, (0, 0))
                    with lock:
                        writer.writerow([dataset, table, name, dict(schema)[name], rows, chain, c, u, ns, ""])
                ch(args, work, f"DROP TABLE {tname}")
            except Exception as e:  # noqa: BLE001 - recorded per chain
                with lock:
                    for name in measured:
                        writer.writerow([dataset, table, name, dict(schema)[name], "", chain, "", "", "", str(e)[:200]])
    finally:
        shutil.rmtree(work, ignore_errors=True)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--corpus", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--tables", default="*")
    p.add_argument("--jobs", type=int, default=24)
    p.add_argument("--threads", type=int, default=1)
    p.add_argument("--timed", action="store_true")
    p.add_argument("--chains", default="")
    args = p.parse_args()
    jobs = []
    for dataset in sorted(os.listdir(args.corpus)):
        for f in sorted(os.listdir(os.path.join(args.corpus, dataset))):
            if not f.endswith(".parquet"):
                continue
            table = f[:-len(".parquet")]
            if any(fnmatch.fnmatch(f"{dataset}/{table}", g) for g in args.tables.split(",")):
                jobs.append((dataset, table, os.path.join(args.corpus, dataset, f)))
    import threading
    lock = threading.Lock()
    with open(args.out, "w", newline="") as out:
        writer = csv.writer(out)
        writer.writerow(["dataset", "table", "column", "ch_type", "rows", "chain", "bytes", "uncompressed",
                         "decode_ns_row", "error"])
        with ThreadPoolExecutor(args.jobs) as pool:
            for _ in pool.map(lambda j: run_table(args, *j, writer, lock), jobs):
                out.flush()
    print(f"ch_lab: {len(jobs)} tables done", file=sys.stderr)


if __name__ == "__main__":
    main()
