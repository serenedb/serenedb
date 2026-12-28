#!/usr/bin/env python3
import argparse
import collections
import os
import signal
import statistics
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "scripts" / "ci"), str(ROOT / "tests" / "drivers" / "harness")]

from serened import Serened  # noqa: E402
from testlib.bench import api, box, pgwire  # noqa: E402

CALM = 0.08
SHREDDING = "geometry_minimum_shredding_size"
MERGE = "VACUUM (COMPACT_TABLE) m"
DELETE = "DELETE FROM m WHERE id % 1000 = 7"
WKB_BYTES = "sum(octet_length(g::BLOB))"
COLUMNS = {
    "points": ("GEOMETRY", WKB_BYTES, "printf('POINT (%f %f)', i * 0.001, i * 0.0007)::GEOMETRY"),
    "four-point linestrings": (
        "GEOMETRY", WKB_BYTES,
        "printf('LINESTRING (%f 0, %f 1, %f 2, %f 3)', i * 0.1, i * 0.2, i * 0.3, i * 0.4)::GEOMETRY"),
    "six-point polygons": (
        "GEOMETRY", WKB_BYTES,
        "printf('POLYGON ((%d 0, %d 0, %d 5, %d 9, %d 5, %d 0))', i, i + 9, i + 9, i + 4, i, i)::GEOMETRY"),
    "points and linestrings mixed": (
        "GEOMETRY", WKB_BYTES,
        "(CASE WHEN i % 2 = 0 THEN printf('POINT (%f 1)', i * 0.01) "
        "ELSE printf('LINESTRING (0 0, %f 1)', i * 0.01) END)::GEOMETRY"),
    "polygons, one in 10,000 a multipolygon": (
        "GEOMETRY", WKB_BYTES,
        "printf(CASE WHEN hash(i) % 10000 = 7 THEN 'MULTIPOLYGON (((%.6f 0, %.6f 0, %.6f 5, %.6f 0)))' "
        "ELSE 'POLYGON ((%.6f 0, %.6f 0, %.6f 5, %.6f 0))' END, "
        "x, x + 0.000731, x + 0.000512, x)::GEOMETRY"),
    "polygons, half of them NULL": (
        "GEOMETRY", WKB_BYTES,
        "(CASE WHEN hash(i) % 2 = 0 THEN printf('POLYGON ((%.6f 0, %.6f 0, %.6f 5, %.6f 0))', "
        "x, x + 0.000731, x + 0.000512, x) END)::GEOMETRY"),
    "polygons, a fifth of them the same": (
        "GEOMETRY", WKB_BYTES,
        "(CASE WHEN hash(i) % 5 = 0 THEN 'POLYGON ((0 0, 1 0, 1 1, 0 0))' "
        "ELSE printf('POLYGON ((%.6f 0, %.6f 0, %.6f 5, %.6f 0))', "
        "x, x + 0.000731, x + 0.000512, x) END)::GEOMETRY"),
    "100 points repeated": (
        "GEOMETRY", WKB_BYTES, "printf('POINT (%d %d)', i * 7919 % 100, i * 7919 % 100)::GEOMETRY"),
    "10,000 polygons repeated": (
        "GEOMETRY", WKB_BYTES,
        "printf('POLYGON ((%d 0, %d 0, %d 5, %d 0))', "
        "i * 7919 % 10000, i * 7919 % 10000 + 9, i * 7919 % 10000 + 4, i * 7919 % 10000)::GEOMETRY"),
    "VARCHAR": ("VARCHAR", "sum(length(g))", "'user-' || (i * 7919 % 100003) || '-' || i"),
    "DOUBLE": ("DOUBLE", "round(sum(g))", "((i * 7919 % 100003) * 0.01 - 300)::DOUBLE"),
}
SETUP = """
CREATE TABLE pts (id BIGINT, g GEOMETRY) WITH (compaction_interval = 0);
CREATE TABLE lines (id BIGINT, g GEOMETRY) WITH (compaction_interval = 0);
CREATE TABLE mixed (id BIGINT, g GEOMETRY) WITH (compaction_interval = 0);
CREATE TABLE gaps (id BIGINT, g GEOMETRY) WITH (compaction_interval = 0);
CREATE TABLE places (id INTEGER PRIMARY KEY, geo GEOMETRY('OGC:CRS84')) WITH (compaction_interval = 0);
CREATE TEXT SEARCH DICTIONARY places_shape AS encode_geojson();
INSERT INTO pts SELECT i, ST_Point(i % 1000, i // 1000) FROM range({points}) t(i);
INSERT INTO lines
SELECT i, ST_MakeLine([ST_Point(i % 1000, i // 1000), ST_Point(i % 1000 + 1, i // 1000),
                       ST_Point(i % 1000 + 1, i // 1000 + 1), ST_Point(i % 1000, i // 1000 + 1)])
FROM range({lines}) t(i);
INSERT INTO mixed
SELECT i, CASE WHEN i % 2 = 0 THEN ST_Point(i % 1000, i // 1000)
               ELSE ST_MakeLine(ST_Point(i % 1000, i // 1000), ST_Point(i % 1000 + 1, i // 1000)) END
FROM range({lines}) t(i);
INSERT INTO gaps SELECT id, CASE WHEN id % 10 > 0 THEN g END FROM lines;
INSERT INTO places
SELECT i, ST_Point(37.6 + (i % 1000) * 0.0001, 55.7 + (i // 1000) * 0.0001)::GEOMETRY('OGC:CRS84')
FROM range({places}) t(i);
"""
VECTORS = """
CREATE TABLE {table} (id INT PRIMARY KEY, emb FLOAT[32], g GEOMETRY('OGC:CRS84')) WITH (compaction_interval = 0);
CREATE INDEX {table}_box ON {table} USING inverted (id, emb hnsw (metric = 'l2', quant = 'none')) INCLUDE (g);
CREATE INDEX {table}_geo ON {table} USING inverted (id, g places_shape, emb hnsw (metric = 'l2', quant = 'none'));
INSERT INTO {table}
SELECT i, list_transform(range(32), lambda j: (hash(i * 64 + j) % 1000003) / 1000003.0)::FLOAT[32],
       {shape}::GEOMETRY('OGC:CRS84')
FROM (SELECT i, 37 + (hash(i * 2) % 1000003) / 1000003.0 AS x, 55 + (hash(i * 2 + 1) % 1000003) / 1000003.0 AS y
      FROM range({rows}) t(i));
VACUUM (FLUSH_TABLE) {table};
VACUUM (COMPACT_TABLE) {table};
"""
NEAR = {
    "points": ("near_points", "ST_Point(x, y)"),
    "polygons": ("near_polygons", "printf('POLYGON ((%.6f %.6f, %.6f %.6f, %.6f %.6f, %.6f %.6f))', "
                                  "x, y, x + 0.001, y, x + 0.001, y + 0.001, x, y)"),
}
INDEX = "CREATE INDEX places_idx ON places USING inverted (id, geo places_shape)"
SETTLE = """
VACUUM (FLUSH_ALL);
SET sdb_compact_target_segments = 8;
VACUUM (COMPACT_TABLE) pts;
VACUUM (COMPACT_TABLE) lines;
VACUUM (COMPACT_TABLE) mixed;
VACUUM (COMPACT_TABLE) gaps;
VACUUM (COMPACT_TABLE) places;
RESET sdb_compact_target_segments;
"""
AREA = '{"type":"Polygon","coordinates":[[[37.61,55.71],[37.62,55.71],[37.62,55.72],[37.61,55.72],[37.61,55.71]]]}'
QUERIES = (
    ("Q01", "points, `sum(ST_X(g))`, `sum(ST_Y(g))`", "SELECT sum(ST_X(g))::BIGINT, sum(ST_Y(g))::BIGINT FROM pts"),
    ("Q02", "points, `sum(octet_length(g::BLOB))`", "SELECT sum(octet_length(g::BLOB)) FROM pts"),
    ("Q03", "points, `&&` with a small box",
     "SELECT count(*) FROM pts WHERE g && ST_MakeEnvelope(100, 1000, 200, 1010)"),
    ("Q04", "points, `&&` with half the table",
     "SELECT count(*) FROM pts WHERE g && ST_MakeEnvelope(0, 0, 1000, 2000)"),
    ("Q05", "points, `ST_Intersects` with a small box",
     "SELECT count(*) FROM pts WHERE ST_Intersects(g, ST_MakeEnvelope(100, 1000, 200, 1010))"),
    ("Q06", "linestrings, `sum(ST_NPoints(g))`", "SELECT sum(ST_NPoints(g)) FROM lines"),
    ("Q07", "linestrings, `&&` with a small box",
     "SELECT count(*) FROM lines WHERE g && ST_MakeEnvelope(100, 100, 200, 110)"),
    ("Q08", "mixed shapes, `sum(ST_NPoints(g))`", "SELECT sum(ST_NPoints(g)) FROM mixed"),
    ("Q09", "geo index, `ST_Intersects` with a polygon",
     f"SELECT count(*) FROM places_idx WHERE ST_Intersects(geo, '{AREA}')"),
    ("Q10", "linestrings, every tenth NULL, `g IS NULL`", "SELECT count(*) FROM gaps WHERE g IS NULL"),
)


class Bench:
    def __init__(self, servers, pairs, results):
        self.servers = servers
        self.conns = [pgwire.Connection("127.0.0.1", s.port) for s in servers]
        self.pairs = pairs
        self.results = results

    def run(self, *statements):
        for conn in self.conns:
            for sql in statements:
                conn.query(sql)

    def shredding(self, on):
        for conn in self.conns:
            if conn.query(f"SELECT 1 FROM pg_settings WHERE name = '{SHREDDING}'").rows:
                conn.query(f"RESET GLOBAL {SHREDDING}" if on else f"SET GLOBAL {SHREDDING} = -1")

    def foreign_cpu(self):
        ticks = [int(x) for x in Path("/proc/stat").read_text().split(maxsplit=9)[1:9]]
        busy = sum(ticks) - ticks[3] - ticks[4]
        for s in self.servers:
            stat = Path(f"/proc/{s.pid()}/stat").read_text().rpartition(")")[2].split()
            busy -= int(stat[11]) + int(stat[12])
        return busy / os.sysconf("SC_CLK_TCK")

    def wait_for_calm(self):
        for _ in range(20):
            before = self.foreign_cpu()
            time.sleep(0.1)
            if (self.foreign_cpu() - before) / 0.1 / os.cpu_count() <= CALM:
                return

    def measure(self, case, what, statement, before=(), after=(), pairs=None):
        base, head = self.results[case, what, "ms"]
        wanted = len(base) + (pairs or self.pairs)
        for turn in range(6 * (pairs or self.pairs)):
            self.wait_for_calm()
            self.run(*before)
            took, rows = [0.0, 0.0], [None, None]
            foreign, start = self.foreign_cpu(), time.perf_counter()
            for side in (0, 1) if turn % 2 == 0 else (1, 0):
                begin = time.perf_counter()
                rows[side] = self.conns[side].query(statement).rows
                took[side] = (time.perf_counter() - begin) * 1000
            elapsed = max(time.perf_counter() - start, 0.02)
            foreign = (self.foreign_cpu() - foreign) / elapsed / os.cpu_count()
            if rows[0] != rows[1]:
                sys.exit(f"{case}, {what}: base answers {rows[0]}, head {rows[1]}")
            self.run(*after)
            if foreign > CALM:
                continue
            base.append(took[0])
            head.append(took[1])
            if len(base) == wanted:
                return

    def size(self, case, what, table):
        for conn, sizes in zip(self.conns, self.results[case, what, "MB"]):
            sizes.append(int(conn.query(f"SELECT pg_total_relation_size('{table}')").rows[0][0]) / 1e6)


def bench_columns(bench, rows):
    bench.run("SET threads = 1")
    step = rows // 4
    for column, (kind, read, value) in COLUMNS.items():
        table = f"(id INT, g {kind}) WITH (compaction_interval = 0)"
        fill = [f"CREATE TABLE m {table}", *(f"INSERT INTO m SELECT * FROM src WHERE id >= {i} AND id < {i + step}"
                                             for i in range(0, 4 * step, step))]
        bench.shredding(False)
        bench.run(f"CREATE TEMP TABLE src AS SELECT i::INT AS id, {value} AS g "
                  f"FROM (SELECT i, (hash(i) % 360000000) / 1e6 AS x FROM range({rows}) t(i))")
        bench.shredding(True)
        bench.measure("write", column, "INSERT INTO w SELECT * FROM src",
                      [f"CREATE TABLE w {table}"], ["DROP TABLE w"])
        bench.measure("merge, nothing deleted", column, MERGE, fill, ["DROP TABLE m"])
        bench.measure("merge, 0.1% of the rows deleted", column, MERGE, [*fill, DELETE], ["DROP TABLE m"])
        read = f"SELECT count(g), {read} FROM m"
        bench.run(*fill, MERGE, read)
        bench.measure("read every value", column, read)
        bench.measure("read one row in 40", column, f"{read} WHERE id % 40 = 3")
        bench.size("size after the merge", column, "m")
        bench.run("DROP TABLE m", "DROP TABLE src")


def bench_queries(bench, rows):
    bench.run("RESET threads", *api.split_statements(SETUP.format(points=4 * rows, lines=rows, places=rows // 2)))
    bench.measure("index", "building the geo index", INDEX, after=["DROP INDEX places_idx"])
    bench.run(INDEX, *api.split_statements(SETTLE))
    for case, what, sql in QUERIES:
        bench.run(sql)
        bench.measure(case, what, sql, pairs=2 * bench.pairs + 1)


def nearest(table, where):
    """The 10 nearest of 8 vectors; their count, as an approximate search may pick another tenth."""
    vectors = ([(7919 * (32 * q + j) % 1009) / 1009 for j in range(32)] for q in range(8))
    return "SELECT " + " + ".join(
        f"(SELECT count(*) FROM (SELECT id FROM {table} WHERE {where} "
        f"ORDER BY emb <-> [{', '.join(f'{x:.4f}' for x in v)}]::FLOAT[32] LIMIT 10))" for v in vectors)


def bench_vectors(bench, rows):
    for column, (table, shape) in NEAR.items():
        bench.run(*api.split_statements(VECTORS.format(table=table, shape=shape, rows=rows)))
        for share in (50, 10, 1):
            end = (share / 100) ** 0.5
            box = f"ST_MakeEnvelope(37, 55, {37 + end:.4f}, {55 + end:.4f})::GEOMETRY('OGC:CRS84')"
            filters = [("&&", "box", f"g && {box}")]
            if share == 10:
                filters.append(("ST_Intersects", "geo", f"ST_Intersects(g, {box})"))
            for name, index, where in filters:
                sql = nearest(f"{table}_{index}", where)
                bench.run(sql)
                bench.measure("nearest 10, 8 times", f"{column}, `{name}` with {share}% of the rows", sql,
                              pairs=2 * bench.pairs + 1)


def report(results):
    print("| case | what | base | head | diff | samples |\n| --- | --- | ---: | ---: | ---: | ---: |")
    for (case, what, unit), (base, head) in results.items():
        if not base:
            print(f"| {case} | {what} | no calm pair | | | 0 |")
            continue
        a, b = statistics.median(base), statistics.median(head)
        print(f"| {case} | {what} | {a:.1f} {unit} | {b:.1f} {unit} | {(b / a - 1) * 100:+.0f}% | {len(base)} |")


def parse_args():
    ap = argparse.ArgumentParser(
        description="Times writes, merges, reads and queries of GEOMETRY columns on two builds of serened. Both "
                    "servers are up and take turns statement by statement, and a pair counts only when other programs "
                    f"used at most {CALM:.0%} of the CPUs while it ran. The rows of a write come from a table that "
                    "holds them as WKB on both sides. The data lives in /dev/shm. Linux only.",
        epilog="example: bench_geometry.py ../serenedb-base/build_bench/bin/serened build_bench/bin/serened")
    ap.add_argument("base", help="serened to compare with, built as head is")
    ap.add_argument("head")
    ap.add_argument("--starts", type=int, default=1,
                    help="fresh starts of both servers, their pairs pooled: one start can move unchanged code by 9%%")
    ap.add_argument("--pairs", type=int, default=7,
                    help="calm pairs a case and start; a query takes twice as many plus one")
    ap.add_argument("--rows", type=int, default=1_000_000,
                    help="rows a table; the queried points are four times as many")
    return ap.parse_args()


def main():
    args = parse_args()
    results = collections.defaultdict(lambda: ([], []))
    _, cpus = box.cpu_plan()
    machine = box.machine()
    print(f"{machine['cpu']}, governor {machine['governor']}, both servers on CPUs {box.cpu_text(cpus) or 'all'}\n")
    signal.signal(signal.SIGTERM, lambda *_: sys.exit("stopped before the last case"))
    try:
        for _ in range(args.starts):
            with (Serened(args.base, datadir_root="/dev/shm", prefix="bench-geometry-") as base,
                  Serened(args.head, datadir_root="/dev/shm", prefix="bench-geometry-") as head):
                with box.affinity(cpus):
                    base.start()
                    head.start()
                bench = Bench((base, head), args.pairs, results)
                bench_columns(bench, args.rows)
                bench_queries(bench, args.rows)
                bench_vectors(bench, args.rows // 4)
    finally:
        report(results)


if __name__ == "__main__":
    main()
