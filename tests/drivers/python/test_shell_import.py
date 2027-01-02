# fmt: off

import pytest
import struct
import subprocess
import sys
from typing import List
import os
from pathlib import Path
from shell_harness import ShellTest, shell, TEST_RESOURCES  # noqa: F401


# test import from a parquet file
def test_import_parquet(shell):
    test = (
        ShellTest(shell)
        .statement(f'.import {TEST_RESOURCES}/duckdb/data/parquet-testing/unsigned.parquet a')
        .statement("SELECT MAX(d) FROM a")
    )

    result = test.run()
    result.check_stdout("18446744073709551615")

# test import from a json file
def test_import_json(shell):
    test = (
        ShellTest(shell)
        .statement(f'.import {TEST_RESOURCES}/duckdb/data/json/example_n.ndjson a')
        .statement("SELECT name FROM a")
    )

    result = test.run()
    result.check_stdout("Broadcast News")

# test import from the spatial formats, which are known by their extensions
def test_import_flatgeobuf(shell, tmp_path):
    path = tmp_path / "stops.fgb"
    test = (
        ShellTest(shell)
        .statement(f"COPY (SELECT 'north' AS name, 'POINT(1 2)'::GEOMETRY AS geom) TO '{path}'")
        .statement(f".import {path} stops")
        .statement("SELECT name || ' at ' || ST_AsText(geom) FROM stops")
    )

    result = test.run()
    result.check_stdout("north at POINT(1 2)")

def test_import_shapefile(shell, tmp_path):
    def header(size):
        return struct.pack(">7i", 9994, 0, 0, 0, 0, 0, size // 2) + struct.pack("<2i8d", 1000, 1, 1, 2, 1, 2, 0, 0, 0, 0)

    path = tmp_path / "stops.shp"
    path.write_bytes(header(128) + struct.pack(">2i", 1, 10) + struct.pack("<i2d", 1, 1, 2))
    path.with_suffix(".shx").write_bytes(header(108) + struct.pack(">2i", 50, 10))
    test = (
        ShellTest(shell)
        .statement(f".import {path} stops")
        .statement("SELECT 'a stop at ' || ST_AsText(geom) FROM stops")
    )

    result = test.run()
    result.check_stdout("a stop at POINT(1 2)")

def test_import_osm(shell):
    test = (
        ShellTest(shell)
        .statement(f'.import {TEST_RESOURCES}/duckdb_spatial/test/data/osm/small.osm.pbf elements')
        .statement("SELECT string_agg(kind || ' ' || number, ', ' ORDER BY kind) FROM (SELECT kind::TEXT AS kind, count(*) AS number FROM elements GROUP BY kind)")
    )

    result = test.run()
    result.check_stdout("node 4, relation 1, way 1")


# fmt: on
