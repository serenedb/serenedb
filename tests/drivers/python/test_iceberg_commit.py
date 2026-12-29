"""Commits to an Iceberg table that another engine wrote."""

from __future__ import annotations

import json
import threading
from pathlib import Path

import psycopg
import pytest
from iceberg_catalog import Catalog, query, rows
from shell_harness import TEST_RESOURCES, shell  # noqa: F401

LOOK = ("SELECT * FROM lake.db.events ORDER BY id",
        "SELECT content, count(DISTINCT manifest_path), count(*) FROM iceberg_metadata('lake.db.events') "
        "GROUP BY ALL ORDER BY ALL")


def test_merged_manifests_keep_their_equality_deletes(shell, tmp_path):
    table = Path(f"{TEST_RESOURCES}/duckdb_iceberg/data/persistent/equality_deletes/warehouse/mydb/mytable")
    metadata = json.loads((table / "metadata" / "v7.metadata.json").read_text())
    metadata["location"] = str(tmp_path)
    metadata["properties"]["commit.manifest.min-count-to-merge"] = "2"
    (tmp_path / "data").mkdir()
    (tmp_path / "metadata").mkdir()
    with Catalog(tmp_path, metadata=metadata) as catalog:
        result = query(shell, catalog, f".cd {TEST_RESOURCES}/duckdb_iceberg/", *LOOK,
                       "INSERT INTO lake.db.events VALUES (7, 'g', DATE '2025-01-07')", *LOOK)
        assert rows(result) == [
            "4,d,2025-01-04", "5,e,2025-01-05", "DATA,2,2", "EQUALITY_DELETES,4,4",
            "4,d,2025-01-04", "5,e,2025-01-05", "7,g,2025-01-07", "DATA,2,3", "EQUALITY_DELETES,1,4"]


@pytest.mark.parametrize("statements", [
    ("INSERT INTO lake.db.events VALUES (7, 'g')",),
    ("BEGIN", "INSERT INTO lake.db.events VALUES (7, 'g')", "COMMIT"),
], ids=["insert", "commit"])
def test_a_canceled_commit_keeps_the_files_of_its_snapshot(own_server, tmp_path, statements):
    (tmp_path / "data").mkdir()
    (tmp_path / "metadata").mkdir()
    ended = threading.Event()
    with Catalog(tmp_path) as catalog, psycopg.connect(own_server.dsn(), autocommit=True) as conn:
        catalog.metadata |= {"snapshots": [], "refs": {}, "last-sequence-number": 0}
        del catalog.metadata["current-snapshot-id"]

        def cancel() -> None:
            conn.cancel()
            assert ended.wait(60)

        catalog.on_commit = cancel
        conn.execute(f"ATTACH '' AS lake (TYPE iceberg, URI 'http://127.0.0.1:{catalog.server.server_port}', "
                     "AUTHORIZATION_TYPE 'none')")
        for statement in statements[:-1]:
            conn.execute(statement)
        try:
            with pytest.raises(psycopg.errors.TransactionResolutionUnknown, match="did not confirm the commit"):
                conn.execute(statements[-1])
        finally:
            ended.set()
        assert conn.execute("SELECT id, kind FROM lake.db.events").fetchall() == [(7, "g")]
