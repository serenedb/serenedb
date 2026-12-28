"""Commits to an Iceberg table that another engine wrote."""

from __future__ import annotations

import json
from pathlib import Path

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
