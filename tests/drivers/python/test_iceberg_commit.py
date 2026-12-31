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


def files_with_a_manifest_each(directory, partition, partition_ids, file_sequence_number):
    """Two files, id 1 and 2, that an earlier snapshot added."""
    for i in (1, 2):
        yield (f"COPY (SELECT {i}::BIGINT AS id, 'k{i}' AS kind) TO '{directory}/data/{i}.parquet' "
               "(FORMAT parquet, FIELD_IDS {id: 1, kind: 2})")
        yield (f"COPY (SELECT 0::INTEGER AS status, 1::BIGINT AS snapshot_id, 1::BIGINT AS sequence_number, "
               f"{file_sequence_number}::BIGINT AS file_sequence_number, "
               f"{{content: 0::INTEGER, file_path: '{directory}/data/{i}.parquet', file_format: 'PARQUET', "
               f"partition: {partition.format(i=i)}, record_count: 1::BIGINT, file_size_in_bytes: 1000::BIGINT}} "
               f"AS data_file) TO '{directory}/metadata/{i}.avro' (FORMAT avro, METADATA {{'schema-id': '0', "
               "'partition-spec-id': '0', 'format-version': '2', 'content': 'data'}, FIELD_IDS {status: 0, "
               "snapshot_id: 1, sequence_number: 3, file_sequence_number: 4, data_file: {__duckdb_field_id: 2, "
               f"content: 134, file_path: 100, file_format: 101, partition: {{__duckdb_field_id: 102, {partition_ids}}}, "
               "record_count: 103, file_size_in_bytes: 104}})")
    yield (f"COPY (SELECT file AS manifest_path, 1000::BIGINT AS manifest_length, 0::INTEGER AS partition_spec_id, "
           "0::INTEGER AS content, 1::BIGINT AS sequence_number, 1::BIGINT AS min_sequence_number, "
           f"1::BIGINT AS added_snapshot_id FROM glob('{directory}/metadata/*.avro')) "
           f"TO '{directory}/metadata/list.avro' (FORMAT avro, FIELD_IDS {{manifest_path: 500, manifest_length: 501, "
           "partition_spec_id: 502, content: 517, sequence_number: 515, min_sequence_number: 516, "
           "added_snapshot_id: 503})")


@pytest.mark.parametrize("fields, partition, partition_ids, file_sequence_number, unknown, merged", [
    ([{"source-id": 2, "field-id": 1000, "name": "kind", "transform": "void"},
      {"source-id": 1, "field-id": 1001, "name": "id", "transform": "identity"}],
     "{{kind: NULL::VARCHAR, id: {i}::BIGINT}}", "kind: 1000, id: 1001", 1, "0,0", "1,true"),
    ([{"source-id": 1, "field-id": 1001, "name": "id", "transform": "identity"}],
     "{{id: {i}::BIGINT}}", "id: 1001", "NULL", "2,4", "none,false"),
], ids=["dropped partition field", "no file sequence number"])
def test_merged_manifests_keep_what_the_other_engine_left_out(
        shell, tmp_path, fields, partition, partition_ids, file_sequence_number, unknown, merged):
    (tmp_path / "data").mkdir()
    (tmp_path / "metadata").mkdir()
    with Catalog(tmp_path) as catalog:
        catalog.metadata["partition-specs"][0]["fields"] = fields
        catalog.metadata["snapshots"][0]["manifest-list"] = f"{tmp_path}/metadata/list.avro"
        catalog.metadata["properties"]["commit.manifest.min-count-to-merge"] = "2"
        written = files_with_a_manifest_each(tmp_path, partition, partition_ids, file_sequence_number)
        numbers = ("SELECT (SELECT count(*) FROM iceberg_metadata('lake.db.events') WHERE file_sequence_number IS NULL), "
                   "(SELECT count(*) FROM iceberg_column_stats('lake.db.events') WHERE file_sequence_number IS NULL)")
        result = query(shell, catalog, *written, *LOOK, numbers,
                       "INSERT INTO lake.db.events VALUES (3, 'k3')", *LOOK, numbers,
                       "SET VARIABLE merged = (SELECT manifest_path FROM iceberg_metadata('lake.db.events') "
                       f"WHERE file_path = '{tmp_path}/data/1.parquet')",
                       "SELECT data_file.partition.id, coalesce(file_sequence_number::VARCHAR, 'none'), "
                       "typeof(data_file.partition) LIKE '%kind VARCHAR%' "
                       "FROM read_avro(getvariable('merged')) ORDER BY ALL")
        assert rows(result) == ["1,k1", "2,k2", "DATA,2,2", unknown, "1,k1", "2,k2", "3,k3", "DATA,2,3", unknown,
                                f"1,{merged}", f"2,{merged}"]


def test_a_total_that_the_other_engine_got_wrong_is_left_out(shell, tmp_path):
    (tmp_path / "data").mkdir()
    (tmp_path / "metadata").mkdir()
    with Catalog(tmp_path) as catalog:
        catalog.metadata["partition-specs"][0]["fields"] = [
            {"source-id": 1, "field-id": 1001, "name": "id", "transform": "identity"}]
        snapshot = catalog.metadata["snapshots"][0]
        snapshot["manifest-list"] = f"{tmp_path}/metadata/list.avro"
        snapshot["summary"] |= {"total-data-files": "2", "total-records": "1", "total-files-size": "1"}
        result = query(shell, catalog, *files_with_a_manifest_each(tmp_path, "{{id: {i}::BIGINT}}", "id: 1001", 1),
                       "TRUNCATE lake.db.events", "SELECT count(*) FROM lake.db.events")
        assert rows(result) == ["0"]
        assert catalog.metadata["snapshots"][-1]["summary"] == {
            "operation": "delete", "total-data-files": "0", "deleted-data-files": "2", "deleted-records": "2",
            "removed-files-size": "2000"}
