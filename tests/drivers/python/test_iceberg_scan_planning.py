"""Scans planned by an Iceberg REST catalog: the shell reads the files the catalog's plan names, and
tells the catalog what it filters by. The catalog is a server in the test process, because the
released REST images have no plan endpoint.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from iceberg_catalog import TABLE, Catalog, query, rows
from shell_harness import ShellTest, shell  # noqa: F401

POSITION_DELETE_FIELDS = "{file_path: 2147483546, pos: 2147483545}"


class Files:
    def __init__(self, directory: Path) -> None:
        self.directory = directory

    def path(self, name: str) -> Path:
        return self.directory / f"{name}.parquet"

    def content(self, kind: str, name: str, rows: int) -> dict:
        path = self.path(name)
        return {"content": kind, "file-path": str(path), "file-format": "parquet", "spec-id": 0, "partition": [],
                "file-size-in-bytes": path.stat().st_size, "record-count": rows}

    def task(self, name: str, rows: int, *deletes: int) -> dict:
        return {"data-file": self.content("data", name, rows), "delete-file-references": list(deletes)}

    def deletes(self, name: str, rows: int) -> dict:
        return self.content("position-deletes", name, rows)


@pytest.fixture
def files(shell, tmp_path) -> Files:
    files = Files(tmp_path)
    test = ShellTest(shell)
    for name, first in (("one", 1), ("two", 4)):
        rows = f"SELECT i AS id, ['view', 'click', 'buy'][1 + i % 3] AS kind FROM range({first}, {first + 3}) t(i)"
        test.statement(f"COPY ({rows}) TO '{files.path(name)}' (FIELD_IDS {{id: 1, kind: 2}})")
    test.statement(f"COPY (SELECT '{files.path('one')}' AS file_path, 1::BIGINT AS pos) TO '{files.path('gone')}' "
                   f"(FIELD_IDS {POSITION_DELETE_FIELDS})")
    result = test.run()
    assert result.status_code == 0, result.stderr
    return files


def test_reads_the_files_of_the_plan(shell, tmp_path, files):
    with Catalog(tmp_path, "server") as catalog:
        plan = {"status": "completed", "delete-files": [files.deletes("gone", 1)],
                "file-scan-tasks": [files.task("one", 3, 0), files.task("two", 3)]}
        catalog.reply("POST", f"{TABLE}/plan", (200, plan))
        assert rows(query(shell, catalog, "SELECT id, kind FROM lake.db.events ORDER BY id")) == [
            "1,click", "3,view", "4,click", "5,buy", "6,view"]
        assert rows(query(shell, catalog, "SELECT count(*) FROM lake.db.events")) == ["5"]


def test_sends_the_filter(shell, tmp_path, files):
    with Catalog(tmp_path, "server") as catalog:
        plan = {"status": "completed", "file-scan-tasks": [files.task("one", 3), files.task("two", 3)]}
        catalog.reply("POST", f"{TABLE}/plan", (200, plan))
        assert rows(query(shell, catalog, "SELECT id FROM lake.db.events WHERE kind IN ('buy', 'view') AND id > 2 "
                                          "ORDER BY id")) == ["3", "5", "6"]
        sent = catalog.bodies("POST", f"{TABLE}/plan")[-1]["filter"]
        assert sent["type"] == "and"
        by_type = {side["type"]: side for side in (sent["left"], sent["right"])}
        assert by_type["gt"]["term"] == "id"
        assert by_type["gt"]["value"] == 2
        assert by_type["in"]["term"] == "kind"
        assert sorted(by_type["in"]["values"]) == ["buy", "view"]


@pytest.mark.parametrize("condition", [
    "u = '{wanted}'", "u IN ('{wanted}', '01234567-89ab-cdef-8123-456789abcdef')", "u >= '{wanted}'",
])
def test_leaves_the_order_of_uuids_to_itself(shell, tmp_path, files, condition):
    wanted = "fedcba98-7654-3210-8fed-cba987654321"
    with Catalog(tmp_path, "server") as catalog:
        schema, spec = catalog.metadata["schemas"][0], catalog.metadata["partition-specs"][0]
        schema["fields"].append({"id": 3, "name": "u", "required": False, "type": "uuid"})
        spec["fields"].append({"source-id": 3, "field-id": 1000, "name": "u", "transform": "identity"})
        catalog.metadata |= {"last-column-id": 3, "last-partition-id": 1000}
        tasks = [files.task("one", 3), files.task("two", 3)]
        for task, value in zip(tasks, (wanted, None)):
            task["data-file"]["partition"] = [value]
        catalog.reply("POST", f"{TABLE}/plan", (200, {"status": "completed", "file-scan-tasks": tasks}))
        assert rows(query(shell, catalog, "SELECT id, u FROM lake.db.events ORDER BY id")) == [
            f"1,{wanted}", f"2,{wanted}", f"3,{wanted}", "4,NULL", "5,NULL", "6,NULL"]
        found = query(shell, catalog, f"SELECT id FROM lake.db.events WHERE {condition.format(wanted=wanted)} ORDER BY id")
        assert rows(found) == ["1", "2", "3"]
        assert catalog.bodies("POST", f"{TABLE}/plan")[-1]["filter"] == {"type": "not-null", "term": "u"}


def test_waits_for_a_submitted_plan_and_fetches_its_tasks(shell, tmp_path, files):
    with Catalog(tmp_path, "server") as catalog:
        catalog.reply("POST", f"{TABLE}/plan", (200, {"status": "submitted", "plan-id": "p1"}))
        catalog.reply("GET", f"{TABLE}/plan/p1", (200, {"status": "submitted", "plan-id": "p1"}),
                      (200, {"status": "completed", "plan-tasks": ["first", "second"]}))
        catalog.reply("POST", f"{TABLE}/tasks", (200, {"file-scan-tasks": [files.task("one", 3)]}),
                      (200, {"file-scan-tasks": [files.task("two", 3)]}))
        assert rows(query(shell, catalog, "SELECT sum(id), count(*) FROM lake.db.events")) == ["21,6"]
        fetched = [body["plan-task"] for body in catalog.bodies("POST", f"{TABLE}/tasks")]
        assert sorted(fetched) == ["first", "second"]


@pytest.mark.parametrize("reply", [
    (406, {"error": {"message": "plan it yourself", "type": "UnsupportedOperationException", "code": 406}}),
    (200, {"status": "failed", "error": {"message": "no plan", "type": "PlanFailed", "code": 500}}),
    (500, {"error": {"message": "broken", "type": "ServerError", "code": 500}}),
])
def test_a_table_planned_by_the_catalog_only_fails_without_a_plan(shell, tmp_path, files, reply):
    with Catalog(tmp_path, "server") as catalog:
        catalog.reply("POST", f"{TABLE}/plan", reply)
        result = query(shell, catalog, "SELECT count(*) FROM lake.db.events")
        assert result.status_code == 1
        result.check_stderr("Unable to plan scan for table db.events")


@pytest.mark.parametrize("mode, setting, asked", [("client", "true", 0), (None, "false", 0), (None, "true", 1)])
def test_reads_the_manifests_itself_otherwise(shell, tmp_path, files, mode, setting, asked):
    with Catalog(tmp_path, mode) as catalog:
        catalog.reply("POST", f"{TABLE}/plan", (406, {}))
        result = query(shell, catalog, f"SET iceberg_use_server_side_scan_planning = {setting}",
                       "SELECT count(*) FROM lake.db.events")
        result.check_stderr("missing.avro")
        assert len(catalog.bodies("POST", f"{TABLE}/plan")) == asked
