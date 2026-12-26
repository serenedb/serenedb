"""Scans planned by an Iceberg REST catalog: the shell reads the files the catalog's plan names, and
tells the catalog what it filters by. The catalog is a server in the test process, because the
released REST images have no plan endpoint.
"""

from __future__ import annotations

import http.server
import json
import threading
from pathlib import Path

import pytest
from shell_harness import ShellTest, shell  # noqa: F401

TABLE = "/v1/namespaces/db/tables/events"
TABLE_ROUTE = "/v1/{prefix}/namespaces/{namespace}/tables/{table}"
POSITION_DELETE_FIELDS = "{file_path: 2147483546, pos: 2147483545}"


class Catalog:
    def __init__(self, directory: Path, planning_mode: str | None) -> None:
        self.directory = directory
        self.planning_mode = planning_mode
        self.replies: dict[tuple[str, str], list[tuple[int, dict]]] = {}
        self.requests: list[tuple[str, str, dict]] = []
        catalog = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args) -> None:
                pass

            def serve(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                body = json.loads(self.rfile.read(length)) if length else {}
                status, reply = catalog.answer(self.command, self.path.partition("?")[0], body)
                data = json.dumps(reply).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                if self.command != "HEAD":
                    self.wfile.write(data)

            do_GET = do_POST = do_HEAD = do_DELETE = serve

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True

    def __enter__(self) -> Catalog:
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        return self

    def __exit__(self, *exc) -> None:
        self.server.shutdown()
        self.server.server_close()

    def reply(self, method: str, path: str, *replies: tuple[int, dict]) -> None:
        self.replies[method, path] = list(replies)

    def answer(self, method: str, path: str, body: dict) -> tuple[int, dict]:
        self.requests.append((method, path, body))
        if replies := self.replies.get((method, path)):
            return replies.pop(0) if len(replies) > 1 else replies[0]
        if path == "/v1/config":
            routes = ["GET /v1/{prefix}/namespaces", "GET /v1/{prefix}/namespaces/{namespace}",
                      "GET /v1/{prefix}/namespaces/{namespace}/tables", f"GET {TABLE_ROUTE}",
                      f"POST {TABLE_ROUTE}/plan", f"GET {TABLE_ROUTE}/plan/{{plan-id}}",
                      f"DELETE {TABLE_ROUTE}/plan/{{plan-id}}", f"POST {TABLE_ROUTE}/tasks"]
            return 200, {"defaults": {}, "overrides": {}, "endpoints": routes}
        if method == "GET" and path == "/v1/namespaces":
            return 200, {"namespaces": [["db"]]}
        if method == "GET" and path == "/v1/namespaces/db":
            return 200, {"namespace": ["db"], "properties": {}}
        if method == "GET" and path == "/v1/namespaces/db/tables":
            return 200, {"identifiers": [{"namespace": ["db"], "name": "events"}]}
        if method == "GET" and path == TABLE:
            return 200, self.table()
        return 404, {"error": {"message": f"no {method} {path}", "type": "NotFoundException", "code": 404}}

    def table(self) -> dict:
        snapshot = {"snapshot-id": 1, "sequence-number": 1, "timestamp-ms": 1, "schema-id": 0,
                    "manifest-list": f"{self.directory}/missing.avro", "summary": {"operation": "append"}}
        fields = [{"id": 1, "name": "id", "required": False, "type": "long"},
                  {"id": 2, "name": "kind", "required": False, "type": "string"}]
        metadata = {
            "format-version": 2, "table-uuid": "11111111-2222-3333-4444-555555555555", "location": str(self.directory),
            "last-sequence-number": 1, "last-updated-ms": 1, "last-column-id": 2,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": fields}], "current-schema-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}], "default-spec-id": 0, "last-partition-id": 999,
            "sort-orders": [{"order-id": 0, "fields": []}], "default-sort-order-id": 0, "properties": {},
            "current-snapshot-id": 1, "snapshots": [snapshot], "refs": {"main": {"snapshot-id": 1, "type": "branch"}},
        }
        config = {"scan-planning-mode": self.planning_mode} if self.planning_mode else {}
        return {"metadata-location": f"{self.directory}/v1.metadata.json", "metadata": metadata, "config": config}

    def bodies(self, method: str, path: str) -> list[dict]:
        return [body for m, p, body in self.requests if (m, p) == (method, path)]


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


def query(shell, catalog: Catalog, *statements: str):
    options = f"TYPE iceberg, URI 'http://127.0.0.1:{catalog.server.server_port}', AUTHORIZATION_TYPE 'none'"
    return (
        ShellTest(shell)
        .env_var("AWS_REGION", "us-east-1")
        .add_argument("-csv", "-noheader")
        .query(f"ATTACH '' AS lake ({options})", *statements)
        .run()
    )


def rows(result) -> list[str]:
    assert result.status_code == 0, result.stderr
    return result.stdout.splitlines()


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
