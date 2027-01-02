"""An Iceberg REST catalog of one table, `db.events`, that serves from the test process."""

from __future__ import annotations

import http.server
import json
import threading
from pathlib import Path
from urllib.parse import parse_qsl

from shell_harness import ShellTest

TABLE = "/v1/namespaces/db/tables/events"
TABLE_ROUTE = "/v1/{prefix}/namespaces/{namespace}/tables/{table}"


class Catalog:
    def __init__(self, directory: Path, planning_mode: str | None = None, metadata: dict | None = None) -> None:
        self.directory = directory
        self.planning_mode = planning_mode
        self.config: dict[str, str] = {}
        self.conflicts = 0
        self.metadata = metadata or self.without_manifests()
        self.replies: dict[tuple[str, str], list[tuple[int, dict]]] = {}
        self.requests: list[tuple[str, str, dict]] = []
        self.on_commit = lambda: None
        catalog = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args) -> None:
                pass

            def serve(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                data = self.rfile.read(length)
                if self.headers.get_content_type() == "application/x-www-form-urlencoded":
                    body = dict(parse_qsl(data.decode()))
                else:
                    body = json.loads(data) if data else {}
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
        if method == "POST" and path == TABLE:
            if self.conflicts:
                self.conflicts -= 1
                return 409, {"error": {"message": "a newer snapshot", "type": "CommitFailedException", "code": 409}}
            for update in body["updates"]:
                self.commit(update)
            self.on_commit()
        if path == TABLE:
            return 200, self.table()
        return 404, {"error": {"message": f"no {method} {path}", "type": "NotFoundException", "code": 404}}

    def table(self) -> dict:
        config = self.config | ({"scan-planning-mode": self.planning_mode} if self.planning_mode else {})
        return {"metadata-location": f"{self.directory}/v1.metadata.json", "metadata": self.metadata, "config": config}

    def commit(self, update: dict) -> None:
        if update["action"] == "add-snapshot":
            self.metadata["snapshots"].append(update["snapshot"])
            self.metadata["last-sequence-number"] = update["snapshot"]["sequence-number"]
        else:
            assert update["action"] == "set-snapshot-ref", update
            self.metadata["current-snapshot-id"] = update["snapshot-id"]
            self.metadata["refs"][update["ref-name"]] = {"snapshot-id": update["snapshot-id"], "type": "branch"}

    def without_manifests(self) -> dict:
        snapshot = {"snapshot-id": 1, "sequence-number": 1, "timestamp-ms": 1, "schema-id": 0,
                    "manifest-list": f"{self.directory}/missing.avro", "summary": {"operation": "append"}}
        fields = [{"id": 1, "name": "id", "required": False, "type": "long"},
                  {"id": 2, "name": "kind", "required": False, "type": "string"}]
        return {
            "format-version": 2, "table-uuid": "11111111-2222-3333-4444-555555555555", "location": str(self.directory),
            "last-sequence-number": 1, "last-updated-ms": 1, "last-column-id": 2,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": fields}], "current-schema-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}], "default-spec-id": 0, "last-partition-id": 999,
            "sort-orders": [{"order-id": 0, "fields": []}], "default-sort-order-id": 0, "properties": {},
            "current-snapshot-id": 1, "snapshots": [snapshot], "refs": {"main": {"snapshot-id": 1, "type": "branch"}},
        }

    def bodies(self, method: str, path: str) -> list[dict]:
        return [body for m, p, body in self.requests if (m, p) == (method, path)]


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
