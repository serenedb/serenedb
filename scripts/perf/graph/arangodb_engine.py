import os
import time

import duckdb
from arango import ArangoClient
from arango.exceptions import AQLQueryExecuteError

import containers
import staging
from common import TimedOut, directory_size, drive

START_TIMEOUT = 300
QUERY_KILLED = 1500


class ArangoDb:
    def __init__(self, args):
        self.args = args
        self.name = f"serenedb-graph-bench-arangodb-{os.getpid()}"
        self.port = None
        self.db = None
        self.data = args.work / "data"
        self.apps = args.work / "apps"
        self.staged = args.work / "import"
        for folder in (self.data, self.apps, self.staged):
            folder.mkdir()

    def describe(self):
        details = self.db.version(details=True)
        return {"version": f"{details['version']} {details['license']}"}

    def endpoint(self):
        return f"tcp://127.0.0.1:{self.port}"

    def start(self):
        self.port = containers.free_port()
        containers.run(self.args.image, "arangod", "--server.endpoint", self.endpoint(), name=self.name,
                       owner=self.args.owner, memory=self.args.memory,
                       env={"ARANGO_NO_AUTH": "1", "SKIP_DATABASE_INIT": "1"}, detach=True,
                       volumes=((self.data, "/var/lib/arangodb3"), (self.apps, "/var/lib/arangodb3-apps"),
                                (self.staged, "/import")))
        client = ArangoClient(hosts=f"http://127.0.0.1:{self.port}", request_timeout=self.args.timeout + 60)
        self.db = client.db("_system")
        deadline = time.monotonic() + START_TIMEOUT
        while True:
            try:
                self.db.version()
                return
            except Exception:
                if not containers.running(self.name):
                    raise RuntimeError("arangod exited while starting")
                if time.monotonic() > deadline:
                    raise RuntimeError(f"arangod did not answer in {START_TIMEOUT} s:\n" + containers.logs(self.name))
                time.sleep(0.5)

    def stage(self):
        conn = duckdb.connect()
        for vertex in self.args.graph.vertices:
            source = self.args.data / f"{vertex.file}.parquet"
            conn.execute(f"COPY (SELECT CAST({staging.quoted(vertex.key)} AS VARCHAR) AS _key, * FROM '{source}') "
                         f"TO '{self.staged / vertex.label}.jsonl' (FORMAT json)")
        for edge in self.args.graph.edges:
            source = self.args.data / f"{edge.file}.parquet"
            select = staging.edge_select(conn, edge, source, "_from", "_to", self.args.params, "VARCHAR")
            conn.execute(f"COPY ({select}) TO '{self.staged / edge.label}.jsonl' (FORMAT json)")
        conn.close()

    def load_collection(self, name, *options):
        containers.docker("exec", self.name, "arangoimport", "--server.endpoint", self.endpoint(),
                          "--server.authentication", "false", "--file", f"/import/{name}.jsonl", "--type", "jsonl",
                          "--collection", name, "--create-collection", "true", "--threads", str(os.cpu_count()),
                          *options, timeout=6 * 3600)

    def load(self):
        started = time.perf_counter()
        self.stage()
        staged = time.perf_counter() - started
        self.start()
        for vertex in self.args.graph.vertices:
            self.load_collection(vertex.label)
        for edge in self.args.graph.edges:
            self.load_collection(edge.label, "--create-collection-type", "edge", "--from-collection-prefix",
                                 edge.source, "--to-collection-prefix", edge.target)
        return {"staging": staged}

    def stop(self):
        self.db = None
        containers.stop(self.name)

    def restart(self):
        self.stop()
        self.start()

    def size(self):
        return directory_size(self.data)

    def execute(self, statement):
        try:
            cursor = self.db.aql.execute(statement, max_runtime=self.args.timeout, batch_size=10000)
            rows = [row if isinstance(row, list) else [row] for row in cursor]
        except AQLQueryExecuteError as e:
            if e.error_code == QUERY_KILLED:
                raise TimedOut from e
            raise
        return [f"c{i}" for i in range(len(rows[0]) if rows else 0)], rows

    def recover(self):
        try:
            self.db.version()
        except Exception:
            self.restart()

    def close(self):
        containers.stop(self.name)


if __name__ == "__main__":
    drive(ArangoDb, extra=((("--image",), {"default": "arangodb:3.12.14"}),))
