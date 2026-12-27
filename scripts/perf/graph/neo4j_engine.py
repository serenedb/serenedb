import os
import time

import duckdb
import neo4j

import containers
import staging
from common import TimedOut, directory_size, drive

START_TIMEOUT = 600


class Neo4j:
    def __init__(self, args):
        self.args = args
        self.name = f"serenedb-graph-bench-neo4j-{os.getpid()}"
        self.heap = f"{args.memory // 4}g"
        self.page_cache = f"{args.memory // 4}g"
        self.port = None
        self.driver = None
        self.session = None
        self.data = args.work / "data"
        self.logs = args.work / "logs"
        self.staged = args.work / "import"
        for folder in (self.data, self.logs, self.staged):
            folder.mkdir()

    def describe(self):
        record = self.session.run("CALL dbms.components() YIELD name, versions, edition WHERE name = 'Neo4j Kernel' "
                                  "RETURN versions[0], edition").single()
        gds = self.session.run("RETURN gds.version()").single()[0]
        return {"version": f"{record[0]} {record[1]}, GDS {gds}",
                "settings": f"heap {self.heap}, page cache {self.page_cache}"}

    def stage(self):
        conn = duckdb.connect()
        inputs = []
        for vertex in self.args.graph.vertices:
            source = self.args.data / f"{vertex.file}.parquet"
            select = staging.vertex_select(conn, vertex, source, f"{vertex.key}:ID({vertex.label})")
            conn.execute(f"COPY ({select}) TO '{self.staged / vertex.label}.parquet' (FORMAT parquet)")
            inputs.append(f"--nodes={vertex.label}=/import/{vertex.label}.parquet")
        for edge in self.args.graph.edges:
            source = self.args.data / f"{edge.file}.parquet"
            select = staging.edge_select(conn, edge, source, f":START_ID({edge.source})", f":END_ID({edge.target})",
                                         self.args.params)
            conn.execute(f"COPY ({select}) TO '{self.staged / edge.label}.parquet' (FORMAT parquet)")
            inputs.append(f"--relationships={edge.label}=/import/{edge.label}.parquet")
        conn.close()
        return inputs

    def load(self):
        started = time.perf_counter()
        inputs = self.stage()
        staged = time.perf_counter() - started
        containers.run(self.args.image, "neo4j-admin", "database", "import", "full", "neo4j", "--input-type=parquet",
                       "--id-type=integer", *inputs, owner=self.args.owner, memory=self.args.memory,
                       volumes=((self.data, "/data"), (self.logs, "/logs"), (self.staged, "/import")),
                       timeout=6 * 3600)
        self.start()
        for statement in self.args.statements:
            self.session.run(statement).consume()
        self.session.run("CALL db.awaitIndexes(3600)").consume()
        return {"staging": staged}

    def start(self):
        self.port = containers.free_port()
        env = {
            "NEO4J_AUTH": "none",
            "NEO4J_PLUGINS": '["graph-data-science"]',
            "NEO4J_server_memory_heap_initial__size": self.heap,
            "NEO4J_server_memory_heap_max__size": self.heap,
            "NEO4J_server_memory_pagecache_size": self.page_cache,
            "NEO4J_server_bolt_listen__address": f"127.0.0.1:{self.port}",
            "NEO4J_server_http_enabled": "false",
            "NEO4J_dbms_usage__report_enabled": "false",
        }
        containers.run(self.args.image, name=self.name, owner=self.args.owner, memory=self.args.memory, env=env,
                       detach=True,
                       volumes=((self.data, "/data"), (self.logs, "/logs")))
        self.driver = neo4j.GraphDatabase.driver(f"bolt://127.0.0.1:{self.port}", auth=None)
        deadline = time.monotonic() + START_TIMEOUT
        while True:
            try:
                self.driver.verify_connectivity()
                break
            except Exception:
                if not containers.running(self.name):
                    raise RuntimeError("neo4j exited while starting:\n" + (self.logs / "neo4j.log").read_text()[-3000:])
                if time.monotonic() > deadline:
                    raise RuntimeError(f"neo4j did not answer in {START_TIMEOUT} s:\n" + containers.logs(self.name))
                time.sleep(0.5)
        self.session = self.driver.session()

    def stop(self):
        if self.session:
            self.session.close()
            self.session = None
        if self.driver:
            self.driver.close()
            self.driver = None
        containers.stop(self.name)

    def restart(self):
        self.stop()
        self.start()

    def size(self):
        return directory_size(self.data)

    def execute(self, statement):
        try:
            result = self.session.run(neo4j.Query(statement, timeout=self.args.timeout))
            return result.keys(), [record.values() for record in result]
        except neo4j.exceptions.Neo4jError as e:
            if "TimedOut" in (e.code or "") or "Terminated" in (e.code or ""):
                raise TimedOut from e
            raise

    def recover(self):
        try:
            self.session.close()
            self.session = self.driver.session()
            self.session.run("RETURN 1").consume()
        except Exception:
            self.restart()

    def close(self):
        self.stop()


if __name__ == "__main__":
    drive(Neo4j, extra=((("--image",), {"default": "neo4j:2026.11.0-community"}),))
