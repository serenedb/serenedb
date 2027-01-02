from testlib.bench import api


class StorageInstance(api.SqlInstance):
    def query(self, sql):
        return self.conn.query(sql.replace("BENCH_HOME", str(self.server.home)))

    def run(self, case):
        if case.id.startswith("ice_"):
            return api.Outcome(api.digest(self.query(case.sql), case.check))
        self.conn.query("BEGIN")
        try:
            result = self.query(case.sql)
            if case.id.startswith("copy_"):
                result = self.query("SELECT count(*), sum(id) FROM incoming")
            return api.Outcome(api.digest(result, case.check))
        finally:
            self.conn.query("ROLLBACK")

    def explain(self, case):
        return case.title


class Storage(api.SqlBenchmark):
    name = "storage4730"
    in_all = False
    scales = {"ci": ()}
    phases = (("load", ("bench.py", "iceberg.sql")),)
    instance = StorageInstance
    cost = {"ci": 450.0}
    disk_gb = {"ci": (0.0, 1.0)}

    def statements(self, env, side, name):
        if name != "bench.py":
            return super().statements(env, side, name)
        statements = [
            "SET threads = 1",
            "CREATE TABLE incoming(id BIGINT, a INT, b INT, c INT, d INT, e INT, f INT, g INT)",
            "CREATE TABLE to_delete WITH (compaction_interval = 0) AS "
            "SELECT i AS id FROM range(1048576) t(i)",
            "VACUUM (FLUSH_TABLE) to_delete",
        ]
        for width in (4, 128):
            columns = ", ".join(f"((i+{j}) % 17)::INT AS c{j}" for j in range(width))
            statements.append(f"CREATE TABLE wide{width} WITH (compaction_interval = 0) AS "
                              f"SELECT i AS v, {columns} FROM range(32768) t(i)")
            statements.append(f"VACUUM (FLUSH_TABLE) wide{width}")
        for fmt in ("binary", "text"):
            for kind, a in (("plain", "i::INT"), ("nulls", "CASE WHEN i % 2 = 0 THEN i::INT END")):
                stmt = (f"COPY (SELECT i, {a}, i::INT, i::INT, i::INT, i::INT, i::INT, i::INT "
                        f"FROM range(131072) t(i)) TO 'BENCH_HOME/{kind}.{fmt}' (FORMAT {fmt})")
                statements.append(stmt)
        return statements

    def cases(self, side):
        return list(self.queries_for_storage())

    def queries_for_storage(self):
        setup = ("SET threads = 1",)
        for fmt in ("binary", "text"):
            for kind in ("plain", "nulls"):
                sql = f"COPY incoming FROM 'BENCH_HOME/{kind}.{fmt}' (FORMAT {fmt})"
                yield api.Case(f"copy_{fmt}_{kind}", sql, setup)
        for stride in (2, 63, 64, 127, 1024):
            yield api.Case(f"delete_{stride}", f"DELETE FROM to_delete WHERE id % {stride} = 0", setup)
        yield api.Case("delete_run", "DELETE FROM to_delete WHERE id < 350000", setup)
        for width in (4, 128):
            expr = " + ".join(f"c{j}" for j in range(width))
            sql = (f"CREATE INDEX target_idx ON wide{width} USING inverted (({expr})) "
                   "INCLUDE (v included (distinct = 'exact'))")
            yield api.Case(f"rewrite_{width}", sql, setup)
        for name, expr in (("all", ""), ("filtered", ", row_filter = 'p < 15'"),
                           ("selective", ", row_filter = 'p < 4'")):
            sql = f"SELECT count(*), sum(record_count) FROM iceberg_scan_plan('BENCH_HOME/iceberg.metadata.json'{expr})"
            yield api.Case(f"ice_{name}", sql, setup)
        for threads in (1, 4):
            sql = "SELECT count(*), sum(id) FROM iceberg_scan('BENCH_HOME/iceberg.metadata.json') WHERE p > 11 AND p < 15"
            yield api.Case(f"ice_read_{threads}", sql, (f"SET threads = {threads}",))
