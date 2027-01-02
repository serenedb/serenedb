from testlib.bench import api


class VectorInstance(api.SqlInstance):
    def query(self, sql):
        return self.conn.query(sql.replace("BENCH_HOME", str(self.server.home)))

    def run(self, case):
        if not case.id.startswith("copy_"):
            return super().run(case)
        self.conn.query("BEGIN")
        try:
            self.query(case.sql)
            result = self.conn.query("SELECT count(*), sum(id) FROM incoming")
            return api.Outcome(api.digest(result, case.check))
        finally:
            self.conn.query("ROLLBACK")

    def explain(self, case):
        if case.id.startswith("copy_"):
            return case.title
        return super().explain(case)


class Vectors(api.SqlBenchmark):
    name = "storage4730"
    in_all = False
    scales = {"ci": ()}
    phases = (("load", ("bench.py",)),)
    instance = VectorInstance
    cost = {"ci": 240.0}
    disk_gb = {"ci": (0.0, 1.0)}

    def statements(self, env, side, name):
        statements = [
            "SET threads = 1",
            "CREATE TABLE incoming(id BIGINT, a INT, b INT, c INT, d INT, e INT, f INT, g INT)",
        ]
        for fmt in ("binary", "text"):
            for kind, a in (("plain", "i::INT"), ("nulls", "CASE WHEN i % 2 = 0 THEN i::INT END")):
                stmt = (f"COPY (SELECT i, {a}, i::INT, i::INT, i::INT, i::INT, i::INT, i::INT "
                        f"FROM range(131072) t(i)) TO 'BENCH_HOME/{kind}.{fmt}' (FORMAT {fmt})")
                statements.append(stmt)
        return statements

    def cases(self, side):
        setup = ("SET threads = 1",)
        cases = []
        for fmt in ("binary", "text"):
            for kind in ("plain", "nulls"):
                sql = f"COPY incoming FROM 'BENCH_HOME/{kind}.{fmt}' (FORMAT {fmt})"
                cases.append(api.Case(f"copy_{fmt}_{kind}", sql, setup))
        for name, sql in (
            ("arithmetic", "SELECT sum(i * 3 + 1), min(i), count(i) FROM range(1000000) t(i)"),
            ("filtered", "SELECT sum(i * 5 + 2) FROM range(1000000) t(i) WHERE i % 3 = 0"),
            ("strings", "SELECT sum(length(i::text || repeat('s', 32))) FROM range(250000) t(i)"),
            ("lists", "SELECT sum(len(list_zip([i], [i+1, i+2]))) FROM range(250000) t(i)"),
            ("groups", "SELECT i % 37, sum(i), count(*) FROM range(1000000) t(i) GROUP BY 1 ORDER BY 1"),
        ):
            cases.append(api.Case(name, sql, setup))
        return cases
