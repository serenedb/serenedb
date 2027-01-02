from testlib.bench import api


class ChangesInstance(api.SqlInstance):
    def run(self, case):
        self.conn.query("BEGIN")
        try:
            return super().run(case)
        finally:
            self.conn.query("ROLLBACK")

    def explain(self, case):
        return case.title


class Changes(api.SqlBenchmark):
    name = "storage4730"
    in_all = False
    scales = {"ci": ()}
    phases = (("load", ("bench.py",)),)
    instance = ChangesInstance
    cost = {"ci": 240.0}
    disk_gb = {"ci": (0.0, 1.0)}

    widths = (4, 128, 512, 1024)

    def statements(self, env, side, name):
        statements = ["SET threads = 1"]
        for width in self.widths:
            columns = ", ".join(f"((i+{j}) % 17)::INT AS c{j}" for j in range(width))
            statements.append(f"CREATE TABLE wide{width} WITH (compaction_interval = 0) AS "
                              f"SELECT i AS v, {columns} FROM range(32768) t(i)")
            statements.append(f"VACUUM (FLUSH_TABLE) wide{width}")
        return statements

    def cases(self, side):
        setup = ("SET threads = 1",)
        cases = []
        for width in self.widths:
            terms = [f"c{j}" for j in range(width)]
            while len(terms) > 1:
                terms = [f"({a} + {b})" for a, b in zip(terms[::2], terms[1::2])]
            sql = (f"CREATE INDEX target_idx ON wide{width} USING inverted ({terms[0]}) "
                   "INCLUDE (v included (distinct = 'exact'))")
            cases.append(api.Case(f"rewrite_{width}", sql, setup))
        return cases
