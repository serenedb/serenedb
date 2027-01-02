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
    widths = (4, 128, 512)

    def statements(self, env, side, name):
        statements = [
            "SET threads = 1",
            "CREATE TABLE to_delete WITH (compaction_interval = 0) AS "
            "SELECT i AS id FROM range(1048576) t(i)",
            "VACUUM (FLUSH_TABLE) to_delete",
        ]
        for width in self.widths:
            columns = ", ".join(f"((i+{j}) % 17)::INT AS c{j}" for j in range(width))
            statements.append(f"CREATE TABLE wide{width} WITH (compaction_interval = 0) AS "
                              f"SELECT i AS v, {columns} FROM range(32768) t(i)")
            statements.append(f"VACUUM (FLUSH_TABLE) wide{width}")
        return statements

    def cases(self, side):
        return list(self.queries_for_storage())

    def queries_for_storage(self):
        setup = ("SET threads = 1",)
        for stride in (2, 63, 64, 127, 1024):
            yield api.Case(f"delete_{stride}", f"DELETE FROM to_delete WHERE id % {stride} = 0", setup)
        yield api.Case("delete_run", "DELETE FROM to_delete WHERE id < 350000", setup)
        yield api.Case("update_64", "UPDATE to_delete SET id = id + 1048576 WHERE id % 64 = 0", setup)
        for width in self.widths:
            terms = [f"c{j}" for j in range(width)]
            while len(terms) > 1:
                terms = [f"({a} + {b})" for a, b in zip(terms[::2], terms[1::2])]
            sql = (f"CREATE INDEX target_idx ON wide{width} USING inverted ({terms[0]}) "
                   "INCLUDE (v included (distinct = 'exact'))")
            yield api.Case(f"rewrite_{width}", sql, setup)
