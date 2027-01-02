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

    def statements(self, env, side, name):
        return [
            "SET threads = 1",
            "CREATE TABLE to_delete WITH (compaction_interval = 0) AS "
            "SELECT i AS id FROM range(1048576) t(i)",
            "VACUUM (FLUSH_TABLE) to_delete",
        ]

    def cases(self, side):
        setup = ("SET threads = 1",)
        cases = []
        for stride in (2, 16, 63, 64, 65, 127, 1024):
            cases.append(api.Case(f"delete_{stride}", f"DELETE FROM to_delete WHERE id % {stride} = 0", setup))
        cases.append(api.Case("delete_run", "DELETE FROM to_delete WHERE id < 350000", setup))
        cases.append(api.Case("delete_mix", "DELETE FROM to_delete WHERE id % 521 < 6 OR id % 127 = 0", setup))
        cases.append(api.Case("update_64", "UPDATE to_delete SET id = id + 1048576 WHERE id % 64 = 0", setup))
        return cases
