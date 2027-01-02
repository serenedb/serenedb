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
            "CREATE TABLE replaced (id BIGINT CHECK (id >= 0)) WITH (compaction_interval = 0)",
            "INSERT INTO replaced SELECT i FROM range(1048576) t(i)",
            "VACUUM (FLUSH_TABLE) replaced",
        ]

    def cases(self, side):
        setup = ("SET threads = 1",)
        return [
            api.Case(f"replace_{stride}", f"UPDATE replaced SET id = id + 1048576 WHERE id % {stride} = 0", setup)
            for stride in (2, 63, 64, 127)
        ]
