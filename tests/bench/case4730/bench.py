from testlib.bench import api


class SimplifyCase(api.SqlBenchmark):
    name = "case4730"
    in_all = False
    scales = {"ci": ()}
    phases = ()
    cost = {"ci": 300.0}
    disk_gb = {"ci": (0.0, 0.1)}

    def cases(self, side):
        return list(self.queries_for_conditions())

    def queries_for_conditions(self):
        for count in (1, 16, 256, 1024):
            yield expression(f"false{count}", ["FALSE"] * count)
        yield expression("null256", ["NULL"] * 256)
        yield expression("mixed256", [f"i = {i}" if i % 2 else "FALSE" for i in range(256)])
        yield expression("early_true", ["i < 3", "TRUE"] + ["FALSE"] * 254)
        for count in (1, 8, 64, 256):
            yield expression(f"dynamic{count}", [f"i = {i}" for i in range(count)])
        yield expression("dynamic_scan", ["i < 2", "i % 5 = 0", "i < 3000"], 1000000)


def expression(name, conditions, rows=32):
    arms = " ".join(f"WHEN {cond} THEN {i}" for i, cond in enumerate(conditions))
    sql = f"SELECT sum(CASE {arms} ELSE i END) FROM range({rows}) t(i)"
    return api.Case(name, sql, ("SET threads = 1",), title=name)
