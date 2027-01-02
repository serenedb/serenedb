from testlib.bench import api


class Strings(api.SqlBenchmark):
    name = "work4730"
    in_all = False
    scales = {"ci": ()}
    phases = ()
    cost = {"ci": 240.0}
    disk_gb = {"ci": (0.0, 0.2)}

    def cases(self, side):
        setup = ("SET threads = 1",)
        cases = []
        for name, rows, expr, suffix in (
            ("batch", 2048, "string_agg(repeat('x', 32), '')", ""),
            ("long", 131072, "string_agg(repeat('x', 32), '')", ""),
            ("nulls", 65536, "string_agg(CASE WHEN i % 5 > 0 THEN i::text END, ',')", ""),
            ("grouped", 65536, "string_agg(i::text, ',')", "GROUP BY i % 37"),
            ("runs", 65536, "string_agg(i::text, ',')", "GROUP BY (i >> 9)"),
            ("filtered", 65536, "string_agg(i::text, '-') FILTER (WHERE i % 3 > 0)", ""),
            ("ordered", 65536, "string_agg(i::text, ',' ORDER BY i DESC)", ""),
        ):
            query = f"SELECT length({expr}) FROM range({rows}) t(i) {suffix}"
            cases.append(api.Case(f"agg_{name}", query, setup))
        cases.append(api.Case("agg_numeric", "SELECT sum(i), avg(i), min(i), count(i) FROM range(1000000) t(i)", setup))
        cases.append(api.Case("agg_other", "SELECT len(list(i)), median(i) FROM range(250000) t(i)", setup))
        return cases
