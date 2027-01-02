from testlib.bench import api


class Work(api.SqlBenchmark):
    name = "work4730"
    in_all = False
    scales = {"ci": ()}
    phases = ()
    cost = {"ci": 300.0}
    disk_gb = {"ci": (0.0, 0.2)}

    def cases(self, side):
        return list(self.queries_for_work())

    def queries_for_work(self):
        setup = ("SET threads = 1",)
        for name, args in (
            ("pair", "[i], [i+1, i+2]"),
            ("empty", "[i], []::bigint[], i % 2 = 0"),
            ("four", "[i], [i+1, i+2], [i+3], [i+4, i+5], true"),
        ):
            yield api.Case(f"zip_{name}", f"SELECT sum(len(list_zip({args}))) FROM range(250000) t(i)", setup)
        for name, bounds, count, rows in (
            ("close", "i, i+1", "1000000, false", 8192),
            ("negative", "-i-3, -i", "3000, true", 4096),
            ("wide", "i, i+10000", "32, false", 32768),
            ("timestamp", "timestamp '1969-12-01', timestamp '1970-01-01'", "128 + i % 2, false", 8192),
            ("calendar", "timestamp '1969-12-01', timestamp '1970-01-01'", "8 + i % 2, true", 8192),
        ):
            sql = f"SELECT sum(len(equi_width_bins({bounds}, {count}))) FROM range({rows}) t(i)"
            yield api.Case(f"bins_{name}", sql, setup)
        for name, expr in (("short", "i::text || ' MiB'"), ("long", "lpad(i::text, 28, '0') || ' MiB'")):
            sql = f"SELECT sum(parse_formatted_bytes({expr})) FROM range(250000) t(i)"
            yield api.Case(f"bytes_{name}", sql, setup)
        for name, left, right in (
            ("decimal", "decimal(12,2)", "decimal(14,4)"),
            ("integer", "bigint", "integer"),
        ):
            tests = ", ".join(f"i::{left} < {j}::{right}" for j in range(512))
            yield api.Case(f"bind_{name}", f"SELECT {tests} FROM range(1) t(i)", setup,
                           title=f"Bind 512 comparisons of {left} and {right}")
        for n, rows in ((2048, 2048), (65536, 65536), (8192, 65536), (1, 1000000)):
            sql = f"SELECT sum(i) FROM range({rows}) t(i) USING SAMPLE {n} ROWS (reservoir, 42)"
            yield api.Case(f"sample_{n}_of_{rows}", sql, setup)
        for name, rows, expr, suffix in (
            ("batch", 2048, "string_agg(repeat('x', 32), '')", ""),
            ("long", 131072, "string_agg(repeat('x', 32), '')", ""),
            ("nulls", 65536, "string_agg(CASE WHEN i % 5 > 0 THEN i::text END, ',')", ""),
            ("grouped", 65536, "string_agg(i::text, ',')", "GROUP BY i % 37"),
        ):
            yield api.Case(f"agg_{name}", f"SELECT length({expr}) FROM range({rows}) t(i) {suffix}", setup)
        yield api.Case("agg_numeric", "SELECT sum(i), avg(i), min(i), count(i) FROM range(1000000) t(i)", setup)
        yield api.Case("agg_other", "SELECT len(list(i)), median(i) FROM range(250000) t(i)", setup)
        columns = ", ".join(f"c{j} BIGINT DEFAULT nextval('dep_seq')" for j in range(128))
        deps = (*setup, "CREATE SEQUENCE IF NOT EXISTS dep_seq",
                *(f"CREATE TABLE IF NOT EXISTS deps{j} ({columns})" for j in range(16)))
        yield api.Case("dep_all", "SELECT count(*) FROM sdb_dependencies()", deps)
        yield api.Case("dep_names", "SELECT object_name, count(*) FROM sdb_dependencies() "
                       "WHERE referenced_object_name = 'dep_seq' GROUP BY object_name", deps)
