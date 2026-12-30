from testlib.bench import api


class RepeatedInstance(api.SqlInstance):
    checks = {
        "bits": "SELECT count(*), sum(bit_count(v)) FROM bit_import",
        "arrays": "SELECT count(*), sum(v[128]) FROM array_import",
        "ips": "SELECT count(*), sum(len(v)) FROM ip_import",
        "include": "SELECT count(*) FROM scan_cover_idx",
        "wide": "SELECT count(*) FROM wide_cover_idx",
        "alprd": "SELECT count(*) FROM scan_alprd_idx",
        "hnsw": "SELECT count(*) FROM scan_build_hnsw",
        "tq": "SELECT count(*) FROM scan_build_tq",
    }

    def sql(self, sql):
        return sql.replace("BENCH_HOME", str(self.server.home))

    def query(self, sql):
        return self.conn.query(self.sql(sql))

    def run(self, case):
        if case.tags.get("tx") != "rollback":
            return api.Outcome(api.digest(self.query(case.sql), case.check))
        self.conn.query("BEGIN")
        try:
            result = self.query(case.sql)
            if "verify" in case.tags:
                result = self.query(self.checks[case.tags["verify"]])
            return api.Outcome(api.digest(result, case.check))
        finally:
            self.conn.query("ROLLBACK")

    def explain(self, case):
        if "tx" in case.tags:
            return case.title
        rows = self.query("EXPLAIN " + case.sql).text()
        return "\n".join("\t".join(v or "" for v in row) for row in rows)


class RepeatedWork(api.SqlBenchmark):
    name = "repeated-work"
    wait_before_pairs = True
    scales = {"ci": 1}
    large_scale = "ci"
    cost = {"ci": 450.0}
    disk_gb = {"ci": (0.01, 2.0)}
    in_all = False
    instance = RepeatedInstance
    phases = (("load", ("load.sql", "../../../resources/otel/otel_schema.sql", "otel.sql",
                        "settle.sql", "planner.sql", "scans.sql", "iceberg.sql")),)

    def cases(self, side):
        cases = super().cases(side)
        for name in ("otel-queries.sql", "planner-queries.sql", "scan-queries.sql", "index.sql", "iceberg-queries.sql"):
            cases.extend(api.parse_cases(side.read(self.dir / name)))
        for case in cases:
            if case.tags.get("batch") == "yes":
                case.sql = ";\n".join((*case.setup, case.sql))
                case.setup = ()
            case.setup = ("SET threads = 1", *case.setup)
        return cases
