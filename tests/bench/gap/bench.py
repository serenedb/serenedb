from testlib.bench import api

FILES = ("vertices", "kron", "urand")


class Gap(api.SqlBenchmark):
    name = "gap"
    scales = {"smoke": (12,), "ci": (18,), "20": (20,)}
    large_scale = "20"
    cost = {"smoke": 300.0, "ci": 1800.0, "20": 7200.0}
    disk_gb = {"smoke": (0.01, 0.2), "ci": (0.1, 1.0), "20": (0.5, 5.0)}

    def prepare(self, env):
        (scale,) = env.params
        sql = (self.dir / "generate.sql").read_text().replace("{{scale}}", str(scale))
        recipe = api.file_digest(self.dir / "generate.sql")[:12]
        self.folder = env.prepared(f"gap_{scale}_{recipe}", lambda tmp: env.shell(sql, tmp))
        self.sources = env.shell("SELECT graph, source FROM 'params.parquet'", self.folder)

    def inputs(self, env):
        return tuple(self.folder / f"{name}.parquet" for name in FILES)

    def substitutions(self, env):
        return {name: api.sql_string(self.folder / f"{name}.parquet") for name in FILES}

    def parameters(self, env):
        return {f"{row['graph']}_source": row["source"] for row in self.sources}
