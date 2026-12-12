from testlib.bench import api

UPSTREAM = "https://raw.githubusercontent.com/prrao87/graph-benchmark/0ba3d9f1c4eae42fa3487d96450f738fce20e767/data/raw"
FILES = ("persons", "cities", "states", "countries", "interests", "follows", "lives_in", "interested_in", "city_in",
         "state_in")


class GraphBench(api.SqlBenchmark):
    name = "graphbench"
    scales = {"smoke": (10_000,), "ci": (100_000,), "1m": (1_000_000,)}
    large_scale = "1m"
    cost = {"smoke": 300.0, "ci": 900.0, "1m": 3600.0}
    disk_gb = {"smoke": (0.01, 0.2), "ci": (0.05, 1.0), "1m": (0.5, 8.0)}

    def prepare(self, env):
        (persons,) = env.params
        cities = env.download(f"{UPSTREAM}/worldcities.csv")
        interests = env.download(f"{UPSTREAM}/interests.csv")
        sql = ((self.dir / "generate.sql").read_text()
               .replace("{{persons}}", str(persons))
               .replace("{{worldcities}}", api.sql_string(cities))
               .replace("{{interests}}", api.sql_string(interests)))
        recipe = api.file_digest(self.dir / "generate.sql")[:12]
        self.folder = env.prepared(f"social_{persons}_{recipe}", lambda tmp: env.shell(sql, tmp))

    def inputs(self, env):
        return tuple(self.folder / f"{name}.parquet" for name in FILES)

    def substitutions(self, env):
        return {name: api.sql_string(self.folder / f"{name}.parquet") for name in FILES}
