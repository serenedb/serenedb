from testlib.bench import api

URL = "https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_{}.parquet"


class ClickBench(api.SqlBenchmark):
    name = "clickbench"
    scales = {"smoke": (0,), "ci": tuple(range(0, 100, 10)), "full": tuple(range(100))}
    large_scale = "full"
    cost = {"smoke": 300.0, "ci": 1200.0, "full": 5400.0}
    disk_gb = {"smoke": (0.2, 1.0), "ci": (1.5, 8.0), "full": (15.0, 80.0)}

    def inputs(self, env):
        return [env.data / "downloads" / f"hits_{i}.parquet" for i in env.params]

    def prepare(self, env):
        for i in env.params:
            env.download(URL.format(i))

    def substitutions(self, env):
        return {"files": api.sql_list(self.inputs(env))}
