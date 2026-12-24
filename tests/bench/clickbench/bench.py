import json
import re
import time

from testlib.bench import api

URL = "https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_{}.parquet"
TRIES = re.compile(r"^\[((?:null|[0-9.]+)(?:,(?:null|[0-9.]+))*)\],$")
LINES = {"Load time": "load_time", "Data size": "data_size", "Startup time": "startup_time",
         "Concurrent QPS": "concurrent_qps", "Concurrent error ratio": "concurrent_error_ratio"}
REQUIRED = ("load_time", "data_size")


def value(text):
    text = text.strip()
    if text == "null":
        return None
    return int(text) if text.isdigit() else float(text)


def result(log, template, date, queries):
    tries = []
    found = {}
    for line in log.splitlines():
        line = line.strip()
        m = TRIES.match(line)
        if m:
            tries.append([value(t) for t in m.group(1).split(",")])
            continue
        name, sep, rest = line.partition(":")
        if sep and name in LINES:
            found[LINES[name]] = value(rest)
    missing = [k for k in REQUIRED if found.get(k) is None]
    if missing or len(tries) != queries:
        raise ValueError(f"the log has {len(tries)} of {queries} queries"
                         f"{' and no ' + ', '.join(missing) if missing else ''}: the run did not finish")
    return {"system": template["system"], "date": date, "machine": "", "cluster_size": 1,
            "proprietary": template["proprietary"], "hardware": template.get("hardware", "cpu"),
            "tuned": template["tuned"], "tags": template["tags"], "load_time": found["load_time"],
            "data_size": found["data_size"], "concurrent_qps": found.get("concurrent_qps"),
            "concurrent_error_ratio": found.get("concurrent_error_ratio"),
            "startup_time": found.get("startup_time"), "result": tries}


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

    def published(self, run):
        entry_name = run.entry or "serenedb"
        checkout = run.clone("ClickBench", "lib", "duckdb", "serenedb-parquet", entry_name)
        entry = checkout / entry_name
        run.takes(entry, "SERENED_BIN")
        run.sh(["./benchmark.sh"], entry, {"SERENED_BIN": run.binary()})
        queries = sum(1 for line in (entry / "queries.sql").read_text().split("\n") if line)
        return result(run.output(), json.loads((entry / "template.json").read_text()),
                      time.strftime("%Y-%m-%d", time.gmtime()), queries)
