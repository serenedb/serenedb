import os
import re
from pathlib import Path

from . import api, cycles, our_format

REPO = "serenedb/analyticsbench"
TIMEOUT = 600


def published(bench, run, dataset):
    checkout = run.clone(REPO.split("/")[1], "lib", "serenedb")
    run.takes(checkout / "serenedb", "SERENED_BIN")
    measured = run.work / "results.json"
    measured.unlink(missing_ok=True)
    entry = checkout / "serenedb"
    queries = cycles.analytics_queries(entry / "queries" / f"{bench.name}.sql")
    (entry / "queries" / "first.sql").write_text(f"-- {queries[0][0]}\n{queries[0][1]}\n")
    env = {"SERENED_BIN": run.binary(), "ANALYTICSBENCH_DATASET": dataset,
           "ANALYTICSBENCH_DATA_DIR": str(run.work / "data"), "ANALYTICSBENCH_RESULTS": str(measured),
           "ANALYTICSBENCH_QUERIES": "queries/first.sql"}
    run.sh(["./benchmark.sh"], entry, env)
    c = cycles.Cycles(entry, {**env, "ANALYTICSBENCH_BENCHMARK": bench.name,
                              "ANALYTICSBENCH_DATA_DIR": str(run.work / "data" / dataset)},
                      queries, entry / "serened_data",
                      Path(run.unit.ctx.out_dir).absolute() / "bench" / bench.name / "cycles.json", run.log)
    for i in range(int(os.environ.get("SDB_CYCLE_LOADS", "4"))):
        c.measure(c.load(settle=i % 2 == 1), int(os.environ.get("SDB_CYCLES", "3")))
    return run.load(measured)


def query_sources(bench, checkout):
    return our_format.query_sources(checkout, f"serenedb/queries/{bench.name}.sql")


def compare(bench, result, machine, checkout):
    return our_format.compare(REPO, result, checkout, bench.name, TIMEOUT, lambda e: e.get("machine") == machine)


class AnalyticsBenchmark(api.Benchmark):
    in_all = False
    versus_base = False
    published_datasets = True
    scales = {"smoke": "full", "ci": "full", "large": "full"}
    large_scale = "large"
    dataset_size = re.compile("full")
    sizes = "full"

    def published(self, run):
        return published(self, run, self.name if run.scale == "full" else f"{self.name}_{run.scale}")

    def query_sources(self, checkout, entry=""):
        return query_sources(self, checkout)

    def compare(self, result, machine, checkout):
        return compare(self, result, machine, checkout)
