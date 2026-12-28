import re

from testlib.bench import analytics


class JsonBench(analytics.AnalyticsBenchmark):
    name = "jsonbench"
    scales = {"smoke": "1m", "ci": "10m", "large": "100m"}
    dataset_size = re.compile(r"1m|10m|100m|1000m")
    sizes = "1m, 10m, 100m or 1000m documents"
