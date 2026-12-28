import re

from testlib.bench import analytics


class Ssb(analytics.AnalyticsBenchmark):
    name = "ssb"
    scales = {"smoke": "sf1", "ci": "sf10", "large": "sf100"}
    dataset_size = re.compile(r"sf[1-9]\d*")
    sizes = "a scale factor such as sf30"
