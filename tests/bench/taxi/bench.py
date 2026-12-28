import re

from testlib.bench import analytics


class Taxi(analytics.AnalyticsBenchmark):
    name = "taxi"
    scales = {"smoke": "1", "ci": "8", "large": "65"}
    dataset_size = re.compile(r"[1-9]|[1-5]\d|6[0-5]")
    sizes = "1 to 65 files of about 20 million trips"
