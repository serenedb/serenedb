import re

from testlib.bench import analytics

YEAR = r"(19(8[7-9]|9\d)|20([01]\d|2[0-2]))"


class OnTime(analytics.AnalyticsBenchmark):
    name = "ontime"
    scales = {"smoke": "2010-2010", "ci": "full", "large": "full"}
    dataset_size = re.compile(f"full|{YEAR}-{YEAR}")
    sizes = "full, 1987 to 2022, or years such as 2005-2010"
