import re

from testlib.bench import analytics


class CoffeeShop(analytics.AnalyticsBenchmark):
    name = "coffeeshop"
    scales = {"smoke": "1m", "ci": "50m", "large": "500m"}
    dataset_size = re.compile(r"[1-9]\d*m")
    sizes = "millions of orders such as 100m"
