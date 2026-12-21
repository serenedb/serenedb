from testlib.bench import tpc


class TpcDs(tpc.TpcBenchmark):
    name = "tpcds"
    generator = "dsdgen"
    queries_dir = "third_party/dsdgen/queries"
    cost_per_sf = 2100.0
    disk_gb_per_sf = (0.5, 2.0)
