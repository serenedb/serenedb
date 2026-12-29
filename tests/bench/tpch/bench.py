from testlib.bench import tpc


class TpcH(tpc.TpcBenchmark):
    name = "tpch"
    generator = "dbgen"
    queries_dir = "third_party/dbgen/queries"
    chunk_sf = 10.0
    cost_per_sf = 900.0
    disk_gb_per_sf = (0.4, 1.5)
