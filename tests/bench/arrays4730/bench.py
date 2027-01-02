from testlib.bench import api


class Sample(api.SqlBenchmark):
    name = "arrays4730"
    in_all = False
    scales = {"ci": ()}
    phases = ()
    cost = {"ci": 300.0}
    disk_gb = {"ci": (0.0, 0.1)}

    def cases(self, side):
        return list(self.queries_for_samples())

    def queries_for_samples(self):
        setup = ("SET threads = 1",)
        for size, rows, counts in ((1, 200000, (0, 1)), (8, 100000, (0, 1, 2, 8)),
                                   (256, 10000, (1, 2, 64)), (1000000, 16, (0, 1, 2))):
            for n in counts:
                sql = f"SELECT sum(len(array_sample(array_fill(42, ARRAY[{size}]), {n}))) FROM range({rows})"
                yield api.Case(f"size{size}_pick{n}", sql, setup)
        yield api.Case("mixed", "SELECT sum(len(array_sample(ARRAY[1,2,3,4], (i % 5)::int))) "
                       "FROM range(200000) t(i)", setup)
        yield api.Case("shuffle", "SELECT sum(len(array_shuffle(ARRAY[1,2,3,4,5,6,7,8]))) "
                       "FROM range(100000)", setup)
        yield api.Case("filters", "SELECT count(*) FROM range(1000000) t(i) "
                       "WHERE i % 11 > 2 AND i % 7 = 4 AND i % 13 < 7", setup)
        yield api.Case("groups", "SELECT i % 100003 AS k, count(*) AS n FROM range(1000000) t(i) "
                       "GROUP BY k ORDER BY n DESC, k LIMIT 10", setup)
