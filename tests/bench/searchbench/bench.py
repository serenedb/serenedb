from testlib.bench import api, our_format

PART = "https://public-pme.s3.eu-west-3.amazonaws.com/text_bench/part_000.parquet"
TIED = ("top_k", "recent")
REPO = "serenedb/searchbench"
PUBLISHED_ON = "GCP n2-standard-32"
TIMEOUT = 60


class SearchBench(api.SqlBenchmark):
    name = "searchbench"
    same_layout = True
    wait_before_pairs = True
    queries = "queries.pin"
    scales = {"smoke": 10_000_000, "ci": 100_000_000, "1b": None}
    large_scale = "1b"
    published_rows = True
    cost = {"smoke": 600.0, "ci": 1800.0, "1b": 7200.0}
    disk_gb = {"smoke": (0.5, 3.0), "ci": (4.5, 15.0), "1b": (42.0, 125.0)}

    def cases(self, side):
        cases = super().cases(side)
        for case in cases:
            if case.tags.get("task") in TIED:
                case.check = "count"
        return cases

    def prepare(self, env):
        rows = env.params
        if rows is None:
            self.parquet = env.download(PART)
            return
        full = env.data / "downloads" / "part_000.parquet"
        source = full if full.is_file() else PART

        def slice_rows(tmp):
            env.shell(f"COPY (SELECT * FROM read_parquet({api.sql_string(source)}) LIMIT {rows}) "
                      f"TO 'part_000.parquet' (FORMAT parquet, COMPRESSION zstd)", tmp)

        self.parquet = env.prepared(f"otel_logs_{rows}", slice_rows) / "part_000.parquet"

    def inputs(self, env):
        return (self.parquet,)

    def substitutions(self, env):
        return {"files": api.sql_string(self.parquet)}

    def published(self, run):
        checkout = run.clone("searchbench", "lib", "serenedb")
        run.takes(checkout / "serenedb", "SERENED_BIN")
        python = run.venv(run.work / "venv", "-r", str(checkout / "lib" / "requirements.txt"))
        measured = run.work / "results.json"
        measured.unlink(missing_ok=True)
        run.sh(["./benchmark.sh", "--index"], checkout / "serenedb",
               {"SERENED_BIN": run.binary(), "SEARCHBENCH_DATASET": f"otel_logs_{run.scale}",
                "SEARCHBENCH_DATA_DIR": str(run.work / "data"), "SEARCHBENCH_RESULTS": str(measured),
                "SEARCHBENCH_PYTHON": str(python)})
        return run.load(measured)

    def query_sources(self, checkout, entry=""):
        return our_format.query_sources(checkout, "serenedb/queries.sql")

    def compare(self, result, machine, checkout):
        found, data = our_format.compare(REPO, result, checkout, self.name, TIMEOUT)
        if found and machine != PUBLISHED_ON:
            found["note"] = f"The published results are from {PUBLISHED_ON}, not {machine}."
        return found, data
