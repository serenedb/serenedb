import json

from testlib.bench import api

BIGANN = "https://dl.fbaipublicfiles.com/billion-scale-ann-benchmarks/bigann"
DIMS = 128
HEADER = 8
TRUTH = 100
NUMBERS = [str(i) for i in range(256)]


def write_vectors(raw, csv_path, count):
    with open(raw, "rb") as src, open(csv_path, "w") as out:
        out.write("id,emb\n")
        for i in range(count):
            row = src.read(DIMS)
            if len(row) < DIMS:
                raise RuntimeError(f"{raw} holds {i} vectors, not {count}")
            out.write(f'{i},"[{",".join(map(NUMBERS.__getitem__, row))}]"\n')


def literal(vector):
    return f"'[{vector}]'::FLOAT[{DIMS}]"


class VectorInstance(api.SqlInstance):
    def bind(self, queries, truth):
        self.queries = queries
        self.truth = truth
        return self

    def run(self, case):
        k = int(case.tags.get("k", 10))
        count = min(int(case.tags.get("queries", len(self.queries))), len(self.queries))
        found = 0
        for i in range(count):
            rows = self.conn.query(case.sql.replace("{{q}}", self.queries[i])).rows
            found += len({int(r[0]) for r in rows} & self.truth[i][k])
        return api.Outcome(None, {f"recall@{k}": found / (k * count)})

    def explain(self, case):
        return super().explain(api.Case(case.id, case.sql.replace("{{q}}", self.queries[0])))


class VectorBench(api.SqlBenchmark):
    name = "vectorbench"
    scales = {"smoke": (100_000, 200), "ci": (1_000_000, 1000), "10m": (10_000_000, 1000)}
    large_scale = "10m"
    published_rows = True
    cost = {"smoke": 600.0, "ci": 1800.0, "10m": 7200.0}
    disk_gb = {"smoke": (0.2, 1.0), "ci": (1.2, 4.0), "10m": (12.0, 40.0)}
    phases = (("load", ("create.sql", "load.sql")), ("index", ("index.sql",)), ("compact", ("settle.sql",)))
    instance = VectorInstance

    def prepare(self, env):
        rows, queries = env.params
        base_raw = env.download(f"{BIGANN}/base.1B.u8bin", f"base_{rows}.u8", HEADER, HEADER + rows * DIMS - 1)
        query_raw = env.download(f"{BIGANN}/query.public.10K.u8bin", "query_10k.u8", HEADER)

        def build(tmp):
            write_vectors(base_raw, tmp / "base.csv", rows)
            write_vectors(query_raw, tmp / "queries.csv", queries)
            read = "header = true, columns = {'id': 'BIGINT', 'emb': 'VARCHAR'}"
            env.shell(
                f"CREATE TABLE b AS SELECT id, emb::FLOAT[{DIMS}] AS emb FROM read_csv('base.csv', {read}); "
                f"CREATE TABLE q AS SELECT id, emb::FLOAT[{DIMS}] AS emb FROM read_csv('queries.csv', {read}); "
                f"COPY (SELECT q.id, arg_min(b.id, array_distance(b.emb, q.emb), {TRUTH}) AS ids, "
                f"min(array_distance(b.emb, q.emb), {TRUTH}) AS dists FROM q, b GROUP BY q.id ORDER BY q.id) "
                f"TO 'truth.json' (FORMAT json)", tmp)

        self.folder = env.prepared(f"sift_{rows}_{queries}", build)

    def inputs(self, env):
        return (self.folder / "base.csv",)

    def substitutions(self, env):
        return {"base": api.sql_string(self.folder / "base.csv")}

    def load_truth(self):
        queries = []
        with open(self.folder / "queries.csv") as fh:
            next(fh)
            for line in fh:
                queries.append(literal(line.split(",", 1)[1].strip().strip('"')[1:-1]))
        truth = []
        for line in (self.folder / "truth.json").read_text().splitlines():
            row = json.loads(line)
            by_k = {}
            for k in (10, 100):
                limit = row["dists"][k - 1] + 1e-3
                by_k[k] = {i for i, d in zip(row["ids"], row["dists"]) if d <= limit}
            truth.append(by_k)
        return queries, truth

    def open(self, env, side):
        return super().open(env, side).bind(*self.load_truth())

    def published(self, run):
        dataset = f"wiki-v3-1024-{run.scale}"
        checkout = run.clone("vectorbench", "lib", "datasets", "serenedb-hnsw-quant")
        participant = checkout / "serenedb-hnsw-quant"
        run.takes(participant, "VB_BINARY")
        python = run.venv(checkout / ".venv", "-e", str(checkout))
        data = {"VECTORBENCH_DATA_DIR": str(run.work / "data")}
        run.sh([str(python), "-m", "vectorbench.cli", "prepare", "--dataset", dataset, "--workers", "8"], checkout,
               {**data, "PYTHONPATH": "lib"})
        run.sh(["./benchmark.sh", "--index"], participant,
               {**data, "VB_BINARY": run.binary(), "VECTORBENCH_DATASET": dataset})
        return run.load(participant / "results" / f"serenedb-hnsw-quant_{dataset}.json")
