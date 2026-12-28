import importlib
import json
import math
import sys

from testlib.bench import api
from testlib.bench.compare import OURS, row, rows, standing

BIGANN = "https://dl.fbaipublicfiles.com/billion-scale-ann-benchmarks/bigann"
REPO = "serenedb/vectorbench"
PUBLISHED_ON = "c7i.24xlarge"
VIEW = "throughput"
METRIC = "qps"
READABLE = ("point", "interpolated", "above")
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


def reading(doc, query_row, cell):
    group = next((g for g in doc.get("groups") or [] if g.get("key") == query_row.group_key and g.get("view") == VIEW),
                 None)
    found = cell(group, METRIC, query_row.recall)
    return found["value"] if found["status"] in READABLE else None


def comparison(docs, ours, query_rows, cell, machine):
    if not docs:
        return None
    entries = {**{doc.get("name") or pid: doc for pid, doc in docs.items()}, OURS: ours}
    parts, queries = [], []
    for section in dict.fromkeys(r.section for r in query_rows):
        mine = [r for r in query_rows if r.section == section]
        readings = {name: {r.id: reading(doc, r, cell) for r in mine} for name, doc in entries.items()}
        best = {r.id: max((v[r.id] for v in readings.values() if v[r.id] is not None), default=None) for r in mine}
        scores, first = [], {}
        for name, v in readings.items():
            ok = [r.id for r in mine if v[r.id] is not None]
            scores.append((name, math.exp(sum(math.log(best[q] / v[q]) for q in ok) / len(ok)) if ok else None))
            first[name] = (-len(ok),)
        if dict(scores)[OURS] is None or all(s is None for n, s in scores if n != OURS):
            continue
        parts.append(standing(scores, section, "x", first))
        for r in mine:
            others = [(v[r.id], name) for name, v in readings.items() if name != OURS and v[r.id] is not None]
            if readings[OURS][r.id] is not None and others:
                top = max(others)
                queries.append({"query": f"{r.id} {r.filter} k={r.k} recall {r.recall}", "part": section, "unit": "qps",
                                "ours": readings[OURS][r.id], "best": top[0], "best_system": top[1],
                                "ratio": top[0] / readings[OURS][r.id]})
    if not parts:
        return None
    note = {} if machine == PUBLISHED_ON else {"note": f"The published results are from {PUBLISHED_ON}."}
    return {"score": f"vectorbench throughput at the recall targets ({ours['dataset']})", **parts[0], "parts": parts,
            "queries": queries, **note}


def values(doc, query_rows, cell):
    found = [row(r.id, r.section, reading(doc, r, cell), "qps", "higher", filter=r.filter, k=r.k, recall=r.recall)
             for r in query_rows]
    found += [row("", "load", doc.get("load_time"), "s"), row("", "size", doc.get("disk_bytes"), "B")]
    return [r for r in found if r["value"] is not None]


def published_rows(docs, ours, query_rows, cell):
    return {"systems": {OURS: {"system": OURS}, **{pid: {"system": doc.get("name") or pid, "version": doc.get("version"),
                                                         "date": doc.get("date")} for pid, doc in docs.items()}},
            "rows": rows(OURS, values(ours, query_rows, cell)) + [r for pid, doc in docs.items()
                                                                  for r in rows(pid, values(doc, query_rows, cell))]}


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
    aws_scale = "large"
    published_datasets = True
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

    def compare(self, result, machine, checkout):
        repo = checkout(REPO, "/lib/vectorbench/", "/datasets/", "/*/results/*.json")
        sys.path.insert(0, str(repo.path / "lib"))
        try:
            families, frontier, targets = (importlib.import_module(f"vectorbench.{m}")
                                           for m in ("families", "frontier", "targets"))
        finally:
            sys.path.remove(str(repo.path / "lib"))
        family, size = families.split_dataset_id(result["dataset"])
        docs = targets.load_dataset_results(result["dataset"], root=repo.path, include_partial=False)
        query_rows = families.load_family(family, repo.path / "datasets").queries_for(size)
        found = comparison(docs, result, query_rows, frontier.cell, machine)
        return ((found and {"source": f"{REPO}@{repo.revision}", **found}),
                published_rows(docs, result, query_rows, frontier.cell))
