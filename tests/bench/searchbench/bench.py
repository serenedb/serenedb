import json
import math

from testlib.bench import api
from testlib.bench.compare import OURS, query, standing

PART = "https://public-pme.s3.eu-west-3.amazonaws.com/text_bench/part_000.parquet"
TIED = ("top_k", "recent")
REPO = "serenedb/searchbench"
PUBLISHED_ON = "GCP n2-standard-32"
SMOOTH = 0.01
TIMEOUT = 60


def timing(entry, i, part):
    t = entry["result"][i]
    if not isinstance(t, list):
        return None
    if part == "cold":
        return t[0] if isinstance(t[0], (int, float)) else None
    hot = [x for x in t[1:] if isinstance(x, (int, float))]
    return min(hot) if hot else None


def cap(entry, part):
    hot = entry["query_timeout"] if entry.get("query_timeout") is not None else TIMEOUT
    return entry["cold_timeout"] if part == "cold" and entry.get("cold_timeout") is not None else hot


def comparison(published, ours, machine):
    entries = [e for e in published if e.get("dataset") == ours["dataset"]] + [{**ours, "system": OURS}]
    if len(entries) == 1:
        return None
    ids = [tag["id"] for tag in ours["query_tags"]]
    parts, rows = [], []
    for part in ("hot", "cold"):
        times = {e["system"]: {tag["id"]: timing(e, i, part) for i, tag in enumerate(e.get("query_tags") or [])}
                 for e in entries}
        done = {e["system"]: {q: t for q, t in times[e["system"]].items()
                              if t is not None and not 0 < cap(e, part) <= t} for e in entries}
        fastest = {q: min((t[q] for t in times.values() if t.get(q) is not None), default=None) for q in ids}
        scores, first = [], {}
        for system, finished in done.items():
            logs = [math.log((SMOOTH + finished[q]) / (SMOOTH + fastest[q])) for q in ids
                    if q in finished and fastest[q] is not None]
            scores.append((system, math.exp(sum(logs) / len(logs)) if logs else None))
            first[system] = (-sum(times[system].get(q) is not None for q in ids), -sum(q in finished for q in ids))
        parts.append(standing(scores, part, "x", first))
        for q in ids:
            best = min(((t[q], s) for s, t in done.items() if s != OURS and q in t), default=None)
            if q in done[OURS] and best is not None:
                rows.append(query(q, part, done[OURS][q], best, SMOOTH))
    note = {} if machine == PUBLISHED_ON else {"note": f"The published results are from {PUBLISHED_ON}, not {machine}."}
    return {"score": f"searchbench hot ({ours['dataset']})", **parts[0], "parts": parts, "queries": rows, **note}


class SearchBench(api.SqlBenchmark):
    name = "searchbench"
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

    def compare(self, result, machine, checkout):
        repo = checkout(REPO, "/*/results/*.json")
        published = [json.loads(p.read_text()) for p in sorted(repo.path.glob("*/results/*.json"))]
        found = comparison(published, result, machine)
        return found and {"source": f"{REPO}@{repo.revision}", **found}
