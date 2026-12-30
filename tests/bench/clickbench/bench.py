import json
import math
import platform
import re
import shutil
import subprocess
import time
from pathlib import Path

from testlib.bench import api
from testlib.bench.compare import OURS, query, row, rows, standing

URL = "https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_{}.parquet"
TRIES = re.compile(r"^\[((?:null|[0-9.]+)(?:,(?:null|[0-9.]+))*)\],$")
LINES = {"Load time": "load_time", "Data size": "data_size", "Startup time": "startup_time",
         "Concurrent QPS": "concurrent_qps", "Concurrent error ratio": "concurrent_error_ratio"}
REQUIRED = ("load_time", "data_size")
UPSTREAM = "ClickHouse/ClickBench"
PUBLISHED = "data.generated.js"
TIME_ADD = 0.01
MISSING_PENALTY = 2
MISSING_TIME = 300
SHARES = {"hot": 0.6, "cold": 0.2, "load": 0.1, "size": 0.1}
CATEGORIES = {"elite", "production", "challenger", "retired"}
SYSTEM_FIELDS = ("system", "date", "category", "tuned", "tags", "hardware", "proprietary", "cluster_size")
TIED = ("Q12", "Q18", "Q19", "Q22", "Q23", "Q25", "Q31", "Q32", "Q33", "Q39", "Q40", "Q41")


def value(text):
    text = text.strip()
    if text == "null":
        return None
    return int(text) if text.isdigit() else float(text)


def result(log, template, date, queries):
    tries = []
    found = {}
    for line in log.splitlines():
        line = line.strip()
        m = TRIES.match(line)
        if m:
            tries.append([value(t) for t in m.group(1).split(",")])
            continue
        name, sep, rest = line.partition(":")
        if sep and name in LINES:
            found[LINES[name]] = value(rest)
    missing = [k for k in REQUIRED if found.get(k) is None]
    if missing or len(tries) != queries:
        raise ValueError(f"the log has {len(tries)} of {queries} queries"
                         f"{' and no ' + ', '.join(missing) if missing else ''}: the run did not finish")
    return {"system": template["system"], "date": date, "machine": "", "cluster_size": 1,
            "proprietary": template["proprietary"], "hardware": template.get("hardware", "cpu"),
            "tuned": template["tuned"], "tags": template["tags"], "load_time": found["load_time"],
            "data_size": found["data_size"], "concurrent_qps": found.get("concurrent_qps"),
            "concurrent_error_ratio": found.get("concurrent_error_ratio"),
            "startup_time": found.get("startup_time"), "result": tries}


def excluded(entry, part):
    tags = entry.get("tags") or []
    if part == "size":
        return not (entry.get("data_size") or 0) >= 1e9
    if part == "load":
        return not (entry.get("load_time") or 0) >= 5 or "stateless" in tags or "in-memory" in tags
    if part == "cold":
        return "in-memory" in tags or "no-cold" in tags
    return part == "combined" and "in-memory" in tags


def runs(entry, q):
    t = entry["result"][q]
    start = entry.get("startup_time") or 0
    if (t is None or t[0] is None or start <= 0 or excluded(entry, "cold")
            or entry.get("query_time_includes_startup") == "yes"):
        return t
    return [t[0] + start, t[1], t[2]]


def timing(t, part):
    if t is None:
        return None
    if part == "cold":
        return t[0]
    return min(t[1], t[2]) if t[1] is not None and t[2] is not None else None


def baseline(entries, queries):
    cold = [e for e in entries if not excluded(e, "cold")]
    rows = []
    for q in range(queries):
        row = []
        for i in range(3):
            got = [t[i] for e in (cold if i == 0 else entries) if (t := runs(e, q)) is not None and t[i] is not None]
            row.append(min(got) if got else None)
        rows.append(row)
    return rows


def relative(entry, base, part):
    times = [timing(runs(entry, q), part) for q in range(len(entry["result"]))]
    penalty = MISSING_PENALTY * max([MISSING_TIME] + [t for t in times if t is not None])
    logs = [math.log((TIME_ADD + (t if t is not None else penalty)) / (TIME_ADD + b))
            for t, b in zip(times, (timing(row, part) for row in base)) if b is not None]
    return math.exp(sum(logs) / len(logs)) if logs else None


def ratio(entry, base, least, part):
    if part in ("hot", "cold"):
        return relative(entry, base, part)
    return entry["load_time" if part == "load" else "data_size"] / least[part]


def combined(entry, base, least):
    shares = dict(SHARES)
    if excluded(entry, "cold"):
        shares["hot"] += shares.pop("cold")
    for part in ("load", "size"):
        if excluded(entry, part):
            shares.pop(part)
    logs = sum(share * math.log(ratio(entry, base, least, part)) for part, share in shares.items())
    return math.exp(logs / sum(shares.values()))


def comparison(published, ours, machine):
    ours = {**ours, "system": OURS, "machine": machine}
    queries = len(ours["result"])
    entries = [e for e in published if e["machine"] == machine and e.get("tuned", "no") == "no"
               and (e.get("hardware") or "cpu") == "cpu" and e.get("category") in CATEGORIES
               and not excluded(e, "combined") and len(e["result"]) == queries] + [ours]
    if len(entries) == 1:
        return None
    base = baseline(entries, queries)
    least = {"load": min(e["load_time"] for e in entries if not excluded(e, "load")),
             "size": min(e["data_size"] for e in entries if not excluded(e, "size"))}
    parts = [standing([(e["system"], combined(e, base, least)) for e in entries], "combined", "x"),
             standing([(e["system"], relative(e, base, "hot")) for e in entries], "hot", "x"),
             standing([(e["system"], relative(e, base, "cold")) for e in entries if not excluded(e, "cold")],
                      "cold", "x"),
             standing([(e["system"], e["load_time"]) for e in entries if not excluded(e, "load")], "load", "s"),
             standing([(e["system"], e["data_size"]) for e in entries if not excluded(e, "size")], "size", "B")]
    per_query = []
    for part in ("hot", "cold"):
        rivals = [e for e in entries if e["system"] != OURS and (part == "hot" or not excluded(e, "cold"))]
        for q in range(queries):
            mine = timing(runs(ours, q), part)
            best = min(((timing(runs(e, q), part), e["system"]) for e in rivals
                        if timing(runs(e, q), part) is not None), default=None)
            if mine is not None and best is not None:
                per_query.append(query(f"Q{q}", part, mine, best, TIME_ADD))
    return {**parts[0], "parts": parts[1:], "queries": per_query}


def values(entry):
    found = [row(f"Q{q}", part, timing(runs(entry, q), part), "s") for q in range(len(entry["result"]))
             for part in ("hot", "cold")]
    found += [row("", "load", entry.get("load_time"), "s"), row("", "size", entry.get("data_size"), "B")]
    return [r for r in found if r["value"] is not None]


def published_rows(published, ours, machine):
    same = [e for e in published if e["machine"] == machine and len(e["result"]) == len(ours["result"])]
    return {"systems": {OURS: {"system": OURS}, **{e["source"]: {k: e.get(k) for k in SYSTEM_FIELDS} for e in same}},
            "rows": rows(OURS, values(ours)) + [r for e in same for r in rows(e["source"], values(e))]}


class ClickBench(api.SqlBenchmark):
    name = "clickbench"
    queries = "queries.pin"
    scales = {"smoke": (0,), "ci": tuple(range(0, 100, 10)), "full": tuple(range(100))}
    large_scale = "full"
    cost = {"smoke": 300.0, "ci": 1200.0, "full": 5400.0}
    disk_gb = {"smoke": (0.2, 1.0), "ci": (1.5, 8.0), "full": (15.0, 80.0)}

    def cases(self, side):
        found = [api.Case(f"Q{i:02d}", sql) for i, sql in enumerate(api.split_statements(self.query_text(side)), 1)]
        for case in found:
            if case.id in TIED:
                case.tags["check"] = case.check = "count"
        return found

    def inputs(self, env):
        return [env.data / "downloads" / f"hits_{i}.parquet" for i in env.params]

    def prepare(self, env):
        for i in env.params:
            env.download(URL.format(i))

    def substitutions(self, env):
        return {"files": api.sql_list(self.inputs(env))}

    def published(self, run):
        entry_name = run.entry or "serenedb"
        checkout = run.clone("ClickBench", "lib", "duckdb", "serenedb-parquet", entry_name)
        entry = checkout / entry_name
        run.takes(entry, "SERENED_BIN")
        root = Path(run.unit.ctx.root)
        probe = root / "tests" / "drivers" / "probe"
        plan = json.loads((probe / "plan.json").read_text())
        out = Path(run.unit.ctx.out_dir).absolute() / "bench" / self.name / "probe"
        out.mkdir(parents=True, exist_ok=True)
        for side, build in plan["sides"].items():
            digest, _, setting = build.partition("?")
            found = Path(run.binary())
            if digest:
                fetched = subprocess.run(["python3", "scripts/ci/ci.py", "fetch", "--config", "bench", "--arch", platform.machine(),
                                          "--digest", digest], cwd=root, capture_output=True, text=True)
                if fetched.returncode != 0:
                    raise RuntimeError(f"no build {digest}: {fetched.stderr[-2000:]}")
                found = Path(fetched.stdout.split()[-1]) / "bin" / "serened"
            (entry / "sides" / side).mkdir(parents=True)
            shutil.copy(found, entry / "sides" / side / "serened")
            (entry / "sides" / side / "setting").write_text(setting)
        text = (entry / "queries.sql").read_text()
        (entry / "probe.sql").write_text(text.rstrip("\n") + "\n" + (probe / "more.sql").read_text())
        (entry / "queries.sql").write_text(text.split("\n")[0] + "\n")
        env = {"SERENED_BIN": str(probe / "server.sh"), "PROBE_SERVER": str(entry / "sides" / next(iter(plan["sides"])) / "serened"),
               "PROBE_SIDES": str(entry / "sides"), "PROBE_OUT": str(out), "BENCH_CONCURRENT_DURATION": "0"}
        run.sh(["./benchmark.sh"], entry, env)
        run.sh(["bash", probe / "run.sh", plan["rounds"], plan["tries"], *plan["queries"], "--", *plan["sides"]], entry, env)
        for more in plan.get("more", []):
            run.sh(["bash", probe / "run.sh", more["rounds"], more["tries"], *more["queries"], "--", *plan["sides"]], entry, env)
        run.sh(["python3", probe / "evaluate.py", out, plan["tries"]], entry, env)
        raise RuntimeError("the probe is done, and red on purpose, so that nothing of it is stored: see driver.log and probe/")

    def query_sources(self, checkout, entry=""):
        path = f"{entry or 'serenedb'}/queries.sql"
        lines = [(n, line) for n, line in enumerate((checkout / path).read_text().split("\n"), 1) if line]
        return {f"Q{q}": {"path": path, "line": n, "sql": line} for q, (n, line) in enumerate(lines)}

    def compare(self, result, machine, checkout):
        repo = checkout(UPSTREAM, PUBLISHED)
        text = (repo.path / PUBLISHED).read_text()
        published = json.loads(text[text.index("["):text.rindex("]") + 1])
        found = comparison(published, result, machine)
        return (found and {"source": f"{UPSTREAM}@{repo.revision}", "score": "ClickBench combined", **found},
                published_rows(published, result, machine))
