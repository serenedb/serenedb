#!/usr/bin/env python3
import argparse
import json
import math
import os
import platform
import signal
import subprocess
import sys
import threading
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
sys.path[:0] = [str(ROOT / "scripts" / "ci"), str(ROOT / "tests" / "drivers" / "harness"), str(HERE)]

from testlib.bench import api
from testlib.suites import bench as suite

import containers
from schemas import GRAPHS

REFERENCE = "serenedb"
RELATIVE_TOLERANCE = 1e-6
STOP_GRACE = 180


@dataclass(frozen=True)
class Engine:
    name: str
    title: str
    script: str
    stems: tuple = ()
    extension: str = ""
    args: tuple = ()


ENGINES = (
    Engine(REFERENCE, "SereneDB", "serenedb_engine.py"),
    Engine("duckpgq", "DuckPGQ", "duckpgq_engine.py", ("duckpgq",), "sql"),
    Engine("kuzu", "Kuzu", "kuzu_engine.py", ("kuzu",), "cypher", ("--module", "kuzu")),
    Engine("ladybug", "LadybugDB", "kuzu_engine.py", ("ladybug", "kuzu"), "cypher", ("--module", "ladybug")),
    Engine("neo4j", "Neo4j", "neo4j_engine.py", ("neo4j",), "cypher"),
    Engine("arangodb", "ArangoDB", "arangodb_engine.py", ("arangodb",), "aql"),
)


class Binaries:
    def __init__(self, folder):
        self.folder = Path(folder)

    def bin(self, name):
        return self.folder / name


def log(message):
    print(f"[{datetime.now():%H:%M:%S}] {message}", file=sys.stderr, flush=True)


def first_existing(folder, names):
    return next((folder / name for name in names if (folder / name).is_file()), None)


def files_of(engine, bench):
    if engine.name == REFERENCE:
        return [bench.dir / name for _, names in bench.phases for name in names], bench.dir / bench.queries
    folder = HERE / "queries" / bench.name
    queries = first_existing(folder, [f"{stem}.{engine.extension}" for stem in engine.stems])
    load = first_existing(folder, [f"{stem}.load.{engine.extension}" for stem in engine.stems])
    return [load] if load else [], queries


def parameters(bench, env):
    values = dict(bench.substitutions(env))
    if bench.name == "gap":
        for row in env.shell("SELECT graph, source FROM 'params.parquet'", bench.folder):
            values[f"{row['graph']}_source"] = row["source"]
    if bench.name == "ldbc-snb":
        for key, value in json.loads((bench.folder / "parameters.json").read_text()).items():
            values[key] = api.sql_string(value) if isinstance(value, str) else value
    return values


def machine_load():
    out = subprocess.run(["top", "-b", "-n", "2", "-d", "1", "-o", "%CPU", "-w", "200"], capture_output=True,
                         text=True).stdout
    second = out.split("\ntop -")[-1].splitlines()
    idle = next((line.split(" ni,")[1].split(" id")[0].strip() for line in second if line.startswith("%Cpu")), "?")
    busy = []
    for line in second:
        fields = line.split()
        if len(fields) >= 12 and fields[0].isdigit() and len(busy) < 3:
            busy.append(f"{fields[11]} ({fields[1]}) {fields[8]}%")
    average = " ".join(f"{v:.2f}" for v in os.getloadavg())
    return f"load average {average}, CPU idle {idle}%, busiest: {'; '.join(busy)}"


def stop(proc):
    if proc.poll() is not None:
        return
    try:
        os.killpg(proc.pid, signal.SIGTERM)
        proc.wait(timeout=STOP_GRACE)
    except subprocess.TimeoutExpired:
        os.killpg(proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass


def kill_leftovers(pids, work):
    for pid in pids:
        try:
            command = Path(f"/proc/{pid}/cmdline").read_bytes().decode(errors="replace")
        except OSError:
            continue
        if str(work) in command:
            log(f"killing the leftover process {pid}")
            os.kill(pid, signal.SIGKILL)


def run_engine(engine, bench, params, args, out, owner):
    loads, queries = files_of(engine, bench)
    work = out.work / engine.name
    argv = ["systemd-run", "--user", "--scope", "--quiet", "-p", f"MemoryMax={args.memory}G", "-p", "MemorySwapMax=0",
            str(args.python), str(HERE / engine.script), "--memory", str(args.memory), "--benchmark", bench.name, "--data", str(bench.folder),
            "--work", str(work), "--queries", str(queries), "--params", json.dumps(params), "--runs",
            str(args.runs), "--timeout", str(args.timeout), "--owner", owner, *engine.args]
    for path in loads:
        argv += ["--load", str(path)]
    if engine.name == REFERENCE:
        argv += ["--serened", str(args.serened), *(f"--server-arg={a}" for a in bench.server_args)]
    events = []
    with open(out.logs / f"{engine.name}.log", "wb") as stderr:
        proc = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=stderr, text=True, start_new_session=True)
        watchdog = threading.Timer(args.engine_timeout, stop, (proc,))
        watchdog.start()
        try:
            for line in proc.stdout:
                try:
                    event = json.loads(line)
                except ValueError:
                    continue
                events.append(event)
                if event["event"] == "load":
                    log(f"{engine.title}: loaded in {event['seconds']:.1f} s")
                elif event["event"] == "case":
                    state = event.get("error") or event.get("skipped") or f"{min(event['hot'], default=event['first']) * 1000:.1f} ms"
                    log(f"{engine.title}: {event['id']}: {state}")
            proc.wait()
        finally:
            watchdog.cancel()
            stop(proc)
            kill_leftovers([e["pid"] for e in events if e["event"] == "process"], work)
            containers.reap(owner)
    if proc.returncode != 0 and not any(e["event"] == "failed" for e in events):
        events.append({"event": "failed", "error": f"the engine process exited with {proc.returncode}, see the log"})
    return events


def sort_key(value):
    if value is None:
        return (0, "")
    if isinstance(value, bool):
        return (1, str(int(value)))
    if isinstance(value, (int, float)):
        return (2, f"{value:.9e}" if value >= 0 else f"-{-value:.9e}")
    return (3, json.dumps(value, sort_keys=True))


def same(a, b):
    if isinstance(a, bool) or isinstance(b, bool):
        return a is b
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        return math.isclose(a, b, rel_tol=RELATIVE_TOLERANCE, abs_tol=1e-12)
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(same(x, y) for x, y in zip(a, b))
    return a == b


def matches(expected, actual, check):
    if check == "none":
        return True
    if check == "count":
        return len(expected) == len(actual)
    if check != "ordered":
        expected = sorted(expected, key=lambda row: [sort_key(v) for v in row])
        actual = sorted(actual, key=lambda row: [sort_key(v) for v in row])
    return same(expected, actual)


def milliseconds(seconds):
    value = seconds * 1000
    return f"{value:.0f}" if value >= 100 else f"{value:.1f}" if value >= 10 else f"{value:.2f}"


def megabytes(size):
    return f"{size / 1e6:.0f} MB"


def cell(case, expected, check, base):
    if case is None:
        return "-", None
    if "skipped" in case:
        return "n/a", None
    if "error" in case:
        return "timeout" if case["error"].startswith("no answer") else "error", None
    hot = min(case["hot"], default=case["first"])
    text = f"{milliseconds(hot)} / {milliseconds(case['first'])}"
    if base:
        ratio = hot / base
        text += f" ({ratio:.0f}x)" if ratio >= 10 else f" ({ratio:.1f}x)" if ratio >= 1 else f" ({ratio:.2f}x)"
    if expected is not None and not matches(expected, case["rows"], check):
        return text + " **MISMATCH**", None
    return text, hot


def report(bench, scale, args, results, loads, reference, checks, notes):
    lines = [f"# Graph benchmark: {bench.name}, {scale} ({', '.join(str(p) for p in bench.scales[scale])})", ""]
    model = next((line.split(": ", 1)[1] for line in Path("/proc/cpuinfo").read_text().splitlines()
                  if line.startswith("model name")), platform.processor())
    memory = int(Path("/proc/meminfo").read_text().split()[1]) / 1e6
    lines += [f"- {datetime.now().astimezone():%Y-%m-%d %H:%M %Z}, {os.cpu_count()} cores ({model}), "
              f"{memory:.0f} GB RAM, Linux {platform.release()}, a machine shared with CI runners",
              f"- data: `{bench.folder}`", f"- {args.runs} repeated runs of a case after its first, "
              f"{args.timeout:.0f} s for a case"]
    lines += [f"- {note}" for note in notes]
    lines += ["", "## Engines", "", "| Engine | Version | Load, s | Staging, s | On disk | Prepare, s |", "|---|---|---|---|---|---|"]
    for engine, events in results.items():
        by_kind = {e["event"]: e for e in events}
        described = by_kind.get("engine", {})
        version = " ".join(str(v) for v in (described.get("version", ""), described.get("settings", "")) if v)
        loaded = by_kind.get("load")
        prepared = by_kind.get("prepare")
        lines.append(f"| {engine.title} | {version or 'failed'} | {loaded['seconds']:.1f} | "
                     f"{loaded.get('staging', 0):.1f} | {megabytes(loaded['bytes'])} | "
                     f"{prepared['seconds'] if prepared else 0:.1f} |" if loaded else f"| {engine.title} | failed | | | | |")
    lines += ["", *(f"- before {engine.title}: {loads[engine.name]}" for engine in results)]
    lines += ["", "## Cases", "",
              "Milliseconds: the fastest repeated run / the first run after a restart, and the fastest run as a "
              f"multiple of {ENGINES[0].title}'s. **MISMATCH** marks rows that differ from {ENGINES[0].title}'s.", "",
              "| Case | " + " | ".join(engine.title for engine in results) + " |",
              "|---|" + "---|" * len(results)]
    cases = {engine.name: {e["id"]: e for e in events if e["event"] == "case"} for engine, events in results.items()}
    order = list(checks) or [case for found in cases.values() for case in found]
    ratios = {engine.name: [] for engine in results}
    problems = []
    for case_id in dict.fromkeys(order):
        base = None
        if REFERENCE in cases and case_id in cases[REFERENCE] and "hot" in cases[REFERENCE][case_id]:
            found = cases[REFERENCE][case_id]
            base = min(found["hot"], default=found["first"])
        row = []
        for engine in results:
            case = cases[engine.name].get(case_id)
            expected = None if engine.name == REFERENCE else reference.get(case_id)
            tags = case.get("tags", {}) if case else {}
            text, hot = cell(case, expected, tags.get("check", checks.get(case_id, "sorted")),
                             None if engine.name == REFERENCE else base)
            if "note" in tags:
                text += " †"
                problems.append(f"- † {engine.title} {case_id}: rows not compared, {tags['note'].replace('_', ' ')}")
            row.append(text)
            if hot and base and engine.name != REFERENCE:
                ratios[engine.name].append(hot / base)
            if case and "error" in case:
                problems.append(f"- {engine.title} {case_id}: {case['error']}")
            elif case and "skipped" in case:
                problems.append(f"- {engine.title} {case_id}: not available, {case['skipped']}")
            elif "MISMATCH" in text:
                problems.append(f"- {engine.title} {case_id}: rows {json.dumps(case['rows'][:5])} against "
                                f"{json.dumps(expected[:5])}")
        lines.append(f"| {case_id} | " + " | ".join(row) + " |")
    means = []
    for engine in results:
        values = ratios[engine.name]
        means.append(f"{math.exp(sum(math.log(v) for v in values) / len(values)):.1f}x of {len(values)}"
                     if values else "")
    lines.append("| geometric mean | " + " | ".join(means) + " |")
    for engine, events in results.items():
        problems += [f"- {engine.title} failed: `{e['error'].strip().splitlines()[-1]}`" for e in events
                     if e["event"] == "failed"]
    if problems:
        lines += ["", "## Mismatches, errors and gaps", "", *problems]
    return "\n".join(lines) + "\n"


def main():
    names = [engine.name for engine in ENGINES]
    ap = argparse.ArgumentParser(description="Run a graph benchmark of tests/bench on SereneDB and its competitors.")
    ap.add_argument("benchmark", choices=sorted(GRAPHS))
    ap.add_argument("--scale", default="", help="a scale of the benchmark (default: its ci scale)")
    ap.add_argument("--engines", default=",".join(names), help=f"comma-separated, of {', '.join(names)}")
    ap.add_argument("--runs", type=int, default=5, help="repeated runs of a case after its first")
    ap.add_argument("--timeout", type=float, default=600.0, help="seconds for one case")
    ap.add_argument("--engine-timeout", type=float, default=6 * 3600.0, help="seconds for one engine")
    ap.add_argument("--memory", type=int, default=32, help="GB an engine may use before it is killed")
    ap.add_argument("--serened", type=Path, default=ROOT / "build_perf" / "bin" / "serened")
    ap.add_argument("--datasets", default="", help="the bench suite's dataset cache (default: as test.py)")
    args = ap.parse_args()
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    home = Path(os.environ.get("SERENEDB_GRAPH_BENCH_DATA", "~/.cache/serenedb-graph-bench")).expanduser()
    args.python = Path(os.environ.get("SERENEDB_GRAPH_BENCH_PYTHON", home / "venv" / "bin" / "python"))
    selected = [engine for engine in ENGINES if engine.name in args.engines.split(",")]
    unknown = set(args.engines.split(",")) - set(names)
    if unknown or not selected:
        ap.error(f"unknown engines: {', '.join(sorted(unknown))}")
    if not args.python.is_file():
        ap.error(f"{args.python} is missing: see README.md, Prerequisites")
    if not args.serened.is_file():
        ap.error(f"{args.serened} is missing: build serenedb with the perf preset or pass --serened")
    bench = next(b for b in suite.discover(ROOT) if b.name == args.benchmark)
    scale = args.scale or bench.default_scale
    if scale not in bench.scales:
        ap.error(f"{bench.name} has no scale {scale}: {', '.join(bench.scales)}")
    stamp = f"{datetime.now():%Y%m%d-%H%M%S}-{bench.name}-{scale}"
    out = SimpleNamespace(work=home / "work", reports=home / "reports", logs=home / "reports" / f"{stamp}-logs")
    out.logs.mkdir(parents=True)
    env = api.Env(ctx=None, run=None, bench=bench, scale=scale,
                  data_root=suite.data_root(SimpleNamespace(bench_data=args.datasets)), work=out.work,
                  prep=Binaries(args.serened.parent), log=log)
    bench.prepare(env)
    params = parameters(bench, env)
    checks = {case.id: case.check for case in api.parse_cases((bench.dir / bench.queries).read_text())}
    stored = home / "reference" / f"{bench.name}-{bench.folder.name}.json"
    reference = json.loads(stored.read_text()) if stored.is_file() else {}
    notes = []
    results, loads = {}, {}
    owner = f"{os.getpid()}"
    for engine in selected:
        if not files_of(engine, bench)[1]:
            notes.append(f"{engine.title} has no queries for {bench.name}")
            continue
        loads[engine.name] = machine_load()
        log(f"{engine.title}: starting, {loads[engine.name]}")
        results[engine] = run_engine(engine, bench, params, args, out, owner)
        if engine.name == REFERENCE:
            reference = {e["id"]: e["rows"] for e in results[engine] if e["event"] == "case" and "rows" in e}
            stored.parent.mkdir(parents=True, exist_ok=True)
            stored.write_text(json.dumps(reference))
    if REFERENCE not in loads:
        notes.append(f"rows are checked against the ones {ENGINES[0].title} returned in an earlier run" if reference
                     else "rows are not checked: no run of this dataset included SereneDB yet")
    with open(out.reports / f"{stamp}.events.jsonl", "w") as fh:
        for engine, events in results.items():
            for event in events:
                fh.write(json.dumps({"engine": engine.name, **event}) + "\n")
    text = report(bench, scale, args, results, loads, reference, checks, notes)
    path = out.reports / f"{stamp}.md"
    path.write_text(text)
    latest = out.reports / f"latest-{bench.name}.md"
    latest.unlink(missing_ok=True)
    latest.symlink_to(path.name)
    print(text)
    log(f"report: {path}")


if __name__ == "__main__":
    main()
