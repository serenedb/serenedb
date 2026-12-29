import argparse
import json
import re
import shutil
import signal
import sys
import time
import traceback
from decimal import Decimal
from pathlib import Path

from schemas import GRAPHS

HEADER = re.compile(r"^(?:--|//)\s*(\S+)\s*(.*)$")
PLACEHOLDER = re.compile(r"\{\{(\w+)\}\}")
PREPARE = "@prepare"
SKIP = "skip"


class TimedOut(Exception):
    pass


def emit(event, **fields):
    print(json.dumps({"event": event, **fields}), flush=True)


def split_statements(text):
    statements = []
    buf = []
    quote = None
    for c in text:
        if quote:
            buf.append(c)
            if c == quote:
                quote = None
        elif c in "'\"`":
            quote = c
            buf.append(c)
        elif c == ";":
            statements.append("".join(buf).strip())
            buf = []
        else:
            buf.append(c)
    statements.append("".join(buf).strip())
    return [s for s in statements if s]


def fill(text, params):
    def value(m):
        if m.group(1) not in params:
            raise KeyError(f"no value for {{{{{m.group(1)}}}}}")
        return str(params[m.group(1)])

    return PLACEHOLDER.sub(value, text)


def parse_cases(text, params):
    cases = []
    header = None
    body = []

    def flush():
        if header is None:
            return
        statements = split_statements(fill("\n".join(body), params))
        if statements or SKIP in header[1]:
            cases.append({"id": header[0], "tags": header[1], "statements": statements})

    for line in text.splitlines():
        m = HEADER.match(line.strip())
        if m:
            flush()
            header = (m.group(1), dict(t.split("=", 1) for t in m.group(2).split() if "=" in t))
            body = []
        elif line.strip():
            body.append(line)
    flush()
    return cases


def normalize(value):
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        return value if value == value else None
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, bytes):
        return value.decode(errors="replace")
    if isinstance(value, (list, tuple)):
        return [normalize(v) for v in value]
    if isinstance(value, dict):
        return {str(k): normalize(v) for k, v in value.items()}
    for name in ("isoformat", "iso_format"):
        if hasattr(value, name):
            return getattr(value, name)()
    return str(value)


def directory_size(path):
    path = Path(path)
    if path.is_file():
        return path.stat().st_size
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file() and not p.is_symlink())


def arguments(extra=()):
    ap = argparse.ArgumentParser()
    ap.add_argument("--benchmark", required=True)
    ap.add_argument("--data", required=True, type=Path)
    ap.add_argument("--work", required=True, type=Path)
    ap.add_argument("--load", type=Path, action="append", default=[])
    ap.add_argument("--queries", required=True, type=Path)
    ap.add_argument("--params", default="{}")
    ap.add_argument("--runs", type=int, default=5)
    ap.add_argument("--timeout", type=float, default=600.0)
    ap.add_argument("--owner", default="")
    ap.add_argument("--memory", type=int, default=32)
    for flags, options in extra:
        ap.add_argument(*flags, **options)
    args = ap.parse_args()
    args.params = json.loads(args.params)
    args.graph = GRAPHS[args.benchmark]
    args.statements = [s for path in args.load for s in split_statements(fill(path.read_text(), args.params))]
    return args


def run_statements(engine, statements):
    columns, rows = [], []
    for statement in statements:
        columns, rows = engine.execute(statement)
    return list(columns), [normalize(list(row)) for row in rows]


def measure(engine, case, runs, timeout):
    started = time.perf_counter()
    columns, rows = run_statements(engine, case["statements"])
    first = time.perf_counter() - started
    hot = []
    spent = first
    while len(hot) < runs and spent < timeout:
        started = time.perf_counter()
        run_statements(engine, case["statements"])
        hot.append(time.perf_counter() - started)
        spent += hot[-1]
    return {"first": first, "hot": hot, "columns": columns, "rows": rows}


def interrupted(*_):
    sys.exit(143)


def drive(engine_type, extra=()):
    args = arguments(extra)
    signal.signal(signal.SIGTERM, interrupted)
    shutil.rmtree(args.work, ignore_errors=True)
    args.work.mkdir(parents=True)
    cases = parse_cases(args.queries.read_text(), args.params)
    status = 0
    engine = None
    try:
        engine = engine_type(args)
        started = time.perf_counter()
        timings = engine.load() or {}
        emit("load", seconds=time.perf_counter() - started, bytes=engine.size(), **timings)
        engine.restart()
        emit("engine", **engine.describe())
        for case in cases:
            if case["id"] == PREPARE:
                started = time.perf_counter()
                run_statements(engine, case["statements"])
                emit("prepare", seconds=time.perf_counter() - started)
        for case in cases:
            if case["id"] == PREPARE:
                continue
            if SKIP in case["tags"]:
                emit("case", id=case["id"], skipped=case["tags"][SKIP].replace("_", " "))
                continue
            try:
                emit("case", id=case["id"], tags=case["tags"], **measure(engine, case, args.runs, args.timeout))
            except TimedOut:
                emit("case", id=case["id"], error=f"no answer in {args.timeout:.0f} s")
                engine.recover()
            except Exception as e:
                emit("case", id=case["id"], error=" ".join(str(e).split())[:500])
                engine.recover()
    except Exception:
        emit("failed", error=traceback.format_exc()[-3000:])
        status = 1
    finally:
        if engine:
            engine.close()
    sys.exit(status)
