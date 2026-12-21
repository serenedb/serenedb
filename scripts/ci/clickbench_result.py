#!/usr/bin/env python3
import argparse
import json
import re
import sys
import time
from pathlib import Path

TRIES = re.compile(r"^\[((?:null|[0-9.]+)(?:,(?:null|[0-9.]+))*)\],$")
LINES = {"Load time": "load_time", "Data size": "data_size", "Startup time": "startup_time",
         "Concurrent QPS": "concurrent_qps", "Concurrent error ratio": "concurrent_error_ratio"}
REQUIRED = ("load_time", "data_size")


def value(text):
    text = text.strip()
    if text == "null":
        return None
    return int(text) if text.isdigit() else float(text)


def parse(log, template, machine, date, queries):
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
    return {"system": template["system"], "date": date, "machine": machine, "cluster_size": 1,
            "proprietary": template["proprietary"], "hardware": template.get("hardware", "cpu"),
            "tuned": template["tuned"], "tags": template["tags"], "load_time": found["load_time"],
            "data_size": found["data_size"], "concurrent_qps": found.get("concurrent_qps"),
            "concurrent_error_ratio": found.get("concurrent_error_ratio"),
            "startup_time": found.get("startup_time"), "result": tries}


def summary(result):
    if "details" in result:
        parts = []
        for command, engines in sorted(result["results"].items()):
            for engine, queries in sorted(engines.items()):
                best = [q["duration"][0] for q in queries if q.get("duration")]
                parts.append(f"{engine} {command} {sum(best) / 1e6:.2f} s over {len(best)} of {len(queries)} queries")
        return f"- on {result['machine']}: {', '.join(parts)}"
    size = result.get("data_size", result.get("disk_bytes"))
    head = f"- {result['system']} on {result['machine']}: load {result['load_time']:.0f} s, {size / 1e9:.1f} GB"
    if "groups" in result:
        ok = sum(1 for g in result["groups"] if g.get("status") == "ok")
        return f"{head}, {ok} of {len(result['groups'])} groups measured"
    cold = sum(t[0] for t in result["result"] if t and t[0] is not None)
    hot = sum(min((x for x in t[1:] if x is not None), default=0) for t in result["result"])
    failed = sum(1 for t in result["result"] if any(x is None for x in t))
    return f"{head}, cold {cold:.2f} s, hot {hot:.2f} s{f', {failed} queries with a failed try' if failed else ''}"


def make(argv):
    ap = argparse.ArgumentParser(prog="clickbench_result.py make",
                                 description="turn the log of a ClickBench entry's benchmark.sh into its result file")
    ap.add_argument("--log", required=True)
    ap.add_argument("--entry", required=True, help="the entry's directory, with template.json and queries.sql")
    ap.add_argument("--machine", required=True)
    ap.add_argument("--out", required=True)
    args = ap.parse_args(argv)
    entry = Path(args.entry)
    queries = sum(1 for line in (entry / "queries.sql").read_text().splitlines() if line.strip())
    result = parse(Path(args.log).read_text(errors="replace"), json.loads((entry / "template.json").read_text()),
                   args.machine, time.strftime("%Y-%m-%d", time.gmtime()), queries)
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    Path(args.out).write_text(json.dumps(result, indent=4) + "\n")
    print(args.out)
    return 0


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    if argv[:1] == ["summary"]:
        for path in argv[1:]:
            print(summary(json.loads(Path(path).read_text())))
        return 0
    if argv[:1] == ["make"]:
        return make(argv[1:])
    raise SystemExit("usage: clickbench_result.py make --log LOG --entry DIR --machine TYPE --out FILE | "
                     "summary RESULT...")


if __name__ == "__main__":
    sys.exit(main())
