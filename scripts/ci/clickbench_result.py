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


def main(argv=None):
    ap = argparse.ArgumentParser(description="turn the log of a ClickBench entry's benchmark.sh into its result file")
    ap.add_argument("--log", required=True)
    ap.add_argument("--entry", required=True, help="the entry's directory, with template.json and queries.sql")
    ap.add_argument("--machine", required=True)
    ap.add_argument("--out", required=True)
    args = ap.parse_args(argv)
    entry = Path(args.entry)
    queries = sum(1 for line in (entry / "queries.sql").read_text().split("\n") if line)
    result = parse(Path(args.log).read_text(errors="replace"), json.loads((entry / "template.json").read_text()),
                   args.machine, time.strftime("%Y-%m-%d", time.gmtime()), queries)
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    Path(args.out).write_text(json.dumps(result, indent=4) + "\n")
    print(args.out)
    return 0


if __name__ == "__main__":
    sys.exit(main())
