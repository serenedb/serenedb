#!/usr/bin/env python3
import argparse
import json
import math
import os
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "scripts" / "ci"), str(ROOT / "tests" / "drivers" / "harness")]

import bench_cloud  # noqa: E402
from testlib import store  # noqa: E402
from testlib.bench.compare import OURS as THIS_RUN, row, rows  # noqa: E402

WORST = 5
OURS = "this run"
HISTORY_DAYS = 60
SLOWER = 1.15
SLOWER_ROWS = 40
RUN = {"id": "SDB_RUN_ID", "sha": "SDB_SHA", "pr": "SDB_PR", "branch": "SDB_BRANCH"}


@dataclass
class Checkout:
    path: Path
    revision: str


def git(*argv, cwd=None):
    return subprocess.run(["git", *map(str, argv)], cwd=cwd, capture_output=True, text=True, check=True).stdout.strip()


def checkouts(work):
    def checkout(repo, *patterns):
        path = Path(work) / repo.replace("/", "-")
        if not path.exists():
            git("clone", "-q", "--depth", "1", "--filter=blob:none", "--sparse", f"https://github.com/{repo}.git", path)
            git("-C", path, "sparse-checkout", "set", "--no-cone", *patterns)
        return Checkout(path, git("-C", path, "log", "-1", "--format=%h (%cs)"))
    return checkout


def number(value, unit):
    if unit == "x":
        return f"x{value:.2f}" if value < 10 else f"x{value:.0f}"
    if unit == "B":
        return f"{value / 1e9:.1f} GB"
    if unit == "qps":
        return f"{value:.3g} q/s" if value < 1000 else f"{value:,.0f} q/s"
    if value < 1e-6:
        return "<1 µs"
    if value < 0.001:
        return f"{value * 1e6:.3g} µs"
    if value < 1:
        return f"{value * 1000:.3g} ms"
    return f"{value:.3g} s" if value < 100 else f"{value:.0f} s"


def place(p):
    return f"{p['place']} of {p['systems']}"


def markdown(c):
    head = f"#### {c['benchmark']} {c['label']} on {c['machine']}\n\n"
    if c.get("previous"):
        lines = [head + f"**{number(c['ours'], 'x')}** {c['score']}, {c['previous']}.\n"]
    elif not c.get("place"):
        return head + f"{c.get('note') or 'Nothing to compare with.'}\n"
    else:
        rival = "next" if c["place"] == 1 else "leader"
        lines = [head + f"**{place(c)}** by {c['score']}: {OURS} {number(c['ours'], c['unit'])}, {rival} "
                 f"{c['leader']} {number(c['leader_score'], c['unit'])}. Published results: {c['source']}.\n"]
    if c.get("note"):
        lines.append(f"{c['note']}\n")
    if c.get("parts"):
        lines += ["| | place | " + OURS + " | best other |", "| --- | ---: | ---: | --- |"]
        lines += [f"| {p['part']} | {place(p)} | {number(p['ours'], p['unit'])} | {p['leader']} "
                  f"{number(p['leader_score'], p['unit'])} |" for p in c["parts"]]
        lines.append("")
    slower = [q for q in c.get("queries", []) if q["ratio"] > 1]
    worst = [q for part in dict.fromkeys(q["part"] for q in slower)
             for q in sorted((q for q in slower if q["part"] == part), key=lambda q: -q["ratio"])[:WORST]]
    if worst:
        other = "the previous run" if c.get("previous") else "the best other system"
        lines += [f"Slowest against {other}:\n", f"| query | | {OURS} | {other} | x |",
                  "| --- | --- | ---: | --- | ---: |"]
        lines += [f"| {q['query']} | {q['part']} | {number(q['ours'], q.get('unit', 's'))} | {q['best_system']} "
                  f"{number(q['best'], q.get('unit', 's'))} | {number(q['ratio'], 'x')} |" for q in worst]
    return "\n".join(lines) + "\n"


def run_info():
    found = {key: os.environ.get(variable) for key, variable in RUN.items()}
    return {"date": time.strftime("%Y-%m-%d", time.gmtime()), **{k: v for k, v in found.items() if v}}


def write(c, out, data=None):
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    head = {"benchmark": c["benchmark"], "label": c["label"], "machine": c["machine"], "run": run_info()}
    c = {**head, **c}
    (out / "comparison.json").write_text(json.dumps(c, indent=1) + "\n")
    (out / "comparison.md").write_text(markdown(c))
    if data:
        (out / "rows.json").write_text(json.dumps({**head, **data}) + "\n")
    print(markdown(c))


def compare(args):
    bench = bench_cloud.benchmarks()[args.benchmark]
    result = json.loads(Path(args.result).read_text())
    found, data = bench.compare(result, args.machine, checkouts(args.work)) if bench.compare else (None, None)
    note = (f"{args.benchmark} publishes no results of other systems to compare with." if not bench.compare else
            f"No published results of other systems to compare {args.label} on {args.machine} with.")
    write({"benchmark": args.benchmark, "label": args.label, "machine": args.machine, **(found or {"note": note})},
          args.out, data)


def times(cases):
    return {(r["case"], r["metric"]): r["head"] for r in cases if r.get("kind") == "time" and r.get("head")}


def previous(benchmark, label, machine, run, work):
    keys = [k for k in store.recent(f"bench/cloud/{benchmark}", HISTORY_DAYS)
            if k.endswith("-cases.parquet") and f"-{label}-{machine}-main-" in k.rsplit("/", 1)[1]
            and not k.rsplit("/", 1)[1].startswith(f"{run}-")]
    if not keys:
        return None, []
    key = max(keys, key=lambda k: (k.split("/")[-2], k.rsplit("/", 1)[1]))
    files = store.fetch_all([key], work)
    found = store.shell(f'SELECT "case", metric, kind, head, sha FROM read_parquet([{store.quoted(files)}])', work)
    return key, found


def history(args):
    cases = [json.loads(line) for line in Path(args.cases).read_text().splitlines() if line.strip()]
    now = times(cases)
    Path(args.work).mkdir(parents=True, exist_ok=True)
    key, earlier = previous(args.benchmark, args.label, args.machine, args.run, args.work)
    before = times(earlier)
    common = [k for k in now if k in before]
    c = {"benchmark": args.benchmark, "label": args.label, "machine": args.machine}
    if not common:
        c["note"] = "No earlier run of main on this machine and scale in the store to compare with."
    else:
        ratios = [now[k] / before[k] for k in common]
        c.update(score="of the time of the previous run of main on this machine and scale",
                 previous=f"{(earlier[0].get('sha') or '')[:10]} of {key.split('/')[-2]}", unit="x",
                 ours=math.exp(sum(map(math.log, ratios)) / len(ratios)),
                 queries=[{"query": k[0], "part": k[1], "ours": now[k], "best": before[k], "best_system": "previous",
                           "ratio": now[k] / before[k]} for k in common])
    ours = [row(r["case"], r["metric"], r["head"], "s" if r["kind"] == "time" else "B") for r in cases
            if r.get("kind") in ("time", "size") and r.get("head") is not None]
    write(c, args.out, {"systems": {THIS_RUN: {"system": THIS_RUN}}, "rows": rows(THIS_RUN, ours)})


def table(args):
    found = [json.loads(p.read_text()) for p in sorted(Path(args.dir).rglob("comparison.json"))]
    if not found:
        return
    lines = [f"| benchmark | on | place | {OURS} | best other |", "| --- | --- | ---: | ---: | --- |"]
    for c in sorted(found, key=lambda c: (c["benchmark"], c["label"], c["machine"])):
        if c.get("previous"):
            lines.append(f"| {c['benchmark']} {c['label']} | {c['machine']} | | {number(c['ours'], 'x')} | "
                         f"previous run {c['previous']} |")
        elif c.get("place"):
            best = f"{c['leader']} {number(c['leader_score'], c['unit'])}"
            lines.append(f"| {c['benchmark']} {c['label']} | {c['machine']} | {place(c)} | "
                         f"{number(c['ours'], c['unit'])} | {best} |")
        else:
            lines.append(f"| {c['benchmark']} {c['label']} | {c['machine']} | | | {c.get('note', '')} |")
    print("\n".join(lines))


def headline(c):
    if c.get("previous"):
        return f"{number(c['ours'], 'x')} of the previous run of main"
    rival = "next" if c["place"] == 1 else "leader"
    return (f"{place(c)}, {number(c['ours'], c['unit'])} ({rival} {c['leader']} "
            f"{number(c['leader_score'], c['unit'])})")


def slower(args):
    found = sorted((json.loads(p.read_text()) for p in Path(args.dir).rglob("comparison.json")),
                   key=lambda c: (c["benchmark"], c["label"], c["machine"]))
    bar = number(args.threshold, "x")
    slow = [sorted((q for q in c.get("queries", []) if q["ratio"] >= args.threshold), key=lambda q: -q["ratio"])
            for c in found]
    if args.format == "text":
        for c, worst in zip(found, slow):
            if not (c.get("previous") or c.get("place")):
                print(f"{c['benchmark']} {c['label']} {c['machine']}: {c.get('note', '')}")
                continue
            tail = (f"{len(worst)} slower than {bar}: " + ", ".join(
                f"{q['query']} {q['part']} {number(q['ratio'], 'x')}" for q in worst[:3])) if worst else (
                f"none slower than {bar}")
            print(f"{c['benchmark']} {c['label']} {c['machine']}: {headline(c)}; {tail}")
        return
    machines = sorted({c["machine"] for c in found})
    cells = {}
    for c, worst in zip(found, slow):
        for q in worst:
            cells.setdefault((f"{c['benchmark']} {c['label']}", q["query"], q["part"]), {})[c["machine"]] = q["ratio"]
    if not cells:
        return
    lines = [f"Queries slower than {bar} against the best other system or the previous run:\n",
             "| benchmark | query | | " + " | ".join(machines) + " |", "| --- | --- | --- |" + " ---: |" * len(machines)]
    for (bench, q, part), by in sorted(cells.items(), key=lambda kv: -max(kv[1].values()))[:SLOWER_ROWS]:
        found = [bench, q, part, *(number(by[m], "x") if m in by else "" for m in machines)]
        lines.append("|" + "|".join(f" {x} " if x else " " for x in found) + "|")
    print("\n".join(lines))


def main(argv=None):
    ap = argparse.ArgumentParser(description="compare a benchmark's result with the published results of other "
                                             "systems on the same machine")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("compare", help="write comparison.json and comparison.md of one result")
    p.add_argument("--benchmark", required=True)
    p.add_argument("--result", required=True)
    p.add_argument("--machine", required=True)
    p.add_argument("--label", default="")
    p.add_argument("--work", required=True, help="where to check out the published results")
    p.add_argument("--out", required=True)
    p.set_defaults(func=compare)
    p = sub.add_parser("history", help="write comparison.json and comparison.md of a run of cases against the "
                                       "previous run of main on the same machine and scale")
    p.add_argument("--benchmark", required=True)
    p.add_argument("--cases", required=True)
    p.add_argument("--run", required=True, help="the run id the cases were stored under")
    p.add_argument("--machine", required=True)
    p.add_argument("--label", required=True)
    p.add_argument("--work", required=True)
    p.add_argument("--out", required=True)
    p.set_defaults(func=history)
    p = sub.add_parser("table", help="print a markdown table of every comparison.json under a directory")
    p.add_argument("--dir", required=True)
    p.set_defaults(func=table)
    p = sub.add_parser("slower", help="print the queries of every comparison.json under a directory that are "
                                      "slower than the threshold: a table of them by machine, or a line per comparison")
    p.add_argument("--dir", required=True)
    p.add_argument("--threshold", type=float, default=SLOWER)
    p.add_argument("--format", choices=("markdown", "text"), default="markdown")
    p.set_defaults(func=slower)
    args = ap.parse_args(argv)
    args.func(args)
    return 0


if __name__ == "__main__":
    sys.exit(main())
