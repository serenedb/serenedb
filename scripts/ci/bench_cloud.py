#!/usr/bin/env python3
import argparse
import json
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "scripts" / "ci"), str(ROOT / "tests" / "drivers" / "harness")]

from testlib.bench import published  # noqa: E402
from testlib.bench.scale import scale_factor  # noqa: E402

REGISTRY = Path(__file__).resolve().parent / "bench_machines.json"
PR = re.compile(r"^#(\d{1,6})$")
NAMED_SCALES = ("smoke", "ci", "large")


def registry(path=REGISTRY):
    return json.loads(Path(path).read_text())


def benchmarks():
    from testlib.suites import bench

    return {b.name: b for b in bench.discover(ROOT)}


def gh_api(path):
    res = subprocess.run(["gh", "api", path], capture_output=True, text=True)
    if res.returncode != 0:
        raise SystemExit(f"gh api {path}: {res.stderr.strip()}")
    return json.loads(res.stdout)


def resolve(target, repo, api=None):
    api = api or gh_api
    target = target.strip()
    if not target:
        raise SystemExit("nothing to benchmark: give a branch, tag, commit or #PR")
    m = PR.match(target)
    if m:
        return api(f"repos/{repo}/pulls/{m.group(1)}")["head"]["sha"], m.group(1)
    return api(f"repos/{repo}/commits/{target}")["sha"], ""


def plan(reg, benchmark, machines, scales, storages=""):
    if benchmark not in reg["benchmarks"]:
        raise SystemExit(f"{benchmark} has no machines in {REGISTRY.name}: {', '.join(reg['benchmarks'])}")
    allowed = reg["benchmarks"][benchmark]
    picked = allowed if "all" in machines.lower().split() else machines.split() or allowed[:1]
    unknown = [m for m in picked if m not in allowed]
    if unknown:
        raise SystemExit(f"{benchmark} runs on {', '.join(allowed)}, or all of them, not {' '.join(unknown)}")
    offered = reg.get("storages", {}).get(benchmark)
    if offered:
        storages = storages or next(iter(offered))
        bad = [s for s in storages.split() if s not in offered]
        if bad:
            raise SystemExit(f"{benchmark} stores its data as {', '.join(offered)}, not {' '.join(bad)}")
    elif storages.split():
        raise SystemExit(f"{benchmark} has one storage")
    own = benchmarks().get(benchmark)
    if own and own.published_datasets:
        bad = [s for s in scales.split() if not published.dataset(own, s)]
        if bad:
            raise SystemExit(f"a scale of {benchmark} is {published.datasets_text(own)}, not {' '.join(bad)}")
        scales = " ".join(published.dataset(own, s) for s in scales.split())
    elif own and own.published and not own.factor_scale:
        scales = "full"
    else:
        bad = [s for s in scales.split() if s not in NAMED_SCALES and scale_factor(s) is None]
        if bad:
            raise SystemExit(f"a scale of {benchmark} is smoke, ci, large or a scale factor such as 10, "
                             f"not {' '.join(bad)}")
    if not scales.split():
        raise SystemExit("no scale: give ci, large, or a scale factor")
    return [{"benchmark": benchmark, "machine": m, "arch": reg["machines"][m]["arch"], "scale": s, "storage": st}
            for m in dict.fromkeys(picked) for s in dict.fromkeys(scales.split())
            for st in (dict.fromkeys(storages.split()) or [""])]


def main(argv=None):
    ap = argparse.ArgumentParser(description="plan a benchmark run on the AWS machines of bench_machines.json")
    ap.add_argument("--target", required=True, help="a branch, tag or commit of the repository, or a PR as #N")
    ap.add_argument("--repo", required=True, help="owner/name of the repository")
    ap.add_argument("--benchmark", default="")
    ap.add_argument("--machines", default="", help="machine types of the benchmark, or all; none: its first one")
    ap.add_argument("--scale", default="ci", help="ci, large, a scale factor of tpch and tpcds, a dataset of "
                    "searchbench or vectorbench by its rows such as 1b, or a size of a serenedb/analyticsbench dataset "
                    "such as sf30 of ssb")
    ap.add_argument("--storage", default="", help="the storages of the benchmark in bench_machines.json, its first by default")
    ap.add_argument("--runs", default="", help="instead of one benchmark, a JSON list of runs, each with a benchmark "
                    "and its machines, scale and storage, measured on one build")
    args = ap.parse_args(argv)
    asked = json.loads(args.runs) if args.runs.strip() else [
        {"benchmark": args.benchmark, "machines": args.machines, "scale": args.scale, "storage": args.storage}]
    reg = registry()
    runs = [r for a in asked for r in plan(reg, a["benchmark"], a.get("machines", ""), a.get("scale", "ci"),
                                           a.get("storage", ""))]
    sha, pr = resolve(args.target, args.repo)
    print(f"sha={sha}")
    print(f"pr={pr}")
    target = args.target.strip()
    print(f"branch={'' if pr or sha.startswith(target.lower()) else target}")
    print(f"matrix={json.dumps(runs, separators=(',', ':'))}")
    for arch in ("arm64", "x64"):
        print(f"{arch}={json.dumps([r for r in runs if r['arch'] == arch], separators=(',', ':'))}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
