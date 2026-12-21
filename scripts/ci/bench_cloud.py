#!/usr/bin/env python3
import argparse
import json
import re
import subprocess
import sys
from pathlib import Path

REGISTRY = Path(__file__).resolve().parent / "bench_machines.json"
PR = re.compile(r"^#?(\d{1,6})$")
DATASET_SCALES = {"searchbench": {"smoke": "10m", "ci": "100m", "large": "1b"},
                  "vectorbench": {"smoke": "100k", "ci": "1m", "large": "10m"}}
DATASET = re.compile(r"\d+[kmb]")
WHOLE_DATA = ("clickbench", "search-benchmark-game")


def registry(path=REGISTRY):
    return json.loads(Path(path).read_text())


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
    picked = allowed if machines.split() == ["all"] else machines.split() or allowed[:1]
    unknown = [m for m in picked if m not in allowed]
    if unknown:
        raise SystemExit(f"{benchmark} runs on {', '.join(allowed)}, or all of them, not {' '.join(unknown)}")
    if benchmark in WHOLE_DATA:
        scales = "full"
    offered = reg.get("storages", {}).get(benchmark)
    if offered:
        storages = storages or next(iter(offered))
        bad = [s for s in storages.split() if s not in offered]
        if bad:
            raise SystemExit(f"{benchmark} stores its data as {', '.join(offered)}, not {' '.join(bad)}")
    elif storages.split():
        raise SystemExit(f"{benchmark} has one storage")
    if benchmark in DATASET_SCALES:
        named = DATASET_SCALES[benchmark]
        scales = " ".join(named.get(s, s) for s in scales.split())
        bad = [s for s in scales.split() if not DATASET.fullmatch(s)]
        if bad:
            raise SystemExit(f"a scale of {benchmark} is smoke, ci, large or a dataset of serenedb/{benchmark} "
                             f"by its rows, such as {named['large']}, not {' '.join(bad)}")
    if not scales.split():
        raise SystemExit("no scale: give ci, large, or a scale factor")
    return [{"machine": m, "arch": reg["machines"][m]["arch"], "scale": s, "storage": st}
            for m in dict.fromkeys(picked) for s in dict.fromkeys(scales.split())
            for st in (dict.fromkeys(storages.split()) or [""])]


def main(argv=None):
    ap = argparse.ArgumentParser(description="plan a benchmark run on the AWS machines of bench_machines.json")
    ap.add_argument("--target", required=True, help="a branch, tag or commit of the repository, or a PR as #N")
    ap.add_argument("--repo", required=True, help="owner/name of the repository")
    ap.add_argument("--benchmark", required=True)
    ap.add_argument("--machines", default="", help="machine types of the benchmark, or all; none: its first one")
    ap.add_argument("--scale", default="ci", help="ci, large, a scale factor of tpch and tpcds, "
                    "or a dataset of searchbench or vectorbench by its rows such as 1b")
    ap.add_argument("--storage", default="", help="the storages of the benchmark in bench_machines.json, its first by default")
    args = ap.parse_args(argv)
    runs = plan(registry(), args.benchmark, args.machines, args.scale, args.storage)
    sha, pr = resolve(args.target, args.repo)
    print(f"sha={sha}")
    print(f"pr={pr}")
    print(f"matrix={json.dumps(runs, separators=(',', ':'))}")
    print(f"arm64={'true' if any(r['arch'] == 'arm64' for r in runs) else 'false'}")
    print(f"x64={'true' if any(r['arch'] == 'x64' for r in runs) else 'false'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
