#!/usr/bin/env python3
import argparse
import json
import re
import subprocess
import sys
from pathlib import Path

REGISTRY = Path(__file__).resolve().parent / "bench_machines.json"
PR = re.compile(r"^#?(\d{1,6})$")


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
    picked = allowed if machines.split() == ["all"] else machines.split()
    unknown = [m for m in picked if m not in allowed]
    if unknown or not picked:
        raise SystemExit(f"{benchmark} runs on {', '.join(allowed)}, or all of them, not {' '.join(unknown) or 'none'}")
    if benchmark == "clickbench":
        scales = "full"
        storages = storages or "serenedb"
        bad = [s for s in storages.split() if not s.startswith("serenedb")]
        if bad:
            raise SystemExit(f"a storage of clickbench is a SereneDB entry of serenedb/ClickBench, not {' '.join(bad)}")
    elif storages.split():
        raise SystemExit(f"{benchmark} has one storage")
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
    ap.add_argument("--machines", default="all")
    ap.add_argument("--scale", default="ci")
    ap.add_argument("--storage", default="", help="clickbench: entries of serenedb/ClickBench, serenedb by default")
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
