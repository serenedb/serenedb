#!/usr/bin/env python3
import argparse
import json
import re
import sys
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "scripts" / "ci"), str(ROOT / "tests" / "drivers" / "harness")]

import bench_cloud  # noqa: E402
from testlib.suites import bench  # noqa: E402

TICKED = re.compile(r"^- \[[xX]\] (.+?)[ \t]*$", re.M)
FACTOR = re.compile(r"^- (\S+) scale factor:[ \t]*(.*?)[ \t]*$", re.M)
ONLY = "Benchmarks only (without the build & test configs; every benchmark vs its merge base when none is ticked)"
NOTE = ("_vs merge base: a release build against its merge base, on a build machine the job has to itself while it "
        "measures, reported as \"serenedb | benchmarks\", which is not the merge check. AWS: the build alone, on new "
        "machines of the benchmark's own, through the benchmark's published driver where it has one._")


@dataclass
class Block:
    name: str
    storages: list = field(default_factory=list)
    merge_base: list = field(default_factory=list)
    aws_all: list = field(default_factory=list)
    aws_one: list = field(default_factory=list)
    factor: str = ""
    aws_scale: str = "ci"


def blocks(reg, local):
    for name in list(local) + [n for n in reg["benchmarks"] if n not in local]:
        own = local.get(name)
        b = Block(name)
        if own and getattr(own, "factor_scale", False):
            b.factor = f"{own.scales[own.default_scale]:g}"
        b.storages = [(f"{name}: {label}", entry) for entry, label in reg.get("storages", {}).get(name, {}).items()]
        if own:
            b.merge_base.append((f"{name}: vs merge base (our CI server)", ""))
            if own.large_scale and not b.factor:
                b.merge_base.append((f"{name}: vs merge base, {own.large_scale} (our CI server)", "large"))
        note = ""
        if name in bench_cloud.DATASET_SCALES:
            b.aws_scale = "large"
            note = f" ({bench_cloud.DATASET_SCALES[name]['large']})"
        machines = reg["benchmarks"].get(name, [])
        if len(machines) > 1:
            b.aws_all.append((f"{name}: AWS, all {len(machines)} machines{note}", "all"))
        for m in machines:
            arch = " (arm64)" if reg["machines"][m]["arch"] == "arm64" else ""
            b.aws_one.append((f"{name}: AWS {m}{arch}{note}", m))
        yield b


def boxes(pairs):
    return [f"- [ ] {label}" for label, _ in pairs]


def form(reg, local):
    lines = ["<details><summary>Benchmarks</summary>", "", NOTE, ""]
    for b in blocks(reg, local):
        lines += [f"<details><summary>{b.name}</summary>", ""]
        if b.storages:
            lines += [f"On AWS, the storage (nothing ticked: {b.storages[0][0].split(': ', 1)[1]}):", ""]
            lines += boxes(b.storages) + [""]
        if b.merge_base:
            lines += ["Where (nothing ticked: vs merge base):", ""]
        nested = len(b.aws_one) > 1
        lines += boxes(b.merge_base + b.aws_all + ([] if nested else b.aws_one)) + [""]
        if b.factor:
            lines += [f"- {b.name} scale factor: {b.factor}", ""]
        if nested:
            lines += [f"<details><summary>{b.name}: AWS, one machine</summary>", ""] + boxes(b.aws_one)
            lines += ["", "</details>", ""]
        lines += ["</details>", ""]
    lines += [f"- [ ] {ONLY}", "", "</details>"]
    return "\n".join(lines)


def parse(body, reg, local):
    ticked = set(TICKED.findall(body))
    factors = {m.group(1): m.group(2).split() for m in FACTOR.finditer(body)}
    merge_base, scales, aws = [], [], []
    for b in blocks(reg, local):
        storages = [v for label, v in b.storages if label in ticked]
        picks = [v for label, v in b.merge_base if label in ticked]
        machines = [v for label, v in b.aws_all + b.aws_one if label in ticked]
        if storages and not picks and not machines and b.merge_base:
            picks = [""]
        sf = (factors.get(b.name) or [b.factor]) if b.factor else []
        if picks:
            merge_base.append(b.name)
            scale = sf[0] if sf else max(picks)
            if scale:
                scales.append(f"{b.name}={scale}")
        if machines:
            aws.append({"benchmark": b.name, "machines": "all" if "all" in machines else " ".join(machines),
                        "scale": " ".join(sf) or b.aws_scale, "storage": " ".join(storages)})
    only = ONLY in ticked
    if only and not merge_base and not aws:
        merge_base = list(local)
    names = "all" if merge_base and set(merge_base) == set(local) else " ".join(merge_base)
    return {"BENCH": names, "BENCH_SCALE": " ".join(scales), "BENCH_AWS": aws}, only


def summary(config, only):
    parts = []
    if config["BENCH"] or only:
        names = "" if config["BENCH"] in ("", "all") else f" {config['BENCH']}"
        scales = f" {config['BENCH_SCALE']}" if config["BENCH_SCALE"] else ""
        parts.append(f"benchmarks{names}{scales}{' only' if only else ''}")
    for run in config["BENCH_AWS"]:
        parts.append(f"AWS {run['benchmark']} on {run['machines']}"
                     + (f" at {run['scale']}" if run["scale"] not in ("ci", "large") else "")
                     + (f" as {run['storage']}" if run["storage"] else ""))
    return ", ".join(parts)


def main(argv=None):
    ap = argparse.ArgumentParser(description="the Benchmarks section of the CI Triggers comment")
    ap.add_argument("command", choices=("form", "parse"), help="form: print the section; parse: read the "
                    "comment on stdin and print the benchmark options of build-manual.yml for $GITHUB_OUTPUT")
    args = ap.parse_args(argv)
    reg = bench_cloud.registry()
    local = {b.name: b for b in bench.discover(ROOT)}
    if args.command == "form":
        print(form(reg, local))
        return 0
    config, only = parse(sys.stdin.read(), reg, local)
    print(f"config={json.dumps(config, separators=(',', ':'))}")
    print(f"only={'true' if only else 'false'}")
    print(f"summary={summary(config, only)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
