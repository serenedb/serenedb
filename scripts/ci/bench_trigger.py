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
from testlib.bench import published  # noqa: E402

SECTION = re.compile(r"^(?:#### Benchmarks|<details><summary>Benchmarks</summary>).*?(?=^---$|\Z)", re.M | re.S)
TICKED = re.compile(r"^- \[[xX]\] (.+?)[ \t]*$", re.M)
FACTOR = re.compile(r"^- (\S+) scale factor:[ \t]*(.*?)[ \t]*$", re.M)
ONLY = ("Benchmarks only (without the build & test configs; when nothing else is ticked, the nightly's benchmarks "
        "vs their merge base)")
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
        if own and own.versus_base:
            b.merge_base.append((f"{name}: vs merge base (our CI server)", ""))
            if own.large_scale and not b.factor:
                b.merge_base.append((f"{name}: vs merge base, {own.large_scale} (our CI server)", "large"))
        note = ""
        if own and own.published_datasets:
            b.aws_scale = own.aws_scale
            size = published.dataset(own, own.aws_scale)
            note = "" if size == "full" else f" ({size})"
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
            lines += ["Where:", ""]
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


def section(body):
    found = SECTION.search(body.replace("\r\n", "\n"))
    return found.group(0) if found else ""


def parse(body, reg, local):
    text = section(body)
    ticked = set(TICKED.findall(text))
    factors = {m.group(1): m.group(2).split() for m in FACTOR.finditer(text)}
    every = list(blocks(reg, local))
    known = {label for b in every for label, _ in b.storages + b.merge_base + b.aws_all + b.aws_one} | {ONLY}
    stale = sorted(ticked - known)
    if stale:
        raise SystemExit(f"this comment ticks benchmark boxes the trigger no longer draws: {'; '.join(stale)}; untick "
                         "them, or label the PR spawn-build-bot to draw the comment again")
    merge_base, scales, aws, untick = [], [], [], []
    for b in every:
        storages = [v for label, v in b.storages if label in ticked]
        picks = [v for label, v in b.merge_base if label in ticked]
        machines = [v for label, v in b.aws_all + b.aws_one if label in ticked]
        if len(picks) > 1:
            raise SystemExit(f"{b.name}: tick one of its vs merge base boxes, a run vs the merge base takes one scale")
        if storages and not machines:
            raise SystemExit(f"{'; '.join(label for label, _ in b.storages if label in ticked)}: a storage of the AWS "
                             f"runs, so tick an AWS machine of {b.name} too")
        sf = (factors.get(b.name) or [b.factor]) if b.factor else []
        bad = [s for s in sf if (picks or machines) and not local[b.name].has_scale(s)]
        if bad:
            raise SystemExit(f"{b.name} scale factor: {' '.join(bad)} is not a scale of {b.name}: give positive "
                             f"numbers, such as 1 or 10")
        if picks:
            merge_base.append(b.name)
            scale = sf[0] if sf else picks[0]
            if scale:
                scales.append(f"{b.name}={scale}")
        if machines:
            aws.append({"benchmark": b.name, "machines": "all" if "all" in machines else " ".join(machines),
                        "scale": " ".join(sf) or b.aws_scale, "storage": " ".join(storages)})
            untick += [label for label, _ in b.storages + b.aws_all + b.aws_one if label in ticked]
    only = ONLY in ticked
    if only and aws and not merge_base:
        untick.append(ONLY)
    names = "all" if only and not merge_base and not aws else " ".join(merge_base)
    return {"BENCH": names, "BENCH_SCALE": " ".join(scales), "BENCH_AWS": aws}, only, untick


def summary(config, only):
    parts = []
    if config["BENCH"]:
        names = "" if config["BENCH"] == "all" else f" {config['BENCH']}"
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
    if args.command == "form":
        print(form(bench_cloud.registry(), bench_cloud.benchmarks()))
        return 0
    body = sys.stdin.read()
    ticked = TICKED.search(section(body))
    config, only, untick = parse(body, bench_cloud.registry() if ticked else {"benchmarks": {}},
                                 bench_cloud.benchmarks() if ticked else {})
    print(f"config={json.dumps(config, separators=(',', ':'))}")
    print(f"only={'true' if only else 'false'}")
    print(f"summary={summary(config, only)}")
    print(f"untick={json.dumps(untick, separators=(',', ':'))}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
