#!/usr/bin/env python3
import argparse
import json
import math
import os
import re
import subprocess
import sys
import time
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timezone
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
SLOWER_MIN_ROWS = 10
PART_MARKS = {"hot": "\N{FIRE}", "cold": "\N{SNOWFLAKE}\N{VARIATION SELECTOR-16}", "time": ""}
RUN = {"id": "SDB_RUN_ID", "sha": "SDB_SHA", "pr": "SDB_PR", "branch": "SDB_BRANCH"}
IMDS = "http://169.254.169.254/latest"
UPTIME = Path("/proc/uptime")
PRICE_LIST_REGION = "us-east-1"
MONTH_HOURS = 730
GP3_FREE_IOPS = 3000
GP3_FREE_MIBPS = 125
BURSTABLE = re.compile(r"t\d+[a-z]*")
GITHUB = "https://github.com"
TITLE_CHARS = 200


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


def dollars(value):
    return f"${value:.2f}"


def md_row(*cells):
    cells = [str(x).replace("|", "\\|") for x in cells]
    return "|" + "|".join(f" {x} " if x else " " for x in cells) + "|"


def query_cell(q):
    if not q.get("url"):
        return q["query"]
    sql = " ".join(q.get("sql", "").split())
    sql = sql if len(sql) <= TITLE_CHARS else sql[:TITLE_CHARS] + "..."
    title = sql.replace("\\", "\\\\").replace('"', '\\"')
    return f'[{q["query"]}]({q["url"]} "{title}")'


def links(repo, commit, sources):
    return {name: {"url": f"{GITHUB}/{repo}/blob/{commit}/{s['path']}#L{s['line']}", "sql": s["sql"]}
            for name, s in sources.items()}


def attach(c, found):
    for q in c.get("queries", []):
        q.update(found.get(q["query"], {}))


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
        lines += [md_row(query_cell(q), q["part"], number(q["ours"], q.get("unit", "s")),
                         f"{q['best_system']} {number(q['best'], q.get('unit', 's'))}", number(q["ratio"], "x"))
                  for q in worst]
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
    source = Path(args.result).with_name("source.json")
    if found and source.is_file():
        s = json.loads(source.read_text())
        attach(found, links(s["repo"], s["commit"], s["queries"]))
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
        bench = bench_cloud.benchmarks()[args.benchmark]
        attach(c, links("serenedb/serenedb", git("-C", ROOT, "rev-parse", "HEAD"), bench.query_sources(ROOT)))
    ours = [row(r["case"], r["metric"], r["head"], "s" if r["kind"] == "time" else "B") for r in cases
            if r.get("kind") in ("time", "size") and r.get("head") is not None]
    write(c, args.out, {"systems": {THIS_RUN: {"system": THIS_RUN}}, "rows": rows(THIS_RUN, ours)})


def metadata():
    with urllib.request.urlopen(urllib.request.Request(
            f"{IMDS}/api/token", method="PUT", headers={"X-aws-ec2-metadata-token-ttl-seconds": "60"}), timeout=5) as r:
        headers = {"X-aws-ec2-metadata-token": r.read().decode()}

    def get(path):
        with urllib.request.urlopen(urllib.request.Request(f"{IMDS}/meta-data/{path}", headers=headers), timeout=5) as r:
            return r.read().decode()

    return {"id": get("instance-id"), "type": get("instance-type"), "zone": get("placement/availability-zone"),
            "region": get("placement/region"), "market": get("instance-life-cycle")}


def aws(region, *argv):
    res = subprocess.run(["aws", *argv, "--region", region, "--output", "json"], capture_output=True, text=True)
    if res.returncode:
        raise RuntimeError(f"aws {' '.join(argv[:2])} failed: {res.stderr.strip()}")
    return json.loads(res.stdout)


def iso(seconds):
    return datetime.fromtimestamp(seconds, timezone.utc).isoformat()


def price(region, service, unit, usage, **filters):
    found = aws(PRICE_LIST_REGION, "pricing", "get-products", "--service-code", service, "--filters",
                *(f"Type=TERM_MATCH,Field={k},Value={v}" for k, v in {"regionCode": region, **filters}.items()))
    prices = {float(d["pricePerUnit"]["USD"]) for p in map(json.loads, found["PriceList"])
              if p["product"]["attributes"]["usagetype"].endswith(usage)
              for term in p["terms"]["OnDemand"].values() for d in term["priceDimensions"].values()
              if d["unit"] == unit}
    if len(prices) != 1:
        raise ValueError(f"{service} {usage} in {region}: {len(prices)} prices per {unit} instead of one")
    return prices.pop()


def spot(vm, start, end):
    history = aws(vm["region"], "ec2", "describe-spot-price-history", "--instance-types", vm["type"],
                  "--availability-zone", vm["zone"], "--product-descriptions", "Linux/UNIX",
                  "--start-time", iso(start - 86400), "--end-time", iso(end))["SpotPriceHistory"]
    points = sorted((datetime.fromisoformat(p["Timestamp"]).timestamp(), float(p["SpotPrice"])) for p in history)
    if not points or points[0][0] > start:
        raise ValueError(f"no spot price of {vm['type']} in {vm['zone']} at {iso(start)}")
    return sum(value * max(0.0, min(until, end) - max(at, start)) / 3600
               for (at, value), (until, _) in zip(points, points[1:] + [(end, None)]))


def surplus_credits(vm, start, end):
    def metric(name, statistic):
        found = aws(vm["region"], "cloudwatch", "get-metric-statistics", "--namespace", "AWS/EC2", "--metric-name", name,
                    "--dimensions", f"Name=InstanceId,Value={vm['id']}", "--start-time", iso(start),
                    "--end-time", iso(end), "--period", "300", "--statistics", statistic)["Datapoints"]
        return [p[statistic] for p in sorted(found, key=lambda p: p["Timestamp"])]

    pending = metric("CPUSurplusCreditBalance", "Maximum")
    return sum(metric("CPUSurplusCreditsCharged", "Sum")) + (pending[-1] if pending else 0.0)


def cost(args):
    machine = bench_cloud.registry()["machines"][args.machine]
    vm = metadata()
    end = time.time()
    start = end - float(UPTIME.read_text().split()[0])
    hours = (end - start) / 3600
    region = vm["region"]
    ec2 = {"region": region, "service": "AmazonEC2"}
    if vm["market"] == "spot":
        compute = spot(vm, start, end)
    else:
        compute = hours * price(**ec2, unit="Hrs", usage=f"BoxUsage:{vm['type']}", instanceType=vm["type"],
                                operatingSystem="Linux", tenancy="Shared", preInstalledSw="NA", capacitystatus="Used")
    volume = machine["volume_type"]
    month = machine["disk_gb"] * price(**ec2, unit="GB-Mo", usage=f"EBS:VolumeUsage.{volume}", productFamily="Storage",
                                       volumeApiName=volume)
    if volume == "gp3" and machine.get("iops", GP3_FREE_IOPS) > GP3_FREE_IOPS:
        month += (machine["iops"] - GP3_FREE_IOPS) * price(
            **ec2, unit="IOPS-Mo", usage="EBS:VolumeP-IOPS.gp3", productFamily="System Operation", volumeApiName="gp3")
    if volume == "gp3" and machine.get("throughput", GP3_FREE_MIBPS) > GP3_FREE_MIBPS:
        month += (machine["throughput"] - GP3_FREE_MIBPS) / 1024 * price(
            **ec2, unit="GiBps-mo", usage="EBS:VolumeP-Throughput.gp3", productFamily="Provisioned Throughput",
            volumeApiName="gp3")
    family = vm["type"].split(".")[0]
    credits = surplus_credits(vm, start, end) / 60 * price(
        **ec2, unit="vCPU-Hours", usage=f"CPUCredits:{family}", productFamily="CPU Credits",
        operatingSystem="Linux") if BURSTABLE.fullmatch(family) else 0.0
    usd = {"vm": compute, "cpu_credits": credits, "disk": hours * month / MONTH_HOURS,
           "ipv4": hours * price(region, "AmazonVPC", "Hrs", "PublicIPv4:InUseAddress", group="VPCPublicIPv4Address")}
    usd["total"] = sum(usd.values())
    c = {"benchmark": args.benchmark, "label": args.label, "machine": args.machine, "run": run_info(),
         "instance": vm, "hours": round(hours, 4), "usd": {k: round(v, 4) for k, v in usd.items()}}
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    (out / "cost.json").write_text(json.dumps(c, indent=1) + "\n")
    parts = ", ".join(f"{name} {dollars(usd[key])}" for key, name in (
        ("vm", "VM"), ("cpu_credits", "CPU credits"), ("disk", "disk"), ("ipv4", "public IPv4")) if usd[key] >= 0.005)
    text = (f"**{dollars(usd['total'])}** for {hours:.2f} h of {vm['market']} {vm['type']} in {vm['zone']}, from its "
            f"boot to the end of the benchmark: {parts}.\n")
    (out / "cost.md").write_text(text)
    print(text)


def jobs(directory):
    found = {}
    for kind in ("comparison", "cost"):
        for p in Path(directory).rglob(f"{kind}.json"):
            c = json.loads(p.read_text())
            found.setdefault((c["benchmark"], c["label"], c["machine"]), {})[kind] = c
    return dict(sorted(found.items()))


def spent(found):
    costs = [job["cost"]["usd"]["total"] for job in found.values() if "cost" in job]
    return f"{dollars(sum(costs))} for the VMs of {len(costs)} jobs" if costs else ""


def by_benchmark(found):
    groups = {}
    for (benchmark, label, machine), job in found.items():
        groups.setdefault(f"{benchmark} {label}", {})[machine] = job
    return groups


def table(args):
    found = jobs(args.dir)
    if not found:
        return
    lines = []
    for name, machines in by_benchmark(found).items():
        lines += [f"#### {name}\n", f"| on | place | {OURS} | best other | cost |", "| --- | ---: | ---: | --- | ---: |"]
        for machine, job in machines.items():
            c = job.get("comparison", {})
            if c.get("previous"):
                cells = ("", number(c["ours"], "x"), f"previous run {c['previous']}")
            elif c.get("place"):
                cells = (place(c), number(c["ours"], c["unit"]),
                         f"{c['leader']} {number(c['leader_score'], c['unit'])}")
            else:
                cells = ("", "", c.get("note", "no result"))
            lines.append(md_row(machine, *cells, dollars(job["cost"]["usd"]["total"]) if "cost" in job else ""))
        lines.append("")
    if spent(found):
        lines.append(f"Cost: {spent(found)}, from the boot of each VM to the end of its benchmark.")
    print("\n".join(lines).rstrip("\n"))


def slower(args):
    bar = number(args.threshold, "x")
    blocks = []
    for name, machines in by_benchmark(jobs(args.dir)).items():
        compared = {m: job["comparison"] for m, job in machines.items() if "comparison" in job}
        cells, named = {}, {}
        for machine, c in compared.items():
            for q in c.get("queries", []):
                if q["ratio"] >= args.threshold:
                    winner = "" if c.get("previous") else f" {q['best_system']}"
                    cells.setdefault((q["query"], q["part"]), {})[machine] = (q["ratio"], winner)
                    named.setdefault(q["query"], q)
        if cells:
            other = ("the previous run of main" if any(c.get("previous") for c in compared.values())
                     else "the fastest other system")
            blocks.append((name, sorted(compared), cells, named, other))
    rows = max(SLOWER_MIN_ROWS, SLOWER_ROWS // max(1, len(blocks)))
    lines = []
    for name, machines, cells, named, other in blocks:
        shown = f", the {rows} slowest below" if len(cells) > rows else ""
        count = f"{len(cells)} {'query' if len(cells) == 1 else 'queries'}"
        lines += [f"<details><summary>{name}: {count} slower than {bar} against {other}{shown}</summary>\n",
                  "| query | " + " | ".join(machines) + " |", "| --- |" + " ---: |" * len(machines)]
        for (q, part), by in sorted(cells.items(), key=lambda kv: -max(r for r, _ in kv[1].values()))[:rows]:
            lines.append(md_row(f"{query_cell(named[q])} {PART_MARKS.get(part, part)}".rstrip(),
                                *(f"{number(by[m][0], 'x')}{by[m][1]}" if m in by else "" for m in machines)))
        lines += ["", "</details>", ""]
    if lines:
        print("\n".join(lines).rstrip("\n"))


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
    p = sub.add_parser("cost", help="on an AWS VM, write cost.json and cost.md: what the VM cost from its boot until "
                                    "now, at AWS's prices")
    p.add_argument("--benchmark", required=True)
    p.add_argument("--machine", required=True)
    p.add_argument("--label", default="")
    p.add_argument("--out", required=True)
    p.set_defaults(func=cost)
    p = sub.add_parser("table", help="print a markdown table of every comparison.json and cost.json under a "
                                     "directory")
    p.add_argument("--dir", required=True)
    p.set_defaults(func=table)
    p = sub.add_parser("slower", help="print a collapsed markdown table, by machine, of the queries of every "
                                      "comparison.json under a directory that are slower than the threshold")
    p.add_argument("--dir", required=True)
    p.add_argument("--threshold", type=float, default=SLOWER)
    p.set_defaults(func=slower)
    args = ap.parse_args(argv)
    args.func(args)
    return 0


if __name__ == "__main__":
    sys.exit(main())
