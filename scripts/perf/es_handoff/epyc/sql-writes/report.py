import csv
import json
import sys
from itertools import permutations
from pathlib import Path
from statistics import median


root = Path(__file__).resolve().parent
sys.path.insert(0, str(root.parent))
import verify


def save(name, records):
    with (root / f"{name}.csv").open("w") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(records[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(records)


def read(path):
    with path.open() as stream:
        return list(csv.DictReader(stream))


def export_http(directory, tag, series):
    rows = []
    for path in sorted((directory / "harness" / (tag + series)).glob("*.json")):
        r = json.loads(path.read_text())
        assert not r["profile"] and r["compaction"] == ("off" if series == "control" else "default")
        assert {t["client"] for t in r["rows"]} == set(range(1 if series == "serial" else 8))
        assert r["start"] == min(t["begin"] for t in r["rows"])
        assert r["end"] == max(t["end"] for t in r["rows"])
        rows.append(dict(
            size=r["size"], block=r["block"], build=r["build"], documents=r["documents"],
            requests=r["requests"], start_ns=r["start"], end_ns=r["end"],
            segments=r["state"]["num_segments"], cpu_ms=r["cpu_ms"], wait_ms=r["sched_wait_ms"],
            idle_before=r["idle1"], idle_after=r["idle2"],
            cycles=int(r["counters"]["cycles:u"]), instructions=int(r["counters"]["instructions:u"]),
            latency_ns=" ".join(str(t["end"] - t["begin"]) for t in r["rows"])))
    for i in range(6):
        save(f"{series}-{i}", [r for r in rows if r["block"] == i])
    save(series + "-pairs", read(directory / "results" / (tag + series + "-pairs.csv")))


def export_micro(directory, tag):
    rows = []
    for i in range(1, 5):
        for build in ("fields", tag):
            path = directory / f"mb-{tag}-vs-fields-{i}-{build}.json"
            assert path.with_suffix(".ok").exists()
            for item in json.loads(path.read_text())["benchmarks"]:
                assert item["time_unit"] == "ns" and not item.get("error_occurred")
                rows.append(dict(case=item["name"], pair=i, build=build, ns=item["real_time"]))
    save("micro", rows)


def export_fixed(directory, tag):
    rows = []
    for path in sorted((directory / (tag + "-fixed")).glob("*.json")):
        assert path.with_suffix(".ok").stat().st_size
        _, _, _, _, order, build = path.stem.split("-")
        counters = {}
        with path.with_suffix(".stat").open() as stream:
            for parts in csv.reader(stream, delimiter=";"):
                if len(parts) > 2:
                    counters[parts[2]] = int(parts[0])
        item, = json.loads(path.read_text())["benchmarks"]
        rows.append(dict(case=item["name"], order=order, build=build, ns=item["real_time"],
                         iterations=item["iterations"], cycles=counters["cycles:u"],
                         instructions=counters["instructions:u"]))
    save("fixed", rows)


def export_profiles(directory, tag, extra_symbols=(), series_names=("profile", "largeprofile"), prefix=""):
    entries = []
    profiles = []
    symbols = ("EsBatch::Parse", "ParseAction", "EsWriteGroups::Next", "Planner::Optimize",
               "EsWriter::ApplyDeletes", "EsWriter::ApplyInserts", "WriteBulkPair", "WriteDocRow")
    reports = []
    for series in series_names:
        profiles.extend(read(directory / "results" / (tag + series + ".csv")))
        reports.extend(sorted((directory / "harness" / (tag + series)).glob("*.report")))
    for path in reports:
        r = json.loads(path.with_suffix(".json").read_text())
        for line in path.read_text().splitlines():
            parts = line.split(maxsplit=7)
            if len(parts) != 8 or parts[4] != "sdb_worker" or parts[6] != "[.]":
                continue
            name = parts[7].replace("(anonymous namespace)::", "").split("(")[0]
            if name.endswith(symbols + extra_symbols):
                entries.append(dict(size=r["size"], build=r["build"], block=r["block"],
                                    symbol=name, inclusive_pct=parts[0].rstrip("%"),
                                    self_pct=parts[2].rstrip("%")))
    save(prefix + "symbols", entries)
    save(prefix + "profiles", profiles)


def verify_http(series):
    blocks = [read(root / f"{series}-{i}.csv") for i in range(6)]
    pairs = read(root / (series + "-pairs.csv"))
    builds = {r["build"] for r in blocks[0]}
    for size in {r["size"] for r in pairs}:
        orders = set()
        for block in blocks:
            data = sorted((r for r in block if r["size"] == size), key=lambda r: int(r["start_ns"]))
            orders.add(tuple(r["build"] for r in data))
            assert all(int(x["end_ns"]) < int(y["start_ns"]) for x, y in zip(data, data[1:]))
        assert orders == set(permutations(builds))
    records = [r for block in blocks for r in block]
    verify.verify(series, pairs, records)
    for row in pairs:
        for label in ("base", "trial"):
            samples = [r for r in records if r["size"] == row["size"] and r["build"] == row[label]]
            rate = median(1e9 * int(r["documents"]) / r["wall"] for r in samples)
            assert round(rate, 3) == float(row[label + "_docs_s"])
    return records


def verify_micro():
    rows = read(root / "micro.csv")
    builds = {r["build"] for r in rows}
    tag, = builds - {"fields"}
    for kind in ("BulkSource", "BulkMetadata"):
        deltas = []
        wins = 0
        for name in sorted({r["case"] for r in rows if r["case"].startswith(kind + "/")}):
            values = {(int(r["pair"]), r["build"]): float(r["ns"]) for r in rows if r["case"] == name}
            assert len(values) == 8
            changes = [100 * (values[i, tag] / values[i, "fields"] - 1) for i in range(1, 5)]
            wins += sum(x < 0 for x in changes)
            deltas.append(median(changes))
            print(name, f"{median(changes):+.2f}%")
        print(kind, len(deltas), "cases, elapsed time", f"{min(deltas):+.2f}% to {max(deltas):+.2f}%",
              f"({wins}/{4 * len(deltas)} faster)")


def verify_profiles(prefix="", expected=40):
    ids = set()
    for r in read(root / (prefix + "profiles.csv")):
        key = (r["size"], r["build"], r["block"])
        assert key not in ids and int(r["samples"]) > 0
        ids.add(key)
        assert abs(sum(float(x) for k, x in r.items() if k.endswith("_pct")) - 100) < 0.05
    for r in read(root / (prefix + "symbols.csv")):
        assert (r["size"], r["build"], r["block"]) in ids
        assert 0 <= float(r["self_pct"]) <= float(r["inclusive_pct"]) <= 100
    assert len(ids) == expected
    print(len(ids), "profiles verified")


def verify_fixed():
    rows = read(root / "fixed.csv")
    assert len(rows) == 32
    for name in sorted({r["case"] for r in rows}):
        samples = sorted((r for r in rows if r["case"] == name), key=lambda r: int(r["order"]))
        assert [int(r["order"]) for r in samples] == list(range(1, 9))
        assert len({r["iterations"] for r in samples}) == 1
        assert [r["build"] == "fields" for r in samples] == [True, False, False, True] * 2
        old = [r for r in samples if r["build"] == "fields"]
        new = [r for r in samples if r["build"] != "fields"]
        for field in ("ns", "cycles", "instructions"):
            changes = [100 * (float(y[field]) / float(x[field]) - 1) for x, y in zip(old, new)]
            print(name, field, f"{median(changes):+.2f}%", sum(x < 0 for x in changes), "of 4 lower")


def pooled(records, baselines=("worker", "fields")):
    def p99(rows):
        requests = sorted(x for r in rows for x in r["requests_ns"])
        return round(requests[int(0.99 * len(requests))] / 1e6, 3)

    def per_action(rows, name):
        return round(median(int(r[name]) / int(r["documents"]) for r in rows))

    summary = []
    for size, requests in sorted({(r["size"], int(r["requests"])) for r in records}):
        rows = [r for r in records if r["size"] == size and int(r["requests"]) == requests]
        sample = {(r["series"], r["block"], r["build"]): r for r in rows}
        assert len(rows) == len(sample)
        assert len({r["documents"] for r in rows}) == 1
        keys = sorted({(r["series"], r["block"]) for r in rows})
        tag, = {r["build"] for r in rows} - set(baselines)
        assert len(keys) in (6, 18)
        assert len(rows) == len(keys) * (1 + len(baselines))
        new = [sample[s, b, tag] for s, b in keys]
        rate = median(1e9 * int(r["documents"]) / r["wall"] for r in new)
        for base in baselines:
            old = [sample[s, b, base] for s, b in keys]
            changes = [100 * (x["wall"] / y["wall"] - 1) for x, y in zip(old, new)]
            summary.append(dict(
                size=size, requests=requests, base=base, trial=tag, pairs=len(keys),
                wins=sum(d > 0 for d in changes), median_pct=round(median(changes), 2),
                low_pct=round(min(changes), 2), high_pct=round(max(changes), 2),
                actions_s=round(rate), base_p99_ms=p99(old), trial_p99_ms=p99(new),
                base_cycles=per_action(old, "cycles"), trial_cycles=per_action(new, "cycles"),
                base_instructions=per_action(old, "instructions"),
                trial_instructions=per_action(new, "instructions")))
    print(len(records), "HTTP runs, minimum host idle",
          min(float(r[k]) for r in records for k in ("idle_before", "idle_after")))
    for base in baselines:
        cases = [r for r in summary if r["base"] == base]
        print(base, sum(r["median_pct"] > 0 for r in cases), "of", len(cases), "faster")
        for r in cases:
            print(r["size"], r["requests"], f"{r['median_pct']:+.2f}%", f"{r['wins']}/{r['pairs']}")
    return summary


if __name__ == "__main__":
    if len(sys.argv) > 1:
        directory = Path(sys.argv[1])
        tag = sys.argv[2]
        export_profiles(directory, tag)
        export_micro(directory, tag)
        export_fixed(directory, tag)
        for series in sys.argv[3:]:
            export_http(directory, tag, series)
    verify_profiles()
    verify_micro()
    verify_fixed()
    records = []
    for path in sorted(root.glob("*-pairs.csv")):
        series = path.name.removesuffix("-pairs.csv")
        samples = verify_http(series)
        if series not in ("control", "serial"):
            records.extend(dict(series=series, **r) for r in samples)
    summary = pooled(records)
    if len(sys.argv) > 1:
        save("summary", summary)
    else:
        assert read(root / "summary.csv") == [{k: str(v) for k, v in r.items()} for r in summary]
