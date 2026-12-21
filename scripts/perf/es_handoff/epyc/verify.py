import csv
from collections import defaultdict
from itertools import combinations
from pathlib import Path
from statistics import median


root = Path(__file__).parent


def load(name):
    if name == "fieldshttp":
        return [r for block in range(6) for r in load(f"{name}-{block}")]
    if name in ("galloptuned", "reservation"):
        return [r for block in (0, 2, 4) for r in load(f"{name}-{block}")]
    with (root / f"{name}.csv").open() as stream:
        return list(csv.DictReader(stream))


def verify(series, comparisons, records=None):
    if records is None:
        records = load(series)
    samples = defaultdict(dict)
    for r in records:
        key = (int(r["block"]), r["build"])
        assert key not in samples[r["size"]]
        assert min(float(r[f"idle_{phase}"]) for phase in ("before", "after")) >= 95
        assert all(int(r[k]) > 0 for k in ("cycles", "instructions", "documents"))
        r["wall"] = int(r["end_ns"]) - int(r["start_ns"])
        r["requests_ns"] = list(map(int, r["latency_ns"].split()))
        assert len(r["requests_ns"]) == int(r["requests"])
        assert 0 < min(r["requests_ns"]) <= max(r["requests_ns"]) <= r["wall"]
        samples[r["size"]][key] = r
    expected = set()
    for size, data in samples.items():
        versions = sorted({build for _, build in data})
        assert len(versions) >= 2
        assert len({(r["documents"], r["requests"]) for r in data.values()}) == 1
        assert set(data) == {(i, build) for i in range(6) for build in versions}
        expected.update((size, a, b) for a, b in combinations(versions, 2))
    for row in comparisons:
        case, a, b = row["size"], row["base"], row["trial"]
        expected.remove((case, *sorted((a, b))))
        data = samples[case]
        pairs = [(data[i, a], data[i, b]) for i in range(6)]
        assert sum(int(x["start_ns"]) < int(y["start_ns"]) for x, y in pairs) == 3
        delta = [100 * (x["wall"] / y["wall"] - 1) for x, y in pairs]
        assert sum(d > 0 for d in delta) == int(row["wins"])
        for key, stat in (("low", min), ("high", max), ("median", median)):
            assert round(stat(delta), 2) == float(row[key])
        for name in ("cycles", "instructions"):
            change = [100 * (int(y[name]) / int(x[name]) - 1) for x, y in pairs]
            assert round(median(change), 2) == float(row[name])
        for label, rows in zip(("base", "trial"), zip(*pairs)):
            latencies = sorted(t for r in rows for t in r["requests_ns"])
            assert len(latencies) == int(row[label + "_n"])
            p99 = latencies[int(0.99 * len(latencies))] / 1e6
            assert round(p99, 3) == float(row[label + "_p99_ms"])
            for name in ("cycles", "instructions"):
                per_doc = median(int(r[name]) / int(r["documents"]) for r in rows)
                assert round(per_doc, 3) == float(row[label + "_" + name])
    assert not expected
    print(series, len(records), "runs,", len(comparisons), "paired comparisons")
    return len(records)


def repeat_summary(tag, base='worker'):
    series_by_case = [("g500", "controls"), ("feeder", "controls"), ("missing", "groups")]
    if tag == "fields":
        series_by_case = [("feeder", "http"), ("rotated", "http"),
                          ("cycle", "short"), ("missing", "short")]
    elif tag == "cursor":
        series_by_case += [("spaced", "controls"), ("random500", "random")]
    else:
        series_by_case.append(("random500", "interleaved"))
    for size, first in series_by_case:
        pairs = []
        series = (first, "random") if first == "interleaved" else (first, "repeat1", "repeat2")
        for suffix in series:
            data = {(int(r["block"]), r["build"]): r for r in load(tag + suffix) if r["size"] == size}
            pairs.extend((data[i, base], data[i, tag]) for i in range(6))
        assert len({(r["documents"], r["requests"]) for pair in pairs for r in pair}) == 1

        def wall(row):
            return int(row["end_ns"]) - int(row["start_ns"])

        rates = [100 * (wall(a) / wall(b) - 1) for a, b in pairs]
        print(tag, size, "vs", base, f"{median(rates):+.2f}% throughput, {sum(x > 0 for x in rates)}/{len(rates)} faster")
        for metric in ("cycles", "instructions"):
            change = [100 * (int(b[metric]) / int(a[metric]) - 1) for a, b in pairs]
            print(metric, f"{median(change):+.2f}%")
        for arm in zip(*pairs):
            latencies = sorted(int(ns) for r in arm for ns in r["latency_ns"].split())
            print(arm[0]["build"], "p99 ms", round(latencies[int(0.99 * len(latencies))] / 1e6, 3))


def verify_scans():
    rows = load("micro")
    for r in rows:
        base = list(map(float, r["base_ns"].split()))
        trial = list(map(float, r["trial_ns"].split()))
        assert len(base) == len(trial) == int(r["samples"])
        change = [100 * (y / x - 1) for x, y in zip(base, trial)]
        for field, stat in (("low_pct", min), ("high_pct", max), ("median_pct", median)):
            assert abs(float(r[field]) - stat(change)) < 0.006
        assert sum(d < 0 for d in change) == int(r["faster"])
    print(len(rows), "microbenchmark comparisons verified")
    for path in sorted([*root.glob("*-fixed.csv"), *root.glob("*-review.csv")]):
        tag = path.stem.rsplit("-", 1)[0]
        by_case = defaultdict(dict)
        for r in load(path.stem):
            assert all(float(r[x]) > 0 for x in ("cycles", "instructions", "elapsed_ns"))
            table = by_case[r["case"]]
            i = int(r["order"])
            assert i not in table and r["build"] == ("worker" if i % 4 in (0, 1) else tag)
            table[i] = r
        assert len(by_case) == 4
        for case, table in sorted(by_case.items()):
            assert set(table) == set(range(1, 9))
            assert len({(r["threads"], r["iterations"]) for r in table.values()}) == 1
            pairs = [sorted([table[i], table[i + 1]], key=lambda r: r["build"] != "worker")
                     for i in [1, 3, 5, 7]]
            changes = [100 * (float(b["elapsed_ns"]) / float(a["elapsed_ns"]) - 1) for a, b in pairs]
            print(tag, case, f"{median(changes):+.2f}% elapsed, {sum(x < 0 for x in changes)}/4 faster")


def verify_profiles():
    for tag in ("cursor", "fields"):
        if not (root / (tag + "-samples.csv")).exists():
            continue
        scans = load(tag + "-samples")
        assert [r["build"] for r in scans] == ["worker", tag, tag, "worker"]
        assert all(r["case"] == "BulkSource/spaced/KiB:8192/real_time/threads:8" and
                   int(r["iterations"]) == 128 and int(r["cycles"]) > 0 and
                   float(r["elapsed_ns"]) > 0 for r in scans)
        assert all(sum(float(x) for k, x in r.items() if k.endswith("_self_pct")) <= 100 for r in scans)
        for column in ("WriteDocRow_self_pct", "WriteBulkPair_self_pct"):
            totals = [int(r["cycles"]) * float(r[column]) / 100 for r in scans]
            delta = (totals[1] + totals[2] - totals[0] - totals[3]) / 2
            print(tag, column, round(delta / 1e6, 1), "extra million cycles per scan process")
    keys = set()
    for r in load("profiles"):
        key = (r["series"], r["size"], r["build"], r["block"])
        assert key not in keys
        keys.add(key)
        assert int(r["samples"]) > 0 and 0 <= int(r["fallback"]) <= int(r["samples"])
        assert abs(sum(float(x) for k, x in r.items() if k.endswith("_pct")) - 100) < 0.05
        assert abs(sum(int(x) for k, x in r.items() if k.endswith("_cycles") and k != "approx_cycles")
                   - int(r["approx_cycles"])) <= 5
    print(len(keys), "profile summaries verified")
    if (root / "symbols.csv").exists():
        for r in load("symbols"):
            assert (r["series"], r["size"], r["build"], r["block"]) in keys
            assert 0 <= float(r["self_pct"]) <= float(r["inclusive_pct"]) <= 100


if __name__ == "__main__":
    tables = defaultdict(list)
    for comparison in load("http"):
        tables[comparison["series"]].append(comparison)
    assert tables
    total = sum(verify(name, rows) for name, rows in tables.items())
    print(total, "HTTP runs verified")
    for tag in ("seek", "gallop", "cursor", "fields"):
        if tag + "repeat2" in tables:
            repeat_summary(tag)
            if tag == "fields":
                repeat_summary(tag, "cursor")
    verify_scans()
    verify_profiles()
