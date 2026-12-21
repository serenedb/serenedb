import csv
from collections import defaultdict
from itertools import combinations
from pathlib import Path
from statistics import median


root = Path(__file__).parent


def load(name):
    with (root / f"{name}.csv").open() as stream:
        return list(csv.DictReader(stream))


def verify(series, comparisons):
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


if __name__ == "__main__":
    tables = defaultdict(list)
    for comparison in load("http"):
        tables[comparison["series"]].append(comparison)
    assert tables
    total = sum(verify(name, rows) for name, rows in tables.items())
    print(total, "HTTP runs verified")
