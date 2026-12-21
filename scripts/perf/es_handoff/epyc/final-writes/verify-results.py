import json
import sys
from pathlib import Path
from statistics import median

root = Path(__file__).resolve().parent
sys.path.insert(0, str(root.parent / "sql-writes"))
import report

report.root = root


def export_alternating(directory):
    rows = []
    for pair in range(1, 5):
        for build in ("onefmt", "twin"):
            path = directory / f"mb-twin-formats-{pair}-{build}.json"
            assert path.with_suffix(".ok").stat().st_size
            for b in json.loads(path.read_text())["benchmarks"]:
                assert b["time_unit"] == "ns" and not b.get("error_occurred")
                rows.append(dict(case=b["name"], pair=pair, build=build, ns=b["real_time"]))
    report.save("alternating", rows)


def alternating():
    rows = report.read(root / "alternating.csv")
    samples = {(r["case"], int(r["pair"]), r["build"]): float(r["ns"]) for r in rows}
    assert len(rows) == len(samples) == 48
    for name in sorted({r["case"] for r in rows}):
        deltas = [100 * (samples[name, p, "twin"] / samples[name, p, "onefmt"] - 1) for p in range(1, 5)]
        print(name, f"{median(deltas):+.2f}%", sum(x < 0 for x in deltas), "of 4 faster")


if __name__ == "__main__":
    if len(sys.argv) > 1:
        directory, tag = Path(sys.argv[1]), sys.argv[2]
        export_alternating(directory)
        report.export_micro(directory, tag)
        report.export_fixed(directory, tag)
        symbols = ("MatchReturnedIds", "EsWriteGroup::AddId", "WriteEsDocRow", "ContainsToInClauseRule::Apply",
                   "Value::DefaultCastAs", "Value::Value", "Value::~Value", "LowerBoundFrom", "FirstMatchSorted")
        report.export_profiles(directory, tag, symbols)
        for series in sys.argv[3:]:
            report.export_http(directory, tag, series)
    alternating()
    report.verify_micro()
    report.verify_fixed()
    report.verify_profiles()
    groups = {"summary": [], "lookup": []}
    for path in sorted(root.glob("*-pairs.csv")):
        series = path.name.removesuffix("-pairs.csv")
        samples = report.verify_http(series)
        if series in ("control", "serial"):
            continue
        name = "lookup" if series.startswith("equalcheck") else "summary"
        groups[name].extend(dict(series=series, **r) for r in samples)
    for name, builds, count in (("summary", ("worker", "fields"), 48),
                                ("lookup", ("jsonmagic", "twin"), 14)):
        rows = report.pooled(groups[name], builds)
        assert len(rows) == count
        if len(sys.argv) > 1:
            report.save(name, rows)
        else:
            assert report.read(root / f"{name}.csv") == [{k: str(v) for k, v in r.items()} for r in rows]
