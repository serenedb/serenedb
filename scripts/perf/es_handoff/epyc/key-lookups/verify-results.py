import sys
from pathlib import Path
from statistics import median

root = Path(__file__).resolve().parent
sys.path.insert(0, str(root.parent / "sql-writes"))
import report

report.root = root


def verify_keys():
    data = report.read(root / "keys.csv")
    assert len(data) == 36
    tag, = {r["build"] for r in data} - {"apply7"}
    for name in ("sparse", "interleaved", "large"):
        changes = []
        for i in range(6):
            pair = [r for r in data if r["name"] == name and int(r["block"]) == i]
            assert [r["build"] for r in pair] == (["apply7", tag] if i % 2 == 0 else [tag, "apply7"])
            assert len({(r["stored"], r["width"]) for r in pair}) == 1
            for row in pair:
                assert min(float(row[k]) for k in ("idle_before", "idle_after")) >= 95
                samples = list(map(int, row["samples_ns"].split()))
                assert len(samples) == 55 and min(samples) > 0
                assert median(samples[5:]) == float(row["median_ns"])
            old, new = pair if i % 2 == 0 else reversed(pair)
            changes.append(100 * (float(new["median_ns"]) / float(old["median_ns"]) - 1))
        print(name, f"{median(changes):+.2f}% elapsed", sum(x < 0 for x in changes), "of 6 faster")


if __name__ == "__main__":
    if len(sys.argv) > 1:
        directory, tag = Path(sys.argv[1]), sys.argv[2]
        report.save("keys", report.read(directory / (tag + "-keys.csv")))
        report.export_micro(directory, tag)
        report.export_fixed(directory, tag)
        report.export_profiles(directory, tag, ("KeyProbe::FirstMatchSorted", "LowerBoundFrom",
                                                 "__memcmp_evex_movbe", "PieceTermIterator<false>::seek_ge"))
        for series in sys.argv[3:]:
            report.export_http(directory, tag, series)
    verify_keys()
    report.verify_micro()
    report.verify_fixed()
    report.verify_profiles()
    records = []
    direct = []
    for path in sorted(root.glob("*-pairs.csv")):
        series = path.name.removesuffix("-pairs.csv")
        samples = report.verify_http(series)
        if series.startswith("keycheck"):
            direct.extend(dict(series=series, **r) for r in samples)
        elif series not in ("control", "serial"):
            records.extend(dict(series=series, **r) for r in samples)
    summary = report.pooled(records)
    parent = report.pooled(direct, ("apply7",))
    assert len(summary) == 48 and len(parent) == 6
    for name, rows in (("summary", summary), ("parent", parent)):
        if len(sys.argv) > 1:
            report.save(name, rows)
        else:
            assert report.read(root / f"{name}.csv") == [{k: str(v) for k, v in r.items()} for r in rows]
