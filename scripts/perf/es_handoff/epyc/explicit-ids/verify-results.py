import sys
from pathlib import Path
from statistics import median

import tails

root = Path(__file__).resolve().parent
sys.path.insert(0, str(root.parent / "sql-writes"))
import report

report.root = root
symbols = ("WriteEsDocRow", "EsBulkExecute", "ForEachSegmentKey", "Writes::PrepareCommit",
           "ColumnWriter::Compress", "PhysicalMergeWork::GetDataInternal", "PackRows",
           "ClientContext::CreatePreparedStatementInternal", "HttpSession::RunStatement",
           "HttpSession::RunPrepared", "AppendWriteResult",
           "BulkHandler::Handle", "StringHeap::AddBlobToHeap", "KeyProbe::Sorted::Exists")
sizes = {"feeder": 4, "spaced": 4, "e256": 4, "random500": 2, "2.7m": 2}


def check_profile(prefix, tag):
    report.verify_profiles(prefix, 32)
    rows = report.read(root / (prefix + "profiles.csv"))
    tails.check(report.read(root / (prefix + "tails.csv")), rows)
    functions = report.read(root / (prefix + "symbols.csv"))
    assert not any(int(r["fallback"]) for r in rows)
    for size, n in sizes.items():
        for build in ("fields", tag):
            samples = [r for r in rows if r["size"] == size and r["build"] == build]
            assert {int(r["block"]) for r in samples} == set(range(n))
            print(size, build, *[round(median(float(r[c]) for r in samples))
                                  for c in ("approx_cycles", "scan_cycles", "handler_cycles",
                                            "keys_cycles", "cpu_ms", "wait_ms")])
            for name in symbols:
                counts = [sum(float(r["inclusive_pct"]) for r in functions if "<" not in r["symbol"]
                              and r["size"] == size and r["build"] == build
                              and int(r["block"]) == i and r["symbol"].endswith(name))
                          for i in range(n)]
                print(name, round(median(counts), 2))


def resources(records, tag):
    rows = []
    for size in ("groupgen", "rotated", "random500"):
        samples = {(r["series"], r["block"], r["build"]): r for r in records if r["size"] == size}
        pairs = sorted({(series, block) for series, block, _ in samples})
        for key in ("cpu_ms", "wait_ms"):
            before, after = [[float(samples[s, i, build][key]) for s, i in pairs]
                             for build in ("fields", tag)]
            paired = [100 * (y / x - 1) for x, y in zip(before, after)]
            rows.append(dict(size=size, metric=key, pairs=len(paired), before=round(median(before), 3),
                             after=round(median(after), 3), paired_pct=round(median(paired), 2)))
    return rows


if __name__ == "__main__":
    if len(sys.argv) > 1:
        directory = Path(sys.argv[1])
        report.export_profiles(directory, "hitbound", symbols, ("explicitprofile", "singleprofile"), "before-")
        report.save("before-tails", list(tails.export(directory / "harness", "hitbound")))
    check_profile("before-", "hitbound")
    if len(sys.argv) > 1:
        tag = sys.argv[2]
        report.export_profiles(directory, tag, symbols, ("explicitprofile", "singleprofile"), "explicit-")
        report.save("explicit-tails", list(tails.export(directory / "harness", tag)))
        report.export_profiles(directory, tag, symbols)
        report.export_profiles(directory, tag, symbols, ("groupedprofile",), "grouped-")
        report.export_micro(directory, tag)
        report.export_fixed(directory, tag)
        report.export_http(directory, "sourceview", "cost")
        report.export_http(directory, tag, "boundscheck")
        for series in sys.argv[3:]:
            report.export_http(directory, tag, series)

    report.verify_micro()
    report.verify_fixed()
    report.verify_profiles()
    report.verify_profiles("grouped-", 16)
    records = []
    for path in sorted(root.glob("*-pairs.csv")):
        series = path.name.removesuffix("-pairs.csv")
        runs = report.verify_http(series)
        if series in ("cost", "boundscheck"):
            assert len(runs) == (144 if series == "cost" else 72)
        elif series not in ("control", "serial"):
            records.extend(dict(series=series, **r) for r in runs)
    summary = report.pooled(records)
    assert len(summary) == 48
    tag, = {r["trial"] for r in summary}
    check_profile("explicit-", tag)
    counters = resources(records, tag)
    if len(sys.argv) > 1:
        report.save("summary", summary)
        report.save("resources", counters)
    else:
        assert report.read(root / "summary.csv") == [{k: str(v) for k, v in r.items()} for r in summary]
        assert report.read(root / "resources.csv") == [{k: str(v) for k, v in r.items()} for r in counters]
