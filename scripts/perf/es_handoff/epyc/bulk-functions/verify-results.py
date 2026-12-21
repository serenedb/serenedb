import sys
from pathlib import Path

root = Path(__file__).resolve().parent
sys.path.insert(0, str(root.parent / "sql-writes"))
import report

report.root = root


if __name__ == "__main__":
    if len(sys.argv) > 1:
        directory, tag = Path(sys.argv[1]), sys.argv[2]
        report.export_micro(directory, tag)
        report.export_fixed(directory, tag)
        symbols = ("MatchReturnedIds", "EsWriteGroup::AddId", "WriteEsDocRow", "ContainsToInClauseRule::Apply",
                   "Value::DefaultCastAs", "Value::Value", "Value::~Value")
        report.export_profiles(directory, tag, symbols)
        report.export_profiles(directory, tag, symbols, ("feedprofile",), "matching-")
        for series in sys.argv[3:]:
            report.export_http(directory, tag, series)
    report.verify_micro()
    report.verify_fixed()
    report.verify_profiles()
    report.verify_profiles("matching-", 16)
    records = []
    direct = []
    for path in sorted(root.glob("*-pairs.csv")):
        series = path.name.removesuffix("-pairs.csv")
        samples = report.verify_http(series)
        if series.startswith("matching"):
            direct.extend(dict(series=series, **r) for r in samples)
        elif series not in ("control", "serial"):
            records.extend(dict(series=series, **r) for r in samples)
    summary = report.pooled(records)
    parent = report.pooled(direct, ("apply7",))
    assert len(summary) == 48 and len(parent) == 9
    for name, rows in (("summary", summary), ("parent", parent)):
        if len(sys.argv) > 1:
            report.save(name, rows)
        else:
            assert report.read(root / f"{name}.csv") == [{k: str(v) for k, v in r.items()} for r in rows]
