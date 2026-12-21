import json
import sys
from pathlib import Path
from statistics import median

root = Path(__file__).resolve().parent
sys.path.insert(0, str(root.parent / "sql-writes"))
import report

report.root = root
if len(sys.argv) > 1:
    directory, trial, server = Path(sys.argv[1]), sys.argv[2], sys.argv[3]
    rows = []
    for i in range(1, 7):
        order = ["oldnames", trial]
        if i % 2 == 0:
            order.reverse()
        for build in order:
            path = directory / f"mb-{trial}-names-{i}-{build}.json"
            assert path.with_suffix(".ok").stat().st_size
            for b in json.loads(path.read_text())["benchmarks"]:
                assert b["time_unit"] == "ns" and not b.get("error_occurred")
                rows.append(dict(case=b["name"].split("/")[-1], pair=i, build=build,
                                 iterations=b["iterations"], cpu_ns=b["cpu_time"], elapsed_ns=b["real_time"]))
    report.save("timings", rows)
    report.export_http(directory, server, "enumnames")

rows = report.read(root / "timings.csv")
assert len(rows) == 60
for case in ("action", "result", "names", "deleted", "mixed"):
    sample = [r for r in rows if r["case"] == case]
    assert len(sample) == 12
    before, after = [], []
    for i in range(1, 7):
        pair = [r for r in sample if int(r["pair"]) == i]
        assert len(pair) == 2 and all(int(r["iterations"]) > 0 for r in pair)
        if i % 2 == 0:
            pair.reverse()
        assert pair[0]["build"] == "oldnames" and pair[1]["build"] != "oldnames"
        before.append(float(pair[0]["cpu_ns"]) / 500)
        after.append(float(pair[1]["cpu_ns"]) / 500)
    deltas = [100 * (y / x - 1) for x, y in zip(before, after)]
    print(f"{case:10} {median(before):.3f} to {median(after):.3f} ns/item "
          f"{median(deltas):+.2f}% {sum(d < 0 for d in deltas)}/6 faster")
records = report.verify_http("enumnames")
assert len(records) == 96
print("96 HTTP runs verified")
