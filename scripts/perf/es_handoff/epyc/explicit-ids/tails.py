import csv
import json
from bisect import bisect_right
from collections import Counter
from statistics import median


def export(harness, tag):
    for path in sorted((harness / (tag + "explicitprofile")).glob("*.json")):
        data = json.loads(path.read_text())
        if data["size"] == "e256":
            continue
        requests = sorted(data["rows"], key=lambda r: r["end"] - r["begin"])
        tail = requests[int(len(requests) * 0.99):]
        bounds = []
        for lo, hi in sorted((r["begin"], r["end"]) for r in tail):
            if bounds and bounds[-1] >= lo:
                bounds[-1] = max(bounds[-1], hi)
            else:
                bounds.extend((lo, hi))
        counts = [Counter(), Counter()]
        with path.with_suffix(".tsv").open() as stream:
            for event in csv.DictReader(stream, delimiter="\t"):
                time = int(event["micros"]) * 1000
                if event["kind"] != "sample" or not data["start"] <= time <= data["end"]:
                    continue
                counter = counts[bisect_right(bounds, time) % 2]
                counter["samples"] += 1
                counter["merges"] += event["phase"] in ("merge", "in-memory")
                counter["scan"] += event["phase"] == "scan"
                counter["keys"] += event["phase"] == "keys"
                counter["compression"] += int(event["compress"])
        for near, count in enumerate(counts):
            yield dict(size=data["size"], build=data["build"], block=data["block"],
                       tail=near, p99_ns=tail[0]["end"] - tail[0]["begin"], **count)


def check(rows, profiles):
    assert len(rows) == 32
    for p in profiles:
        if p["size"] in ("feeder", "spaced"):
            count = sum(int(r["samples"]) for r in rows
                        if all(str(r[k]) == p[k] for k in ("size", "build", "block")))
            assert count == int(p["samples"])
    for shape in ("feeder", "spaced"):
        for build in sorted({r["build"] for r in rows}):
            for tail in (0, 1):
                group = [r for r in rows if r["size"] == shape and r["build"] == build and int(r["tail"]) == tail]
                assert len(group) == 4 and {int(r["block"]) for r in group} == set(range(4))
                keys = ("merges", "scan", "keys", "compression")
                shares = [median(100 * int(r[k]) / int(r["samples"]) for r in group) for k in keys]
                print(shape, build, tail, *(round(x, 1) for x in shares))
