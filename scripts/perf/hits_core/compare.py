#!/usr/bin/env python3
import csv
import pathlib
import re
import statistics
import sys

SIDES = ["main", "branch"]

TIMED = ["ms", "cpu_s", "bg_cpu_s", "settle_s", "peak_rss_mb", "written_mb"]
KINDS = {
    "timed": (TIMED, [("ms", False), ("cpu_s", False), ("bg_cpu_s", False), ("peak_rss_mb", False), ("written_mb", False)]),
    "series": (["first_ms", "median_ms"], [("median_ms", False), ("first_ms", False)]),
    "state": (["segments", "index_size"], [("segments", False), ("index_size", False)]),
    "readers": (["tps", "p50_ms", "p95_ms", "p99_ms", "window_s"], [("tps", True), ("p50_ms", False), ("p99_ms", False)]),
    "total": (["cpu_s", "settle_s", "bg_cpu_s"], [("cpu_s", False), ("bg_cpu_s", False)]),
    "small": (
        [
            "w_tps", "w_p50_ms", "w_p99_ms", "w_failed", "w_retried", "w_aborted",
            "r_tps", "r_p50_ms", "r_p99_ms", "r_aborted",
            "cpu_s", "bg_cpu_s", "settle_s", "peak_rss_mb", "written_mb", "buffered", "rows", "segments",
        ],
        [("w_tps", True), ("w_p99_ms", False), ("r_p99_ms", False), ("bg_cpu_s", False), ("peak_rss_mb", False), ("buffered", False)],
    ),
}


def kind_of(name):
    if name.endswith(".state"):
        return "state"
    if name.startswith(("settled.", "after_write.")):
        return "series"
    if name == "total.server_cpu":
        return "total"
    if name.startswith("small."):
        return "small"
    if name == "mixed.idle" or name.startswith(("mixed.background.", "mixed.vacuum.")):
        return "readers"
    return "timed"


def number(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def load(base, side, mode):
    rows = {}
    pattern = re.compile(rf"^{side}\.{mode}(\.r\d+)?$")
    for d in sorted(base.iterdir()):
        if not d.is_dir() or not pattern.match(d.name):
            continue
        for file in ("results.tsv", "small.tsv"):
            path = d / file
            if not path.exists():
                continue
            with path.open() as f:
                for row in csv.reader(f, delimiter="\t"):
                    if row:
                        rows.setdefault(row[0], []).append(row[1:])
    return rows


def summary(runs, index):
    if any(r and r[0] == "FAIL" for r in runs):
        return None, "FAIL"
    values = [number(r[index]) for r in runs if index < len(r)]
    values = [v for v in values if v is not None]
    if not values:
        return None, "-"
    m = statistics.median(values)
    text = f"{m:.6g}"
    if len(values) > 1 and m:
        text += f" ±{(max(values) - min(values)) / 2 / abs(m) * 100:.0f}%"
    return m, text


def gain(main, branch, higher_better):
    if main is None or branch is None or main == 0 or branch == 0:
        return ""
    g = branch / main if higher_better else main / branch
    return f"{g:.2f}x"


def main():
    if len(sys.argv) != 3:
        sys.exit("usage: compare.py <validate|full> <results dir>")
    mode = sys.argv[1]
    base = pathlib.Path(sys.argv[2])
    data = {side: load(base, side, mode) for side in SIDES}
    names = []
    for side in SIDES:
        for name in data[side]:
            if name not in names:
                names.append(name)
    rounds = {side: max((len(v) for v in data[side].values()), default=0) for side in SIDES}
    print(f"medians over rounds (main {rounds['main']}, branch {rounds['branch']}), ±: half the range over the median")
    print("gain: how many times better the branch is (> 1: branch better)")
    for kind, (fields, shown) in KINDS.items():
        kind_names = [n for n in names if kind_of(n) == kind]
        if not kind_names:
            continue
        print()
        print(f"== {kind}")
        print(f"{'case':44} {'metric':12} {'main':>20} {'branch':>20} {'gain':>8}")
        for name in kind_names:
            for field, higher_better in shown:
                index = fields.index(field)
                cells = []
                values = []
                for side in SIDES:
                    runs = data[side].get(name)
                    if not runs:
                        values.append(None)
                        cells.append("-")
                        continue
                    v, text = summary(runs, index)
                    values.append(v)
                    cells.append(text)
                if cells == ["-", "-"]:
                    continue
                print(f"{name:44} {field:12} {cells[0]:>20} {cells[1]:>20} {gain(values[0], values[1], higher_better):>8}")


if __name__ == "__main__":
    main()
