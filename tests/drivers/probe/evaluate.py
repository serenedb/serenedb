"""evaluate.py <probe dir>: how long a statement takes when several sessions run at once: the mean and the slowest statement of a pass, and
the MB that a pass reads, for the first pass and for the others; medians over the rounds, each side against the first one"""
import collections
import statistics
import sys

tables = {name: collections.defaultdict(list) for name in ("mean ms", "slowest ms", "MB")}
for line in open(f"{sys.argv[1]}/tries.txt"):
    _, mode, side, number, megabytes, *times = line.split()
    times = [float(time) for time in times]
    key = mode, "cold" if number == "1" else "hot", side
    for name, value in (("mean ms", statistics.mean(times)), ("slowest ms", max(times)), ("MB", float(megabytes))):
        tables[name][key].append(value)
sides = list(dict.fromkeys(side for _, _, side in tables["MB"]))
for mode, state in dict.fromkeys((mode, state) for mode, state, _ in tables["MB"]):
    for name, table in tables.items():
        base = statistics.median(table[mode, state, sides[0]])
        for side in sides:
            mine = table[mode, state, side]
            middle = statistics.median(mine)
            change = f"{100 * (middle / base - 1):+.0f}%" if base else ""
            print(f"{mode:5s} {state:4s} {side:6s} {middle:9.0f} {name:10s} {change:>5s} | " + " ".join(f"{value:.0f}" for value in mine))
