"""evaluate.py <probe dir> <tries>: per query the first try and, as ClickBench counts, the better one of the second and the third in ms, and
the MB read from disk in the first try and in the mean of the others; medians over the rounds, each side against the first one"""
import collections
import statistics
import sys

tries = int(sys.argv[2])
units = {"cold": "ms", "hot": "ms", "cold read": "MB", "hot read": "MB"}
tables = {name: collections.defaultdict(dict) for name in units}
for line in open(f"{sys.argv[1]}/tries.txt"):
    number, query, side, *values = line.split()
    if len(values) == 2 * tries:
        values = [float(value) for value in values]
        times, reads = values[:tries], values[tries:]
        found = {"cold": times[0], "hot": min(times[1:]), "cold read": reads[0], "hot read": statistics.mean(reads[1:])}
        for name, value in found.items():
            tables[name][int(query), side][int(number)] = value
sides = list(dict.fromkeys(side for _, side in tables["hot"]))
for query in dict.fromkeys(query for query, _ in tables["hot"]):
    for name, table in tables.items():
        base = statistics.median(table[query, sides[0]].values())
        for side in sides:
            mine = table[query, side]
            middle = statistics.median(mine.values())
            change = f"{100 * (middle / base - 1):+.0f}%" if base else ""
            print(f"Q{query} {name:9s} {side:6s} {middle:9.0f} {units[name]} {change:>5s} | "
                  + " ".join(f"{mine[number]:.0f}" for number in sorted(mine)))
