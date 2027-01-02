"""evaluate.py <probe dir> <tries>: per query the first try and, as ClickBench counts, the better one of the second and the third, medians
over the rounds, each side against the first one of the same round"""
import collections
import statistics
import sys

times = {"cold": collections.defaultdict(dict), "hot": collections.defaultdict(dict)}
for line in open(f"{sys.argv[1]}/tries.txt"):
    number, query, side, *tries = line.split()
    if len(tries) == int(sys.argv[2]):
        tries = [float(time) for time in tries]
        times["cold"][int(query), side][int(number)] = tries[0]
        times["hot"][int(query), side][int(number)] = min(tries[1:3])
sides = list(dict.fromkeys(side for _, side in times["hot"]))
for query in dict.fromkeys(query for query, _ in times["hot"]):
    for name, table in times.items():
        base = table[query, sides[0]]
        for side in sides:
            mine = table[query, side]
            ratios = [mine[number] / base[number] for number in mine if number in base]
            if ratios:
                print(f"Q{query} {name:4s} {side:8s} {statistics.median(mine.values()):8.1f} ms, against {sides[0]} {statistics.median(ratios):.3f}, "
                      f"slower in {sum(ratio > 1 for ratio in ratios)} of {len(ratios)} rounds | " + " ".join(f"{mine[number]:.1f}" for number in sorted(mine)))
