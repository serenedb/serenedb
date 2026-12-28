import functools
import math
import statistics
from collections import Counter
from dataclasses import dataclass

ALPHA = 0.01
NOISE = 0.03
EFFECT = 0.05
SINGLE = {"time": 0.15, "size": 0.05}
SINGLE_FLOOR = {"time": 5.0, "size": float(1 << 20)}
QUALITY_DELTA = 0.01
FLOOR = 1e-9
Z = {0.01: 2.5758293035489004, 0.05: 1.959963984540054}
WORDS = {"time": ("slower", "faster"), "size": ("larger", "smaller"), "quality": ("worse", "better")}
WORSE = {w for w, _ in WORDS.values()}
BETTER = {b for _, b in WORDS.values()}


@dataclass
class Comparison:
    n: int
    base: float
    head: float
    ratio: float
    lo: float
    hi: float
    p: float
    verdict: str


def _ranks(values):
    order = sorted(range(len(values)), key=values.__getitem__)
    ranks = [0.0] * len(values)
    i = 0
    while i < len(order):
        j = i
        while j + 1 < len(order) and values[order[j + 1]] == values[order[i]]:
            j += 1
        for k in range(i, j + 1):
            ranks[order[k]] = (i + j) / 2 + 1
        i = j + 1
    return ranks


@functools.cache
def _rank_sum_counts(n):
    total = n * (n + 1) // 2
    counts = [1] + [0] * total
    for r in range(1, n + 1):
        for s in range(total, r - 1, -1):
            counts[s] += counts[s - r]
    return counts


def signed_rank_p(diffs):
    d = [x for x in diffs if x != 0]
    n = len(d)
    if n == 0:
        return 1.0
    magnitudes = [abs(x) for x in d]
    ranks = _ranks(magnitudes)
    plus = sum(r for r, x in zip(ranks, d) if x > 0)
    groups = Counter(magnitudes).values()
    if n <= 30 and all(g == 1 for g in groups):
        counts = _rank_sum_counts(n)
        w = round(plus)
        total = 2 ** n
        return min(1.0, 2 * min(sum(counts[:w + 1]), sum(counts[w:])) / total)
    var = n * (n + 1) * (2 * n + 1) / 24 - sum(g ** 3 - g for g in groups) / 48
    if var <= 0:
        return 1.0
    z = max(0.0, abs(plus - n * (n + 1) / 4) - 0.5) / math.sqrt(var)
    return min(1.0, math.erfc(z / math.sqrt(2)))


def walsh_averages(xs):
    return sorted((xs[i] + xs[j]) / 2 for i in range(len(xs)) for j in range(i, len(xs)))


def estimate(xs, alpha=ALPHA):
    walsh = walsh_averages(xs)
    n, m = len(xs), len(walsh)
    k = math.floor(m / 2 - Z[alpha] * math.sqrt(n * (n + 1) * (2 * n + 1) / 24))
    k = max(0, min(k, (m - 1) // 2))
    return statistics.median(walsh), walsh[k], walsh[m - 1 - k]


def _positive(value):
    return max(float(value), FLOOR)


def _quality(base, head):
    b = statistics.median(base)
    h = statistics.median(head)
    delta = h - b
    worse, better = WORDS["quality"]
    verdict = worse if delta <= -QUALITY_DELTA else better if delta >= QUALITY_DELTA else "same"
    return Comparison(len(base), b, h, h / b if b else math.nan, delta, delta, math.nan, verdict)


def compare(base, head, kind="time", effect=EFFECT, alpha=ALPHA, noise=NOISE):
    pairs = [(b, h) for b, h in zip(base, head) if b is not None and h is not None]
    if not pairs:
        return None
    if kind == "quality":
        return _quality([b for b, _ in pairs], [h for _, h in pairs])
    logs = [math.log(_positive(h) / _positive(b)) for b, h in pairs]
    worse, better = WORDS.get(kind, WORDS["time"])
    b_med = statistics.median(b for b, _ in pairs)
    h_med = statistics.median(h for _, h in pairs)
    if len(pairs) == 1:
        r = math.exp(logs[0])
        threshold = SINGLE.get(kind, SINGLE["time"])
        verdict = worse if r >= 1 + threshold else better if r <= 1 / (1 + threshold) else "same"
        if abs(h_med - b_med) < SINGLE_FLOOR.get(kind, 0.0):
            verdict = "same"
        return Comparison(1, b_med, h_med, r, r, r, math.nan, verdict)
    est, lo, hi = estimate(logs, alpha)
    p = signed_rank_p(logs)
    r = math.exp(est)
    margin = math.log1p(noise)
    if abs(est) < margin:
        verdict = "same"
    elif p < alpha and est >= math.log1p(effect) and lo >= margin:
        verdict = worse
    elif p < alpha and est <= -math.log1p(effect) and hi <= -margin:
        verdict = better
    elif -math.log1p(effect) < lo and hi < math.log1p(effect):
        verdict = "same"
    else:
        verdict = "noisy"
    return Comparison(len(pairs), b_med, h_med, r, math.exp(lo), math.exp(hi), p, verdict)


def needs_confirmation(comparison):
    return comparison is not None and comparison.n > 1 and comparison.verdict == "noisy"


def geomean(ratios):
    logs = [math.log(r) for r in ratios if r and r > 0 and math.isfinite(r)]
    return math.exp(sum(logs) / len(logs)) if logs else math.nan
