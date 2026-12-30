"""cloud.py <runs.tsv> [least % 3] [side…]: a run without counters, judged over all thread counts together. One observation is one server: a thread count and a round; its value is the median, over the first, second, third and settled run, of this side's time divided by the slower of main and the median of all the other sides in the same round (so a statement where main alone was lucky, or where the bases differ, is left out). Listed: slower in every observation (one may be missing from six on) and by the least per cent in the median. The settled times are shown per thread count."""
import collections, statistics as S, sys
def report(path, least=3.0, only=()):
    R, tol = collections.defaultdict(lambda: collections.defaultdict(lambda: collections.defaultdict(dict))), float(least) / 100
    for l in open(path):
        x = l.rstrip('\n').split('\t')
        if x[4] in ('error', 'died', 'start') or x[4].startswith('disk') or not x[2].isdigit(): continue
        v = R[x[0]][int(x[2]), int(x[3])][x[1]]; k = min(int(x[4]), 4); v[k] = min(float(x[9]), v.get(k, 1e18))
    sides = list(dict.fromkeys(s for v in R.values() for k in v.values() for s in k)); many = len(sides) > 3
    def judge(n, s, sign=1):
        out = {}
        for o, w in sorted(R[n].items()):
            if s not in w or 'main' not in w: continue
            r = []
            for k in w[s]:
                others = [w[z][k] for z in w if z not in (s, 'main') and k in w[z]]
                if k in w['main'] and (not many or len(others) > 1): r.append(w[s][k] / (max if sign > 0 else min)([w['main'][k]] + ([S.median(others)] if many else [])))
            if r: out[o] = S.median(r)
        return out
    def bad(v, sign=1):
        if len(v) < 4: return False
        up = sum((x > 1) == (sign > 0) for x in v.values()); m = S.median(v.values())
        return up >= len(v) - (len(v) >= 6) - (len(v) >= 12) and (m > 1 + tol if sign > 0 else m < 1 - tol)
    def settled(n, s, t):
        a = [w[s][4] for o, w in R[n].items() if o[0] == t and s in w and 4 in w[s]]; return S.median(a) if a else float('nan')
    for s in sides:
        if s == 'main' or only and s not in only: continue
        up = {n: v for n in R if bad(v := judge(n, s))}; down = [n for n in R if bad(judge(n, s, -1), -1)]
        yield f'== {s}: {len(up)} of {len(R)} statements slower than main{" and than the other branches" if many else ""} on every server; {len(down)} faster in the same way'
        for n, v in sorted(up.items(), key=lambda x: -S.median(x[1].values())):
            yield f'   {100 * (S.median(v.values()) - 1):+6.1f}%  {n[:60]:60} ' + '  '.join(f'{t} thr {"/".join(f"{100 * (x - 1):+.0f}" for (a, b), x in v.items() if a == t)}% ({settled(n, "main", t):.1f}->{settled(n, s, t):.1f} ms)' for t in sorted({o[0] for o in v}))
if __name__ == '__main__':
    for line in report(sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else 3, sys.argv[3:]): print(line)
