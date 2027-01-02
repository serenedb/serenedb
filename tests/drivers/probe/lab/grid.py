"""grid.py <data dir> <threads> <out.tsv> [<least MB of rows>]: statements that step over the border of the rule, for ten kinds of GROUP BY on rows chosen at random. One server, trace on: how many rows does each kind keep at 9 filters?
Then the filters are chosen so that the rows still to come, when every thread has filled its first table, are STEPS times the border (three tables of the merge for each of 16 partitions). Kinds that keep too few rows even without a filter get fewer steps"""
import math, os, sys
here = os.path.dirname(os.path.abspath(__file__)); src = open(here + '/why.py').read()
data_, threads, target = sys.argv[1], int(sys.argv[2]), sys.argv[3]
STEPS = [float(x) for x in os.environ.get('STEPS', '-.1,.1,.35,.6,.85,1,1.2,1.5,2,3.5').split(',')]; ALL = 100003; TABLE = 20800
inner = lambda key, more='': f'(SELECT {key}, COUNT(*) AS c{more} FROM hits WHERE {{w}} GROUP BY {key}) t'
KINDS = {
    'hash of a number': (131072, 'SELECT COUNT(DISTINCT WatchID) FROM hits WHERE {w}'),
    'hash of a number with repeats': (131072, 'SELECT COUNT(DISTINCT URLHash) FROM hits WHERE {w}'),
    'users per region': (32768, 'SELECT RegionID, COUNT(DISTINCT UserID) AS u FROM hits WHERE {w} GROUP BY RegionID ORDER BY u DESC LIMIT 10'),
    'different titles': (32768, 'SELECT COUNT(DISTINCT Title) FROM hits WHERE {w}'),
    'different pages': (32768, 'SELECT COUNT(DISTINCT URL) FROM hits WHERE {w}'),
    'number with count': (32768, 'SELECT COUNT(*), MAX(c) FROM ' + inner('URLHash')),
    'two numbers with sums': (32768, 'SELECT COUNT(*), MAX(c), MAX(s), MAX(a) FROM ' + inner('WatchID, ClientIP', ', SUM(IsRefresh) AS s, AVG(ResolutionWidth) AS a')),
    'title with count': (32768, 'SELECT COUNT(*), MAX(c) FROM ' + inner('Title')),
    'referer with count': (32768, 'SELECT COUNT(*), MAX(c) FROM ' + inner('Referer')),
    'title with users': (32768, 'SELECT Title, COUNT(DISTINCT UserID) AS u FROM hits WHERE {w} GROUP BY Title ORDER BY u DESC LIMIT 10'),
}
PLAIN = [x for x in os.environ.get('PLAIN', '').split(',') if x]  # millions of rows: tables plain_<n>, the same kinds without a filter
if os.environ.get('KINDS'): KINDS = {k: v for k, v in KINDS.items() if k in os.environ['KINDS'].split(',')}
def sql(text, part): return text.format(w=f'abs(WatchID % {ALL}) < {max(1, round(part * ALL))}')
sys.argv = ['why.py', data_, str(threads), '1', '1', 'none']; exec(src[:src.index('def layouts(')])
PROGRAMS['probe'] = os.path.realpath(os.environ.get('PROBE', here + '/builds/probe/bin/serenedb'))
file = f'{os.environ.get("TRACES", "/dev/shm")}/six-grid-{os.getpid()}'; parts = [1 / 1.8 ** i for i in range(9)]
srv = Server('probe', threads, f'0-{threads - 1}' if PIN else None, {'SIX_TRACE': file, 'SIX_GUESS': 'off'})
for slots, q in KINDS.values():
    for p in parts: srv.conn.ask(sql(q, p))
srv.stop(); runs = list(phases.runs(file))[-len(KINDS) * len(parts):]; os.remove(file)
with open(target, 'w') as out:
    for name, (slots, q) in KINDS.items():
        for m in PLAIN: print(f'{name}, all rows x{m}', q.replace(' WHERE {w}', '').replace('FROM hits', f'FROM plain_{m}'), sep='\t', file=out)
    for i, (name, (slots, q)) in enumerate(KINDS.items()):
        kept = [max((e[3] for e in run if e[8] == 'stored'), default=0) for run in runs[i * len(parts):(i + 1) * len(parts)]]; steps = []
        for r in STEPS:
            want = threads * TABLE + r * 3 * 16 * slots
            for (p0, k0), (p1, k1) in zip(zip(parts, kept), zip(parts[1:], kept[1:])):
                if k0 >= want > k1 > 0:
                    part = math.exp(math.log(p1) + (math.log(p0) - math.log(p1)) * (math.log(want) - math.log(k1)) / (math.log(k0) - math.log(k1)))
                    steps.append(r); print(f'{name} x{r:g}', sql(q, part), sep='\t', file=out); break
        print(f'  {name:30s} keeps {kept[0] / 1e6:6.2f}M of all rows, {kept[-1] / 1e6:5.2f}M of 1 in 110 | steps {" ".join(f"{s:g}" for s in steps)}', flush=True)
