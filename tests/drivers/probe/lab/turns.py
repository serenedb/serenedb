"""turns.py <data dir> <statements.tsv> <threads,...> <servers> <rounds> <runs> <side[:VAR=value]>...: one program (builds/probe), the sides differ in the environment. <servers> servers a side, all alive, measured in turns, in another order in every round.
For every run it also reads from the timeline how many partitions each GROUP BY got and how many rows it kept. WORK: a folder on the data's disk. Writes results/turns.tsv (one line per run) and prints a table per number of threads"""
import collections, os, random, sys, statistics as St
here = os.path.dirname(os.path.abspath(__file__)); src = open(here + '/why.py').read()
data_, tsv, pools, servers, rounds_, runs_ = sys.argv[1], sys.argv[2], [int(x) for x in sys.argv[3].split(',')], int(sys.argv[4]), int(sys.argv[5]), int(sys.argv[6])
sides = [(a.partition(':')[0], dict(p.split('=', 1) for p in a.partition(':')[2].split(',') if p)) for a in sys.argv[7:]]
sys.argv = ['why.py', data_, str(max(pools)), '1', '1', 'none']; exec(src[:src.index('def layouts(')])
PROGRAMS['probe'] = os.path.realpath(os.environ.get('PROBE', here + '/builds/probe/bin/serenedb'))
P = [l.rstrip('\n').split('\t')[:2] for l in open(tsv) if l.strip() and l[0] != '#']
if os.environ.get('ONLY'): P = [p for p in P if re.search(os.environ['ONLY'], p[0])]
size = int(os.environ.get('CHUNK', '16')); MEM = os.environ.get('TRACES', '/dev/shm'); out = open(RESULTS + '/turns.tsv', 'a'); asked = open(RESULTS + '/asked.tsv', 'a')
def groupings(run):
    """for every GROUP BY of a run: partitions, kept rows, rows of its busiest thread, ms from the hand-over to the last merge"""
    found, begun = [], []
    for e in run:
        if e[8] == 'combine' and e[5] == 0: begun.append(e[3])
        if e[8] == 'stored': found.append([0, e[3], max(begun, default=0), e[0]]); begun = []
        if e[8] == 'partitions' and found: found[-1][0] = e[3]
    merges = [t for t in phases.tasks(run) if t.name == 'merge']
    for i, f in enumerate(found):
        until = found[i + 1][3] if i + 1 < len(found) else 1 << 63; ends = [t.end for t in merges if f[3] <= t.begin < until]; f.append((max(ends) - f[3]) / 1e6 if ends else 0)
    return found
def moved(run): return sum(t.arg for t in phases.tasks(run) if t.name.startswith('move')), sum(t.arg for t in phases.tasks(run) if t.name == 'move at end')
def mid(v): return St.median(v) if v else 0
for n in pools:
    say(f'{n} threads, {len(sides)} sides, {servers} servers each, {rounds_} rounds of {runs_} runs'); print(f'{"":34s} {"kept rows":>9s} | ' + ' | '.join(f'{s:^31s}' for s, _ in sides)); worse = collections.Counter()
    for at in range(0, len(P), size):
        part = P[at:at + size]; alive = []
        for k in range(servers):
            for s, env in (sides if k % 2 == 0 else sides[::-1]):
                file = f'{MEM}/six-guess-{os.getpid()}-{s}-{k}'; alive.append((s, k, Server('probe', n, f'0-{n - 1}' if PIN else None, {**env, 'SIX_TRACE': file}), file, []))
        T = collections.defaultdict(list); C = collections.defaultdict(list)
        for name, q in part:
            for r in range(rounds_):
                for s, k, srv, file, log in random.Random(f"{name} {r}").sample(alive, len(alive)):
                    warm = 3 if r == 0 else 0
                    for _ in range(warm): srv.conn.ask(q)
                    a = srv.usage()[0]; v = [srv.conn.ask(q) for _ in range(runs_)]; C[name, s].append((srv.usage()[0] - a) / runs_); T[name, s, k] += v
                    log += [None] * warm + [(name, r, x) for x in v]
        G = collections.defaultdict(list)
        for s, k, srv, file, log in alive:
            srv.stop(); every = list(phases.runs(file)); os.remove(file); every = every[len(every) - len(log):] if len(every) >= len(log) else [None] * len(log)
            for note, run in zip(log, every):
                if note is None: continue
                g = groupings(run) if run else []; m = moved(run) if run else (0, 0); G[note[0], s].append((note[2], g))
                seen = [e[3] for e in (run or []) if e[8] == 'read'][:1] + [e[3] for e in (run or []) if e[8] == 'to come'][:1]
                print(n, note[0], s, k, note[1], f'{note[2]:.3f}', '/'.join(str(y[0]) for y in g), *(seen or ('', '')), sep='\t', file=asked)
                print(n, note[0], s, k, note[1], f'{note[2]:.3f}', '/'.join(str(x[0]) for x in g), '/'.join(str(x[1]) for x in g), '/'.join(str(x[2]) for x in g), '/'.join(f'{x[4]:.2f}' for x in g), *m, sum(e[3] for e in (run or []) if e[8] == 'asks'), sum(e[3] for e in (run or []) if e[8] == 'blocks'), sep='\t', file=out)
        out.flush(); asked.flush()
        for name, _ in part:
            cells = []; base = [mid(T[name, sides[0][0], k]) for k in range(servers)]
            for s, _ in sides:
                v = [mid(T[name, s, k]) for k in range(servers)]; x = mid(v); d = (x / mid(base) - 1) * 100; seen = collections.Counter('/'.join(str(y[0]) for y in g) for _, g in G[name, s]); total = sum(seen.values())
                mark = '' if s == sides[0][0] else '!' if min(v) > max(base) and d > 2 else '+' if max(v) < min(base) and d < -2 else ' '; worse[s, mark] += 1
                cells.append(f'{x:7.2f} {"" if s == sides[0][0] else f"{d:+5.1f}%":6s}{mark:1s} {" ".join(f"{p}:{c * 100 // total}" for p, c in seen.most_common(2)):15s}')
            kept = mid([sum(y[1] for y in g) for _, g in G[name, sides[0][0]]]); print(f'{name[:34]:34s} {kept / 1e6:8.2f}M | ' + ' | '.join(cells), flush=True)
    print('slower in every server: ' + ', '.join(f'{s} {worse[s, "!"]}' for s, _ in sides[1:]) + '; faster in every server: ' + ', '.join(f'{s} {worse[s, "+"]}' for s, _ in sides[1:]))
