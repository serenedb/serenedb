"""fresh.py <data dir> <statements.tsv> <threads> <rounds> <runs> <side[:VAR=value,...]>...: every statement and side on a server of its own, as ClickBench measures, every run recorded. One program (builds/probe) with a timeline, the sides differ in the environment.
ONLY=<regex> picks statements, DROP=1 drops the page cache before each server (needs sudo). Writes results/fresh.tsv, one line per run:
round, statement, side, run, ms | whole process: processor ms, system ms, minor faults, sleeps, ms in the queue for a CPU | first GROUP BY: partitions, rows kept, rows moved, threads that moved | ms after the start: first and last beginning of a move, end of the scan phase, end of the last merge | longest move ms | all moves: wall, processor, system ms, faults, sleeps | all pipeline tasks of the scan phase: wall, processor, system ms, faults, sleeps | all merges: wall, processor, system ms, faults | address space that the run added, MB, memory after it, MB | questions to the scan | blocks that the scan phase asked for"""
import collections, os, random, subprocess, sys, statistics as St
here = os.path.dirname(os.path.abspath(__file__)); src = open(here + '/why.py').read()
data_, tsv, threads, rounds_, runs_ = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4]), int(sys.argv[5])
sides = [(a.partition(':')[0], dict(p.split('=', 1) for p in a.partition(':')[2].split(',') if p)) for a in sys.argv[6:]]
sys.argv = ['why.py', data_, str(threads), '1', '1', 'none']; exec(src[:src.index('def layouts(')])
PROGRAMS['probe'] = os.path.realpath(os.environ.get('PROBE', here + '/builds/probe/bin/serenedb'))
P = [l.rstrip('\n').split('\t')[:2] for l in open(tsv) if l.strip() and l[0] != '#']
if os.environ.get('ONLY'): P = [p for p in P if re.search(os.environ['ONLY'], p[0])]
MEM = os.environ.get('TRACES', '/dev/shm'); out = open(RESULTS + '/fresh.tsv', 'a'); M = collections.defaultdict(list)
ms = lambda ns: round(ns / 1e6, 3)
def space(pid): v = open(f'/proc/{pid}/statm').read().split(); return int(v[0]) * 4096 / 1e6, int(v[1]) * 4096 / 1e6
def look(run):
    if not run: return [''] * 29
    t0 = run[0][0]; T = phases.tasks(run); fin = next((t for t in T if t.name == 'finalize'), None)
    if not fin: return [''] * 29
    stored = next((e[3] for e in run if e[8] == 'stored'), 0); parts = next((e[3] for e in run if e[8] == 'partitions'), 0)
    moves = [t for t in T if t.name.startswith('move') and t.begin < fin.begin]; scan = [t for t in T if t.name == 'PipelineTask' and t.begin < fin.begin]; merges = [t for t in T if t.name == 'merge']
    nxt = [t.begin for t in T if t.name == 'finalize' and t.begin > fin.begin]; merges = [t for t in merges if not nxt or t.begin < nxt[0]]
    add = lambda v: [ms(sum(t.end - t.begin for t in v)), ms(sum(t.cpu for t in v)), ms(sum(t.system for t in v)), sum(t.faults for t in v), sum(t.slept for t in v)]
    return [parts, stored, sum(t.arg for t in moves), len(moves), ms(min((t.begin for t in moves), default=t0) - t0), ms(max((t.begin for t in moves), default=t0) - t0), ms(fin.begin - t0), ms(max((t.end for t in merges), default=fin.end) - t0), ms(max((t.end - t.begin for t in moves), default=0)), *add(moves), *add(scan), *add(merges)[:4], sum(e[3] for e in run if e[8] == 'asks'), sum(e[3] for e in run if e[8] == 'blocks')]
say(f'{threads} threads, {len(P)} statements, {len(sides)} sides, {rounds_} rounds of {runs_} runs, each on a fresh server')
for r in range(rounds_):
    for name, q in P:
        for s, env in random.Random(f'{name} {r}').sample(sides, len(sides)):
            if os.environ.get('DROP'): subprocess.run('sync; echo 3 | sudo -n tee /proc/sys/vm/drop_caches', shell=True, stdout=subprocess.DEVNULL)
            file = f'{MEM}/six-fresh-{os.getpid()}'; srv = Server('probe', threads, f'0-{threads - 1}' if PIN and threads <= os.cpu_count() else None, {**env, 'SIX_TRACE': file}); rows, more = [], []
            for i in range(runs_):
                a, g = srv.usage(), space(srv.pid); x = srv.conn.ask(q); b, h = srv.usage(), space(srv.pid); rows.append((x, *(round(v - u, 1) for u, v in zip(a, b)))); more.append((round(h[0] - g[0]), round(h[1])))
            srv.stop(); every = list(phases.runs(file)); os.remove(file); every = every[len(every) - runs_:] if len(every) >= runs_ else [None] * runs_
            for i, (w, run) in enumerate(zip(rows, every)): f = look(run); f = [*f[:-2], *more[i], *f[-2:]]; print(r, name, s, i + 1, f'{w[0]:.3f}', *w[1:], *f, sep='\t', file=out); M[name, s, i].append((*w, *f))
    out.flush()
mid = lambda v: St.median(x for x in v if x != '') if any(x != '' for x in v) else 0
print(f'{"":32s} {"side":9s} ' + ' | '.join(f'{f"run {i + 1}: ms faults cpu moved decided longest space blocks":^67s}' for i in range(1, runs_)))
for name, _ in P:
    for s, _ in sides: print(f'{name[:31]:32s} {s:9s} ' + ' | '.join((lambda v: f'{mid([x[0] for x in v]):6.1f} {mid([x[3] for x in v]) / 1e3:6.0f}k {mid([x[1] for x in v]):6.0f} {mid([x[8] for x in v]) / 1e6:5.2f}M {mid([x[10] for x in v]):5.1f} {mid([x[14] for x in v]):5.1f} {mid([x[-4] for x in v]) / 1e3:5.1f}G {mid([x[-1] for x in v]) / 1e3:5.1f}k {100 * sum(x[6] != "" and x[6] > 16 for x in v) // len(v):3d}%')(M[name, s, i]) for i in range(1, runs_)), flush=True)
