"""path.py <data dir> <statements.tsv> <threads> <rounds> <runs> <side[:VAR=value,..]>...: on which way through a statement is the time lost? One program with the timeline (builds/counted), every statement and side on a server of its own. Of the first GROUP BY, ms after the question: the last thread begins; the first, the middle and the last thread hands its partitions over (combine); finalize; the first, the middle and the last merge begins; the last merge ends; the answer. And the longest and all combines and merges together. Every run goes to path.tsv, medians of run 3 and later are printed"""
import collections, os, random, re, sys, statistics as St
here = os.path.dirname(os.path.abspath(__file__)); src = open(here + '/why.py').read()
data_, tsv, threads, rounds_, runs_ = sys.argv[1], sys.argv[2], *map(int, sys.argv[3:6])
sides = [(a.partition(':')[0], dict(p.split('=', 1) for p in a.partition(':')[2].split(',') if p)) for a in sys.argv[6:]]
sys.argv = ['why.py', data_, str(threads), '1', '1', 'none']; exec(src[:src.index('def layouts(')])
PROGRAMS['counted'] = os.path.realpath(os.environ.get('PROBE', here + '/builds/counted/bin/serenedb'))
P = [l.rstrip('\n').split('\t')[:2] for l in open(tsv) if l.strip() and l[0] != '#']; P = [p for p in P if re.search(os.environ.get('ONLY', ''), p[0])]; MEM = os.environ.get('TRACES', '/dev/shm')
F = ('ms', 'parts', 'kept', 'moved', 'asks', 'blocks', 'started', 'c_first', 'c_mid', 'c_last', 'final', 'm_first', 'm_mid', 'm_last', 'm_end', 'rest', 'c_longest', 'c_wall', 'c_cpu', 'm_longest', 'm_wall', 'm_cpu', 'm_slept', 'scan_cpu', 'scan_sys', 'scan_faults', 'move_cpu', 'move_last', 'of_last', 'late', 'handover')
def look(ms, run):
    T = phases.tasks(run); fin = next((t for t in T if t.name == 'finalize'), None)
    if not fin: return None
    t0 = run[0][0]; at = lambda v: (v - t0) / 1e6; cpu = lambda v: sum(t.cpu for t in v) / 1e6; wall = lambda v: sum(t.end - t.begin for t in v) / 1e6; nxt = [t.begin for t in T if t.name == 'finalize' and t.begin > fin.begin]
    note = lambda n: sum(e[3] for e in run if e[8] == n and e[0] <= fin.end + 1); scan = [t for t in T if t.name == 'PipelineTask' and t.begin < fin.begin]; C = sorted(t for t in T if t.name == 'combine' and t.begin < fin.begin); G = sorted(t for t in T if t.name == 'merge' and (not nxt or t.begin < nxt[0])); V = [t for t in T if t.name.startswith('move') and t.begin < fin.begin]
    if not C or not G: return None
    last = max(C, key=lambda t: t.end)
    return dict(zip(F, (ms, next(e[3] for e in run if e[8] == 'partitions'), next(e[3] for e in run if e[8] == 'stored'), sum(t.arg for t in V), note('asks'), note('blocks'), at(max(t.begin for t in scan)), at(C[0].begin), at(C[len(C) // 2].begin), at(C[-1].begin), at(fin.begin), at(G[0].begin), at(G[len(G) // 2].begin), at(G[-1].begin), at(max(t.end for t in G)), (run[-1][0] - max(t.end for t in G)) / 1e6, max(t.end - t.begin for t in C) / 1e6, wall(C), cpu(C), max(t.end - t.begin for t in G) / 1e6, wall(G), cpu(G), sum(t.slept for t in G), cpu(scan), sum(t.system for t in scan) / 1e6, sum(t.faults for t in scan), cpu(V), at(max((t.begin for t in V), default=t0)), (last.end - last.begin) / 1e6, sum(t.name == 'move at end' for t in V), (fin.begin - C[-1].begin) / 1e6)))
say(f'{threads} threads, {len(P)} statements, {len(sides)} sides, {rounds_} rounds of {runs_} runs, each on a fresh server'); M = collections.defaultdict(list); out = open(RESULTS + '/path.tsv', 'a')
if out.tell() == 0: print('threads', 'round', 'statement', 'side', 'run', *F, sep='\t', file=out)
for r in range(rounds_):
    for name, q in P:
        for s, env in random.Random(f'{name} {r // 2}').sample(sides, len(sides))[::1 if r % 2 == 0 else -1]:
            file = f'{MEM}/six-path-{os.getpid()}'; srv = Server('counted', threads, f'0-{threads - 1}' if PIN and threads <= os.cpu_count() else None, {**env, 'SIX_TRACE': file}); times = [srv.conn.ask(q) for _ in range(runs_)]; srv.stop(); every = list(phases.runs(file)); os.remove(file)
            for i, (ms, run) in enumerate(zip(times, every[len(every) - runs_:])):
                if d := look(ms, run):
                    print(threads, r, name, s, i + 1, *(f'{d[k]:.3f}'.rstrip('0').rstrip('.') for k in F), sep='\t', file=out)
                    if i >= 2: M[name, s].append(d)
    out.flush()
for name, _ in P:
    print(f'== {name}'); b = {k: St.median(d[k] for d in M[name, sides[0][0]]) for k in F}
    for s, _ in sides:
        v = {k: St.median(d[k] for d in M[name, s]) for k in F}; g = lambda k: f'{v[k]:.2f}'
        print(f'  {s:8s} ms {g("ms")} ({v["ms"] - b["ms"]:+.2f}) | {v["parts"]:.0f} parts, {v["kept"] / 1e6:.2f}M rows, moved {v["moved"] / 1e6:.2f}M until {g("move_last")}, asks {v["asks"]:.0f}, blocks {v["blocks"]:.0f} | threads in {g("started")} | combines begin {g("c_first")} {g("c_mid")} {g("c_last")}, finalize {g("final")} ({v["final"] - b["final"]:+.2f}) | merges begin {g("m_first")} {g("m_mid")} {g("m_last")}, end {g("m_end")} ({v["m_end"] - b["m_end"]:+.2f}) | rest {g("rest")} | combine longest {g("c_longest")} the last {g("of_last")} from its begin to finalize {g("handover")}, changed at the end {v["late"]:.0f} cpu {g("c_cpu")} wall {g("c_wall")} | merge longest {g("m_longest")} cpu {g("m_cpu")} wall {g("m_wall")} slept {v["m_slept"]:.0f} | scan cpu {v["scan_cpu"]:.0f} sys {v["scan_sys"]:.0f} faults {v["scan_faults"]:.0f} moves cpu {g("move_cpu")}', flush=True)
