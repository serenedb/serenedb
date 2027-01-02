"""func.py <data dir> <statements.tsv> <threads> <turns> <runs> <side[:VAR=value,..]>...: which functions take more? perf stat and perf record of every side in turns, million cycles in user mode per run"""
import collections, os, random, re, subprocess, sys, statistics as St
here = os.path.dirname(os.path.abspath(__file__)); src = open(here + '/why.py').read()
data_, tsv, threads, turns, runs_ = sys.argv[1], sys.argv[2], *map(int, sys.argv[3:6])
sides = [(a.partition(':')[0], dict(p.split('=', 1) for p in a.partition(':')[2].split(',') if p)) for a in sys.argv[6:]]
sys.argv = ['why.py', data_, str(threads), '1', '1', 'none']; exec(src[:src.index('def layouts(')])
PROGRAMS.update({s: os.path.realpath(f'{here}/builds/{s}/bin/serenedb') for s, _ in sides})
P = [l.rstrip('\n').split('\t')[:2] for l in open(tsv) if l.strip() and l[0] != '#']; P = [p for p in P if re.search(os.environ.get('ONLY', ''), p[0])]; tmp = os.environ.get('TRACES', '/dev/shm') + f'/six-func-{os.getpid()}'
perf = ['perf'] if subprocess.run('perf stat -e cycles:u true', shell=True, capture_output=True).returncode == 0 else ['sudo', '-n', 'perf']
EV = [e for e in ('cycles:u', 'instructions:u', 'cycles:k', 'L1-dcache-load-misses:u', 'LLC-load-misses:u', 'dTLB-load-misses:u', 'dTLB-store-misses:u', 'l2_rqsts.miss:u', 'mem_load_l3_hit_retired.xsnp_fwd:u', 'mem_inst_retired.lock_loads:u', 'context-switches', 'minor-faults') if subprocess.run([*perf, 'stat', '-e', e, 'true'], capture_output=True).returncode == 0]
alive = [(s, Server(s, threads, f'0-{threads - 1}' if PIN else None, env)) for s, env in sides]; base = sides[0][0]
def during(args, srv, q):
    p = subprocess.Popen([*perf, *args, '-p', str(srv.pid)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL); time.sleep(3 if args[0] == 'record' else .5)
    v = [srv.conn.ask(q) for _ in range(runs_)]; subprocess.run([*(['sudo', '-n'] if perf[0] == 'sudo' else []), 'kill', '-INT', str(p.pid)]); p.wait(); return v
say(f'{threads} threads, {turns} turns of {runs_} runs, counters {" ".join(EV)}')
for name, q in P:
    C = collections.defaultdict(lambda: collections.defaultdict(list)); F = collections.defaultdict(lambda: collections.defaultdict(list)); W = collections.defaultdict(list)
    for s, srv in alive: [srv.conn.ask(q) for _ in range(5)]
    for t in range(turns):
        for s, srv in random.Random(f'{name} {t}').sample(alive, len(alive)):
            W[s] += during(['stat', '-x,', '-o', f'{tmp}.stat', '-e', ','.join(EV)], srv, q)
            for l in open(f'{tmp}.stat'):
                w = l.split(',')
                if len(w) > 3 and w[0].replace('.', '').isdigit(): C[w[2]][s].append(float(w[0]) / runs_)
            during(['record', '-q', '-e', 'cycles:u', '-F', '1999', '-o', f'{tmp}.data'], srv, q); D = collections.Counter()
            for l in subprocess.run([*perf, 'script', '-i', f'{tmp}.data', '-F', 'period,ip,sym'], capture_output=True, text=True).stdout.split('\n'):
                m = re.match(r'\s*(\d+)\s+[0-9a-f]+\s+(.*)', l)
                if m: D[re.sub(r'\+0x[0-9a-f]+.*$', '', m[2])[:170]] += int(m[1]) / 1e6 / runs_
            for f, v in D.items(): F[f][s].append(v)
    print(f'== {name}: ms ' + ' | '.join(f'{s} {St.median(W[s]):.2f} {100 * (St.median(W[s]) / St.median(W[base]) - 1):+.1f}%' for s, _ in sides))
    for e in C: b = St.median(C[e][base]); u = 1e6 if b > 1e6 else 1e3 if b > 1e4 else 1; print(f'   {e:38s} ' + ' | '.join(f'{St.median(C[e][s]) / u:9.2f} {100 * (St.median(C[e][s]) / max(b, 1e-9) - 1):+5.1f}%' for s, _ in sides) + (' M' if u == 1e6 else ' k' if u == 1e3 else ''))
    mid = lambda f, s: St.median(F[f][s] + [0] * (turns - len(F[f][s]))); order = sorted(F, key=lambda f: -max(abs(mid(f, s) - mid(f, base)) for s, _ in sides))
    print('   all functions ' + ' '.join(f'{sum(mid(f, s) for f in F):9.1f}' for s, _ in sides))
    for f in order[:int(os.environ.get('TOP', 18))]: print('   ' + ' '.join(f'{mid(f, s):8.2f}' for s, _ in sides), f[:150])
    sys.stdout.flush()
for s, srv in alive: srv.stop()
for e in ('stat', 'data'): os.path.exists(f'{tmp}.{e}') and os.remove(f'{tmp}.{e}')
