"""where.py <data dir> <statements.tsv> <threads> <rounds> <runs> <side[:VAR=value,...]>...: where do threads stand still, without perf? For every statement and side a fresh server; during each run /proc/<pid>/task/*/syscall is read again and again: a thread that sleeps inside mmap, munmap, madvise, mincore or a page fault waits for the lock of the address space. Prints per run: thread milliseconds lost in each, as samples x time between samples"""
import collections, os, re, sys, threading, time, statistics as St
here = os.path.dirname(os.path.abspath(__file__)); src = open(here + '/why.py').read()
data_, tsv, threads, rounds_, runs_ = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4]), int(sys.argv[5])
sides = [(a.partition(':')[0], dict(p.split('=', 1) for p in a.partition(':')[2].split(',') if p)) for a in sys.argv[6:]]
sys.argv = ['why.py', data_, str(threads), '1', '1', 'none']; exec(src[:src.index('def layouts(')])
PROGRAMS['probe'] = os.path.realpath(os.environ.get('PROBE', here + '/builds/probe/bin/serenedb'))
P = [l.rstrip('\n').split('\t')[:2] for l in open(tsv) if l.strip() and l[0] != '#']
if os.environ.get('ONLY'): P = [p for p in P if re.search(os.environ['ONLY'], p[0])]
NAMES = {9: 'mmap', 10: 'mprotect', 11: 'munmap', 27: 'mincore', 28: 'madvise', 202: 'futex', -1: 'fault'} if os.uname().machine == 'x86_64' else {222: 'mmap', 226: 'mprotect', 215: 'munmap', 232: 'mincore', 233: 'madvise', 98: 'futex', -1: 'fault'}
M = collections.defaultdict(list)
def watch(pid, stop, lost):
    files = [os.open(f'/proc/{pid}/task/{t}/syscall', os.O_RDONLY) for t in os.listdir(f'/proc/{pid}/task')]; last = time.perf_counter()
    while not stop.is_set():
        found = collections.Counter()
        for f in files:
            try: w = os.pread(f, 24, 0).split()
            except OSError: continue
            if w and w[0] != b'running': found[NAMES.get(int(w[0]), 'other')] += 1
        now = time.perf_counter(); lost.update({k: v * (now - last) * 1e3 for k, v in found.items()}); lost['sweeps'] += 1; last = now
    for f in files: os.close(f)
for r in range(rounds_):
    for what, q in P:
        for s, env in sides if r % 2 == 0 else sides[::-1]:
            srv = Server('probe', threads, f'0-{threads - 1}' if PIN and threads <= os.cpu_count() else None, env)
            for i in range(runs_):
                stop, lost = threading.Event(), collections.Counter(); t = threading.Thread(target=watch, args=(srv.pid, stop, lost)); t.start(); x = srv.conn.ask(q); stop.set(); t.join(); M[what, s, i].append((x, lost))
            srv.stop()
for what, _ in P:
    for s, _ in sides: print(f'{what[:31]:32s} {s:9s} ' + ' | '.join((lambda v: f'run {i + 1}: {St.median(x for x, _ in v):6.1f} ms ({St.median(c["sweeps"] for _, c in v):.0f} looks) ' + ' '.join(f'{n} {St.median(c[n] for _, c in v):.0f}' for n in ('mmap', 'munmap', 'madvise', 'mincore', 'fault')))(M[what, s, i]) for i in range(1, runs_)), flush=True)
