"""turns.py <data dir or -> <cases.tsv> <threads> <least tries> <limit MB> <tag> <out dir> <binary> <side>...: one server per side, all alive at once on the same CPUs, taking turns statement by statement; the environment tells the binary its side.
cases.tsv: "name<TAB>statement"; a name with ! is a setup that runs once. Writes <out>/<tag>.txt (median, least, most ms and the median ratio to the first side) and what each server reports to <out>/pair-<tag>-<limit><side>.log. Stops at DEADLINE"""
import atexit, os, shutil, signal, socket, statistics as st, subprocess, sys, time
data, cases, n, least, limit, tag, out, binary, *sides = sys.argv[1:]; n, least = int(n), int(least); SPEND = float(os.environ.get('SPEND', '700')); END = float(os.environ.get('DEADLINE', '1e12'))
started = []; atexit.register(lambda: [x.kill() for x in started if x.poll() is None]); signal.signal(signal.SIGTERM, lambda *_: sys.exit(1))
def packet(t, b): return t + (len(b) + 4).to_bytes(4, 'big') + b
class Conn:
    def __init__(s, port):
        s.c = socket.create_connection(('127.0.0.1', port), timeout=300); s.c.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        b = (196608).to_bytes(4, 'big') + b'user\0postgres\0database\0postgres\0\0'; s.c.sendall((len(b) + 4).to_bytes(4, 'big') + b); s.f = s.c.makefile('rb', 1 << 20); s.wait()
    def wait(s):
        err = None
        while True:
            h = s.f.read(5)
            if len(h) < 5: raise OSError('closed')
            b = s.f.read(int.from_bytes(h[1:], 'big') - 4)
            if h[:1] == b'E': err = b.replace(b'\0', b' ')[:300]
            if h[:1] == b'Z':
                if err: raise RuntimeError(err)
                return
    def query(s, q): t = time.perf_counter(); s.c.sendall(packet(b'Q', q.encode() + b'\0')); s.wait(); return (time.perf_counter() - t) * 1e3
def clone(dst):
    shutil.rmtree(dst, ignore_errors=True)
    for d, _, fs in os.walk(data):
        t = dst + d[len(data):]; os.makedirs(t, mode=0o700, exist_ok=True)
        for f in fs: (os.link if '/segments' in d else shutil.copy2)(d + '/' + f, t + '/' + f)
total = os.cpu_count(); pair = open('/sys/devices/system/cpu/cpu0/topology/thread_siblings_list').read().replace('-', ',').strip().split(',')
half = int(pair[1]) if len(pair) > 1 else 0; cpus = [j // 2 + half * (j % 2) for j in range(n)] if half > 1 else list(range(n))
if n >= total: cpus = list(range(total))
S = []; logs = {}
for s in sides:
    D = os.path.abspath(f'db-{tag}{s}'); os.makedirs(D, mode=0o700, exist_ok=True) if data == '-' else clone(D); B = os.path.abspath(f'bin-{tag}{s}'); shutil.rmtree(B, ignore_errors=True); os.makedirs(B); os.symlink(os.path.realpath(binary), B + '/serened')
    k = socket.socket(); k.bind(('127.0.0.1', 0)); port = k.getsockname()[1]; k.close(); logs[s] = open(f'{out}/pair-{tag}-{limit}{s}.log', 'a')
    p = subprocess.Popen(['taskset', '-c', ','.join(map(str, cpus)), B + '/serened', D, f'--listen=postgres://127.0.0.1:{port}', f'--cpu_threads={n}'], stdout=logs[s], stderr=subprocess.STDOUT, env={**{k: v for k, v in os.environ.items() if k != 'PROBE_OUT'}, 'PROBE_SIDE': s, 'PROBE_DIAG': '/dev/stderr'}); started.append(p)
    while True:
        try: c = Conn(port); break
        except OSError: time.sleep(.1)
        if p.poll() is not None: sys.exit(s + ' died')
    c.query(f"SET GLOBAL memory_limit = '{limit}MB'"); S.append((s, p, c, D, B))
res = open(f'{out}/{tag}.txt', 'w')
def say(x): print(x, flush=True); res.write(x + '\n'); res.flush()
say(f'=== {n} threads, {limit} MB, servers in turns: {" ".join(sides)}')
for line in open(cases):
    if not line.strip(): continue
    place, q = line.rstrip('\n').split('\t')
    if time.time() > END: say('=== the time is up'); break
    if place.startswith('!'):
        for x in S: x[2].query(q)
        continue
    for x in logs.values(): x.write('## ' + place + '\n'); x.flush()
    R = {s: [] for s in sides}; t = 0
    while True:
        o = S[t % len(S):] + S[:t % len(S)]; o = o if (t // len(S)) % 2 == 0 else o[::-1]
        for s, _, c, _, _ in o:
            ms = c.query(q)
            if t > 0: R[s].append(ms)
        t += 1
        if t > least and (min(sum(v) for v in R.values()) >= SPEND or t > 25): break
    b = R[sides[0]]; say('%-46s' % place[:46] + '|'.join(' %s %.2f %.2f %.2f 0 %.4f ' % (s, st.median(R[s]), min(R[s]), max(R[s]), st.median(x / y for x, y in zip(R[s], b))) for s in sides) + '| tries %d' % len(b))
for _, p, _, D, B in S: p.kill(); p.wait(); shutil.rmtree(D, ignore_errors=True); shutil.rmtree(B, ignore_errors=True)
