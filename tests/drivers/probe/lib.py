import atexit, os, shutil, signal, socket, statistics as S, subprocess, sys, time
LIVE = []; atexit.register(lambda: [x.stop() for x in LIVE if x.p.poll() is None]); signal.signal(signal.SIGTERM, lambda *a: sys.exit(1))
HERE = os.path.dirname(os.path.abspath(__file__)); BASE = os.path.join(HERE, '..', 'data', 'base4'); HZ = os.sysconf('SC_CLK_TCK')
def packet(t, b): return t + (len(b) + 4).to_bytes(4, 'big') + b
class Conn:
    def __init__(s, port, timeout=600):
        s.c = socket.create_connection(('127.0.0.1', port), timeout=timeout); s.c.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        b = (196608).to_bytes(4, 'big') + b'user\0postgres\0database\0postgres\0\0'; s.c.sendall((len(b) + 4).to_bytes(4, 'big') + b); s.f = s.c.makefile('rb', 1 << 20); s.wait()
    def wait(s):
        err = None; rows = []
        while True:
            h = s.f.read(5)
            if len(h) < 5: raise OSError('closed')
            b = s.f.read(int.from_bytes(h[1:], 'big') - 4)
            if h[:1] == b'E': err = b.replace(b'\0', b' ').decode('utf8', 'replace')[:400]
            if h[:1] == b'D':
                n = int.from_bytes(b[:2], 'big'); p = 2; r = []
                for _ in range(n):
                    l = int.from_bytes(b[p:p + 4], 'big', signed=True); p += 4
                    if l < 0: r.append(None)
                    else: r.append(b[p:p + l].decode('utf8', 'replace')); p += l
                rows.append(r)
            if h[:1] == b'Z':
                if err: raise RuntimeError(err)
                return rows
    def q(s, sql): s.c.sendall(packet(b'Q', sql.encode() + b'\0')); return s.wait()
    def t(s, sql): t = time.perf_counter(); r = s.q(sql); return (time.perf_counter() - t) * 1e3, r
def cpu(pid): f = open(f'/proc/{pid}/stat').read().rsplit(')', 1)[1].split(); return (int(f[11]) + int(f[12])) * 1000 / HZ
def clone(src, dst):
    shutil.rmtree(dst, ignore_errors=True)
    for d, _, fs in os.walk(src):
        t = dst + d[len(src):]; os.makedirs(t, mode=0o700, exist_ok=True)
        for f in fs: (os.link if '/segments' in d else shutil.copy2)(d + '/' + f, t + '/' + f)
class Server:
    """a server of its own port, data clone and pid inside the memory-limited unit"""
    def __init__(s, bin, threads, env=None, data=BASE, name=None, cpus=None, args=()):
        k = socket.socket(); k.bind(('127.0.0.1', 0)); s.port = k.getsockname()[1]; k.close()
        s.name = name or os.path.basename(os.path.dirname(bin)); s.dir = f'{HERE}/run/{s.name}-{s.port}' if data or not os.path.exists(f'{HERE}/cg.sh') else f'/dev/shm/six-countfirst-{s.name}-{s.port}'
        if data: clone(os.path.realpath(data), s.dir)
        else: os.makedirs(s.dir, mode=0o700)
        e = dict(os.environ); e.update(env or {}); s.log = f'{HERE}/run/{s.name}-{s.port}.log'
        cmd = ([f'{HERE}/cg.sh', 'nice', '-n', '5'] if os.path.exists(f'{HERE}/cg.sh') else []) + (['taskset', '-c', cpus] if cpus else []) + [bin, s.dir, f'--listen=postgres://127.0.0.1:{s.port}', f'--cpu_threads={threads}', *args]
        s.p = subprocess.Popen(cmd, stdout=open(s.log, 'w'), stderr=subprocess.STDOUT, env=e, start_new_session=True)
        LIVE.append(s)
        while True:
            try: s.c = Conn(s.port); break
            except OSError: time.sleep(.05)
            if s.p.poll() is not None: raise SystemExit(f'{s.name} died: ' + open(s.log).read()[-2000:])
        s.pid = s.p.pid
        if os.path.exists(f'{HERE}/cg.sh'): s.c.q(f"SET GLOBAL memory_limit = '{os.environ.get('MEMORY', '4500MB')}'")
        if data and not os.path.exists(os.path.realpath(data) + '/no-hits'): s.c.q('ALTER TABLE hits SET (compaction_interval = 0)')
    def stop(s):
        s.p.terminate()
        try: s.p.wait(60)
        except subprocess.TimeoutExpired: s.p.kill(); s.p.wait()
        shutil.rmtree(s.dir, ignore_errors=True)
SHARED = [0]
def stat(pid, events, f):
    """perf counters of the server while f runs"""
    while True:
        p = subprocess.Popen(['perf', 'stat', '-x', ',', '-e', ','.join(events), '-p', str(pid)], stderr=subprocess.PIPE, text=True); time.sleep(.15)
        r = f(); time.sleep(.02); p.send_signal(signal.SIGINT)
        while True:
            try: e = p.communicate(timeout=2)[1]; break
            except subprocess.TimeoutExpired: p.send_signal(signal.SIGINT)
        rows = [l.split(',') for l in e.split('\n') if l.count(',') > 3]; v = [x[0] for x in rows]
        if len(v) == len(events) and all(x.replace('.', '').isdigit() for x in v):
            if min(float(x[4] or 0) for x in rows) > 95: return [float(x) for x in v], r
            SHARED[0] += 1
            if SHARED[0] % 20 == 0: print('somebody else uses the counters,', SHARED[0], 'runs repeated', file=sys.stderr, flush=True)
        time.sleep(.3)
QUERIES = {}
PLACES = os.path.join(HERE, 'places.tsv')
for l in open(PLACES if os.path.exists(PLACES) else os.path.join(HERE, '..', 'verify', 'stage-together', 'places.tsv')):
    if l.strip(): k, q = l.rstrip('\n').split('\t'); QUERIES[k.split(':')[0]] = q
