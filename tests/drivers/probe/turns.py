"""turns.py <out> <sides dir> <probe.sql> <rounds> <tries> <query>... -- <side>...: every round starts one fresh server a side, all up at once on
hard-linked copies of the table, and sends each try of the query to one after the other, the order rotating, a new connection for each try as psql
makes one. A round is a pair for every side: the ratio to the first side is taken round by round, the mean over the rounds is the geometric one. Per try: ms, instructions and cycles (user
code, all threads of the server), processor time, sleeps. turns.tsv has every try, turns.txt the summary, tries.txt what the other tools read."""
import ctypes, math, os, platform, re, resource, shutil, signal, socket, statistics as S, struct, subprocess, sys, time

signal.signal(signal.SIGTERM, lambda *_: sys.exit(1))
out, where, sql = sys.argv[1], sys.argv[2], [l.rstrip('\n') for l in open(sys.argv[3])]
rounds, tries = int(sys.argv[4]), int(sys.argv[5])
cut = sys.argv.index('--')
queries, sides = [int(q) for q in sys.argv[6:cut]], sys.argv[cut + 1:]
line = [x for x in open(out + '/cmdline.txt').read().split('\n') if x]
at = next(i for i, x in enumerate(line) if i and os.path.isdir(os.path.join(open(out + '/cwd.txt').read().strip(), x)))
data = os.path.realpath(os.path.join(open(out + '/cwd.txt').read().strip(), line[at]))
options = [x for i, x in enumerate(line) if i > at and not x.startswith('--listen')]
libc = ctypes.CDLL(None, use_errno=True)
CALL = 298 if platform.machine() == 'x86_64' else 241
NAMES = ('ms', 'instructions', 'cycles', 'cpu ms', 'sleeps')


class Conn:
    def __init__(s, port):
        s.c = socket.create_connection(('127.0.0.1', port), timeout=600)
        s.c.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        b = (196608).to_bytes(4, 'big') + b'user\0postgres\0database\0postgres\0\0'
        s.c.sendall((len(b) + 4).to_bytes(4, 'big') + b)
        s.f = s.c.makefile('rb', 1 << 20)
        s.wait()

    def wait(s):
        rows, error = 0, None
        while True:
            h = s.f.read(5)
            if len(h) < 5:
                raise OSError('the server closed the connection')
            b = s.f.read(int.from_bytes(h[1:], 'big') - 4)
            if h[:1] == b'E':
                error = b
            rows += h[:1] == b'D'
            if h[:1] == b'Z':
                if error:
                    raise RuntimeError(error)
                return rows

    def query(s, q):
        b = q.encode() + b'\0'
        t = time.perf_counter()
        s.c.sendall(b'Q' + (len(b) + 4).to_bytes(4, 'big') + b)
        s.wait()
        return (time.perf_counter() - t) * 1e3

    def close(s):
        s.c.sendall(b'X\0\0\0\4')
        s.f.close()
        s.c.close()


def counter(tid, config):
    a = bytearray(128)
    struct.pack_into('<IIQQQQQ', a, 0, 0, 128, config, 0, 0, 0, (1 << 5) | (1 << 6))
    fd = libc.syscall(CALL, (ctypes.c_char * 128).from_buffer(a), tid, -1, -1, 0)
    return fd if fd >= 0 else None


class Server:
    def __init__(s, side):
        s.side, s.dir, s.fds = side, f'{data}-{side}', {}
        shutil.rmtree(s.dir, ignore_errors=True)
        for d, _, files in os.walk(data):
            to = s.dir + d[len(data):]
            os.makedirs(to, mode=0o700, exist_ok=True)
            for f in files:
                (os.link if '/segments' in d else shutil.copy2)(d + '/' + f, to + '/' + f)
        for attempt in range(8):
            if s.start(options):
                return
        raise RuntimeError(open(f'{out}/server-{side}.log').read()[-2000:])

    def start(s, options):
        with socket.socket() as x:
            x.bind(('127.0.0.1', 0))
            s.port = x.getsockname()[1]
        s.p = subprocess.Popen([f'{where}/{s.side}/serened', s.dir, f'--listen=postgres://127.0.0.1:{s.port}', *options],
                               stdout=open(f'{out}/server-{s.side}.log', 'w'), stderr=subprocess.STDOUT)
        while True:
            try:
                Conn(s.port).close()
                if s.p.poll() is None:
                    return True
            except OSError:
                pass
            if s.p.poll() is not None:
                return False
            time.sleep(.05)

    def read(s):
        got = [0, 0, 0, 0]
        for t in os.listdir(f'/proc/{s.p.pid}/task'):
            if t not in s.fds:
                s.fds[t] = [counter(int(t), 1), counter(int(t), 0)]
            for i, fd in enumerate(s.fds[t]):
                got[i] += struct.unpack('<Q', os.read(fd, 8))[0] if fd is not None else math.nan
            try:
                got[2] += int(open(f'/proc/{s.p.pid}/task/{t}/schedstat').read().split()[0]) / 1e6
                got[3] += int(re.search(r'\nvoluntary_ctxt_switches:\s*(\d+)', open(f'/proc/{s.p.pid}/task/{t}/status').read())[1])
            except (OSError, TypeError, IndexError):
                pass
        return got

    def run(s, q):
        a = s.read()
        c = Conn(s.port)
        ms = c.query(q)
        c.close()
        b = s.read()
        return (ms, *(y - x for x, y in zip(a, b)))

    def stop(s):
        for fds in s.fds.values():
            for fd in fds:
                if fd is not None:
                    os.close(fd)
        s.p.terminate()
        s.p.wait()
        shutil.rmtree(s.dir, ignore_errors=True)


def table(q, got, file):
    """got[side][round][try] = the five values"""
    print(f'\nQ{q}, {len(got[sides[0]])} rounds: {sql[q][:100]}', file=file)
    groups = [(f'try {k}', [k - 1]) for k in range(2, min(tries, 4) + 1)]
    groups += [(f'tries 5 to {tries}', list(range(4, tries)))] if tries > 4 else []
    value = {'better of tries 2 and 3': lambda r: r[1] if r[1][0] <= r[2][0] else r[2]}
    for name, ks in groups:
        value[name] = lambda r, ks=ks: tuple(S.median(r[k][i] for k in ks) for i in range(5))
    for name, f in value.items():
        base = [f(r) for r in got[sides[0]]]
        print(f'  {name}: {sides[0]} ' + ', '.join(f'{n} {S.median(v[i] for v in base) / (1e6 if n in ("instructions", "cycles") else 1):.2f}' for i, n in enumerate(NAMES)), file=file)
        for side in sides[1:]:
            mine, cells = [f(r) for r in got[side]], []
            for i, n in enumerate(NAMES):
                d = [100 * math.log(y[i] / x[i]) for x, y in zip(base, mine) if x[i] > 0 and y[i] > 0]
                if len(d) > 1:
                    d.sort()
                    trim = d[len(d) // 10:len(d) - len(d) // 10]
                    cells.append(f'{n} {100 * math.exp(S.mean(trim) / 100) - 100:+5.1f}% (+-{S.stdev(trim) / len(trim) ** .5:.1f}, {sum(x > 0 for x in d)} of {len(d)} above)')
            print(f'    {side:6} ' + '  '.join(cells) + f'  middle {S.median(v[0] for v in mine):.2f} ms', file=file)
    file.flush()


hard = resource.getrlimit(resource.RLIMIT_NOFILE)[1]
resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))
print(f'turns: {os.cpu_count()} CPUs, {rounds} rounds of queries {queries} on {sides}, {tries} tries each; the table is {data}, options {options}', flush=True)
tsv, summary, plain = open(out + '/turns.tsv', 'a'), open(out + '/turns.txt', 'a'), open(out + '/tries.txt', 'a')
for q in queries:
    got = {side: [] for side in sides}
    for r in range(rounds):
        up = []
        try:
            order = sides[r % len(sides):] + sides[:r % len(sides)]
            for side in order:
                up.append(Server(side))
            here = {side: [] for side in sides}
            for k in range(tries):
                for i in range(len(up)):
                    s = up[(i + k) % len(up)]
                    v = s.run(sql[q])
                    here[s.side].append(v)
                    print(r + 1, q, s.side, k + 1, *(f'{x:.4f}' for x in v), sep='\t', file=tsv, flush=True)
            for side in sides:
                got[side].append(here[side])
                print(r + 1, q, side, *(f'{v[0]:.3f}' for v in here[side]), file=plain, flush=True)
        finally:
            for s in up:
                s.stop()
        if r == 0 or (r + 1) % 10 == 0:
            print(f'turns: Q{q} round {r + 1} ' + ' | '.join(f'{side} ' + ' '.join(f'{v[0]:.1f}' for v in here[side][:5]) for side in sides), flush=True)
    table(q, got, summary)
    table(q, got, sys.stdout)
