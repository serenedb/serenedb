import ctypes, mmap, os, re, socket, subprocess, sys, time
F = os.path.dirname(os.path.abspath(__file__)); libc = ctypes.CDLL(None, use_errno=True)
def packet(t, b): return t + (len(b) + 4).to_bytes(4, 'big') + b
class Conn:
    def __init__(s, port):
        s.c = socket.create_connection(('127.0.0.1', port), timeout=600); b = (196608).to_bytes(4, 'big') + b'user\0postgres\0database\0postgres\0\0'
        s.c.sendall((len(b) + 4).to_bytes(4, 'big') + b); s.buf = b''; s.wait()
    def wait(s):
        err = None; rows = []
        while True:
            while len(s.buf) >= 5:
                n = int.from_bytes(s.buf[1:5], 'big')
                if len(s.buf) < 1 + n: break
                t, body, s.buf = s.buf[:1], s.buf[5:1 + n], s.buf[1 + n:]
                if t == b'E': err = body
                if t == b'D':
                    k = int.from_bytes(body[:2], 'big'); at = 2; r = []
                    for _ in range(k):
                        l = int.from_bytes(body[at:at + 4], 'big', signed=True); at += 4
                        r.append(None if l < 0 else body[at:at + l].decode()); at += max(l, 0)
                    rows.append(r)
                if t == b'Z':
                    if err: raise RuntimeError(err)
                    return rows
            d = s.c.recv(1 << 20)
            if not d: raise OSError('closed')
            s.buf += d
    def query(s, q):
        t = time.perf_counter(); s.c.sendall(packet(b'Q', q.encode() + b'\0')); r = s.wait(); return (time.perf_counter() - t) * 1e3, r
def files(d): return [os.path.join(a, f) for a, _, fs in os.walk(d) for f in fs]
def evict(paths):
    for p in paths:
        fd = os.open(p, os.O_RDONLY); os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED); os.close(fd)
def resident(path):
    n = os.path.getsize(path); fd = os.open(path, os.O_RDONLY); m = mmap.mmap(fd, n, access=mmap.ACCESS_COPY); os.close(fd)
    a = ctypes.c_char.from_buffer(m); pages = (n + 4095) // 4096; v = (ctypes.c_ubyte * pages)()
    libc.mincore(ctypes.c_void_p(ctypes.addressof(a)), ctypes.c_size_t(n), v); r = bytes(x & 1 for x in v); del a; m.close(); return r
import shutil
_ports = iter(())


def free_port():
    """a port out of a range of this process alone, so that two testers never take the same one"""
    global _ports
    while True:
        port = next(_ports, None)
        if port is None: _ports = iter(range(10240 + os.getpid() % 1100 * 20, 10240 + os.getpid() % 1100 * 20 + 20)); continue
        with socket.socket() as k:
            k.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try: k.bind(('127.0.0.1', port)); return port
            except OSError: pass


class Server:
    def __init__(s, binary, db, threads, args=(), env=None, wrap=(), mem='40G', own=False):
        s.tmp = db; s.own = own
        s.port = free_port(); s.db = db
        s.p = subprocess.Popen([*wrap, binary, db, f'--listen=postgres://127.0.0.1:{s.port}', f'--cpu_threads={threads}', *args], stdout=open(F + f'/server-{os.getpid()}.log', 'w'), stderr=subprocess.STDOUT, env={**os.environ, **(env or {})})
        while True:
            try: s.c = Conn(s.port); s.c.query('SELECT 1'); break
            except OSError: time.sleep(0.02)
            if s.p.poll() is not None: sys.exit('server died: ' + open(F + f'/server-{os.getpid()}.log').read()[-2000:])
        s.pid = s.p.pid
        if wrap:
            kids = open(f'/proc/{s.pid}/task/{s.pid}/children').read().split(); s.pid = int(kids[0]) if kids else s.pid
    def io(s): return dict((k, int(v)) for k, v in (l.split(': ') for l in open(f'/proc/{s.pid}/io').read().split('\n') if l))
    def cpu(s):
        f = open(f'/proc/{s.pid}/stat').read().rsplit(')', 1)[1].split(); return (int(f[11]) + int(f[12])) * 10
    def query(s, q): return s.c.query(q)
    def stop(s):
        os.kill(s.pid, 15); s.p.wait()
        if s.own: shutil.rmtree(s.tmp)
