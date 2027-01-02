"""load.py <port> <file.sql>...: runs the statements of the files one after the other, each as its own query; prints what a SELECT in $ASK answers"""
import os, re, sys, time
here = os.path.dirname(os.path.abspath(__file__)); src = open(here + '/why.py').read(); import socket
exec(src[src.index('def packet('):src.index('class Server')])
class Asks(Conn):
    def wait(self):
        error, self.rows = None, []
        while True:
            head = self.file.read(5)
            if len(head) < 5: raise OSError('closed')
            body = self.file.read(int.from_bytes(head[1:], 'big') - 4)
            if head[:1] == b'D': n = int.from_bytes(body[2:6], 'big', signed=True); self.rows.append(body[6:6 + n].decode() if n >= 0 else None)
            if head[:1] == b'E': error = body.replace(b'\0', b' ')[:300]
            if head[:1] == b'Z':
                if error: raise RuntimeError(error)
                return
for i in range(300):
    try: c = Asks(int(sys.argv[1])); break
    except OSError: time.sleep(.2)
for file in sys.argv[2:]:
    for sql in re.split(r';\s*(?:\n|$)', open(file).read()):
        if sql.strip(): c.ask(sql)
if os.environ.get('SETTLE'):
    quiet, t = 0, time.time()
    while quiet < 10 and time.time() - t < 900: c.ask('SELECT count(*) FROM sdb_merges'); quiet = quiet + 1 if c.rows == ['0'] else 0; time.sleep(1)
    print(f'merges done after {time.time() - t:.0f} s')
if os.environ.get('ASK'): c.ask(os.environ['ASK']); print(*c.rows)
