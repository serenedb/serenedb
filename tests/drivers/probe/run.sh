#!/bin/bash
# run-beside.sh <rounds> <tries> <query>... -- <side>...: called like run.sh, tries and queries don't matter: a GROUP BY that needs more memory than there is, in a loop, and two clients that ask for URLs, titles and referers of one site every 20 ms, SECONDS_EACH (120) seconds per case. From the directory of ClickBench with ./start, ./stop and ./check, like run.sh.
# The side "main" runs as it is, every other side twice: as it is (5% of memory_limit stay for decoded data) and with ONCE=1 (a statement takes each byte of decoded data once). One line of JSON per run in $PROBE_OUT/beside.txt
root=${PROBE_SUDO-sudo -n}
rounds=$1
while [[ $1 != -- ]]; do shift; done
shift
sides=("$@")
cat >"$PROBE_OUT/beside.py" <<'PY'
import json, os, socket, statistics as S, sys, threading, time
def pkt(t, b): return t + (len(b) + 4).to_bytes(4, 'big') + b
class C:
    def __init__(s, port):
        s.c = socket.create_connection(('127.0.0.1', port), timeout=900); b = (196608).to_bytes(4, 'big') + b'user\0postgres\0database\0postgres\0\0'
        s.c.sendall((len(b) + 4).to_bytes(4, 'big') + b); s.f = s.c.makefile('rb'); s.wait()
    def wait(s):
        rows, err = [], None
        while True:
            h = s.f.read(5); b = s.f.read(int.from_bytes(h[1:], 'big') - 4)
            if h[:1] == b'E': err = b.replace(b'\0', b' ')[:200].decode()
            if h[:1] == b'D':
                n, p, r = int.from_bytes(b[:2], 'big'), 2, []
                for _ in range(n): l = int.from_bytes(b[p:p + 4], 'big', signed=True); p += 4; r.append(None if l < 0 else b[p:p + l].decode()); p += max(l, 0)
                rows.append(r)
            if h[:1] == b'Z': return err or rows
    def q(s, x): s.c.sendall(pkt(b'Q', x.encode() + b'\0')); return s.wait()
port, pid, side, seconds, size = int(sys.argv[1]), sys.argv[2], sys.argv[3], float(sys.argv[4]), sys.argv[5]
small_machine = int(next(l.split()[1] for l in open('/proc/meminfo') if l.startswith('MemTotal'))) < 6000000
heavy, kind = size.split()
part = {'little': 'UserID % 4 = 0', 'much': 'UserID % 2 = 0'}[heavy] if small_machine or os.environ.get('SMALL') else {'little': 'UserID % 2 = 0', 'much': 'true'}[heavy]
A = f"SELECT count(*), max(c) FROM (SELECT UserID, URL, count(*) AS c FROM hits WHERE {part} GROUP BY UserID, URL) x"
t = lambda c: f"SELECT {', '.join(f'max({x})' for x in c.split())} FROM hits WHERE CounterID = 62"
qs = {'url': [t('URL'), t('Title')], 'fill': [t('URL'), t('Title Referer')]}[kind]
PAUSE = 0.02
def written(): return next(int(l.split()[1]) for l in open(f'/proc/{pid}/io') if l.startswith('write_bytes')) / 1e6
def cpu(): f = open(f'/proc/{pid}/stat').read().rsplit(')', 1)[1].split(); return (int(f[11]) + int(f[12])) / 100
def loop(q, until, times):
    c = C(port)
    while time.perf_counter() < until:
        z = time.perf_counter(); r = c.q(q); z = (time.perf_counter() - z) * 1e3
        if isinstance(r, str): times.append(None); time.sleep(.1)
        else: times.append(z)
        if q != A: time.sleep(PAUSE)
def all_(jobs): X = [threading.Thread(target=loop, args=j) for j in jobs]; [x.start() for x in X]; [x.join() for x in X]
w = C(port)
for _ in range(3): [w.q(q) for q in qs]
alone = [[] for _ in qs]; e = time.perf_counter() + 10; all_([(q, e, a) for q, a in zip(qs, alone)])
before = int(w.q("SELECT memory_usage_bytes FROM sdb_memory() WHERE tag = 'OBJECT_CACHE'")[0][0]) / 1e6; M, on = [], [1]
def look():
    while on: M.append(int(w.q("SELECT memory_usage_bytes FROM sdb_memory() WHERE tag = 'OBJECT_CACHE'")[0][0]) / 1e6); time.sleep(.2)
g = threading.Thread(target=look); g.start(); w0, c0, z = written(), cpu(), time.perf_counter(); heavy, beside = [], [[] for _ in qs]; e = z + seconds
all_([(A, e, heavy)] + [(q, e, b) for q, b in zip(qs, beside)]); z = time.perf_counter() - z; on.clear(); g.join()
good = lambda l: [x for x in l if x is not None]; h = good(heavy); n = max(len(h), 1); med = lambda l: S.median(good(l)) if good(l) else 0
print(json.dumps(dict(side=side, size=size, minutes=z / 60, A=len(h), A_ms=med(heavy), small=[len(good(l)) for l in beside], alone_ms=[med(l) for l in alone], beside_ms=[med(l) for l in beside], p95_ms=[sorted(good(l))[int(.95 * len(good(l)))] if good(l) else 0 for l in beside], written_per_A=(written() - w0) / n, put_per_A=0, before=before, A_all=[round(x) for x in h], cache=S.median(M), cache_low=min(M), cpu_s=cpu() - c0, errors=sum(x is None for l in (heavy, *beside) for x in l), error='')))
PY
for round in $(seq "$rounds"); do
	for size in "little url" "much url" "much fill"; do
		for side in "${sides[@]}"; do
			ways=(5% once)
			[[ $side != main ]] || ways=(main)
			for way in "${ways[@]}"; do
				./stop
				while ./check >/dev/null 2>&1; do sleep 0.5; done
				sync
				[[ -z $root ]] || echo 3 | $root tee /proc/sys/vm/drop_caches >/dev/null
				cat "$PROBE_SIDES/$side/serened" >/dev/null
				if [[ $way == once ]]; then export ONCE=1; else unset ONCE; fi
				PROBE_SERVER="$PROBE_SIDES/$side/serened" ./start
				for _ in $(seq 60); do
					./check >/dev/null 2>&1 && break
					sleep 1
				done
				pid=$(pgrep -f -x ".*serened .*" | while read -r x; do [[ $(readlink "/proc/$x/exe") == *"/sides/$side/serened" || $(readlink "/proc/$x/exe") == "$(readlink -f "$PROBE_SIDES/$side/serened")" ]] && echo "$x"; done | head -n 1)
				python3 "$PROBE_OUT/beside.py" "${PROBE_PORT:-7890}" "$pid" "$way" "${SECONDS_EACH:-120}" "$size" | tee -a "$PROBE_OUT/beside.txt"
				echo "$round 0 $side 1" >>"$PROBE_OUT/tries.txt"
			done
		done
	done
done
./stop
