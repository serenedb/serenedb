#!/bin/bash
# run-stall.sh <rounds> <tries> <query>... -- main now: looks for the big statement that stands still: two of them in loops beside two clients with small ones for 90 seconds, STALL_ROUNDS (20) rounds on main and #5172 in turns. As soon as the server has not computed for three seconds although a big statement is open, it writes down what every thread waits for, in our code and in the kernel, and the disk and the dirty pages of every second
# First the queries, each alone on a fresh server, into tries.txt, because the rest of the harness wants that file. Then the rounds, into stall.jsonl
# From the directory of ClickBench with ./start, ./stop and ./check, like run.sh.
root=${PROBE_SUDO-sudo -n}
port=${PROBE_PORT:-7890}
mapfile -t sql <probe.sql
rounds=$1 tries=$2
shift 2
queries=()
while [[ $1 != -- ]]; do
	queries+=("$1")
	shift
done
ways=(main now)
program() {
	case $1 in
	main) echo "$PROBE_SIDES/main/serened" ;;
	*) echo "$PROBE_SIDES/now/serened" ;;
	esac
}
fresh() {
	./stop
	while ./check >/dev/null 2>&1; do sleep 0.5; done
	sync
	[[ -z $root ]] || echo 3 | $root tee /proc/sys/vm/drop_caches >/dev/null
	cat "$(program "$1")" >/dev/null
	local server
	server=$(program "$1")
	PROBE_SERVER=$server ./start
	for _ in $(seq 60); do
		./check >/dev/null 2>&1 && break
		sleep 1
	done
}
server_pid() {
	local wanted
	wanted=$(readlink -f "$(program "$1")")
	pgrep -f -x ".*serened .*" | while read -r x; do [[ $(readlink "/proc/$x/exe") == "$wanted" ]] && echo "$x"; done | head -n 1
}
cat >"$PROBE_OUT/stall.py" <<'PY'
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
port, pid, way, out, seconds = int(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4], float(sys.argv[5])
import bisect, struct, subprocess
small_machine = int(next(l.split()[1] for l in open('/proc/meminfo') if l.startswith('MemTotal'))) < 6000000 or bool(os.environ.get('SMALL'))
A = "SELECT count(*), max(c) FROM (SELECT UserID, URL, count(*) AS c FROM hits WHERE UserID % {} = 0 GROUP BY UserID, URL) x".format(4 if small_machine else 2)
qs = [f"SELECT max({c}) FROM hits WHERE CounterID = 62" for c in ('URL', 'Title')]
def text(p):
    try: return open(p).read()
    except OSError: return subprocess.run(['sudo', '-n', 'cat', p], capture_output=True, text=True).stdout
def cpu(): f = text(f'/proc/{pid}/stat').rsplit(')', 1)[1].split(); return (int(f[11]) + int(f[12])) / 100
def io(): d = dict(l.split(': ') for l in text(f'/proc/{pid}/io').split('\n') if l); return round(int(d['read_bytes']) / 1e6), round(int(d['write_bytes']) / 1e6)
def mem(): d = {l.split(':')[0]: int(l.split()[1]) // 1024 for l in open('/proc/meminfo')}; return d['Dirty'], d['Writeback'], d['MemAvailable']
def disks(): return {l.split()[2]: [int(x) for x in l.split()[3:14]] for l in open('/proc/diskstats') if l.split()[2].startswith(('nvme', 'xvd')) and 'p' not in l.split()[2]}
def names():
    f = open(f'/proc/{pid}/exe', 'rb'); h = f.read(64); off, n, size = struct.unpack_from('<Q', h, 40)[0], struct.unpack_from('<H', h, 60)[0], struct.unpack_from('<H', h, 58)[0]; f.seek(off); S_ = [struct.unpack_from('<IIQQQQIIQQ', f.read(size)) for _ in range(n)]; L = []
    for s_ in S_:
        if s_[1] == 2:
            f.seek(S_[s_[6]][4]); t = f.read(S_[s_[6]][5]); f.seek(s_[4]); d = f.read(s_[5])
            for k in range(0, len(d), 24):
                nm, info, _, _, v, z = struct.unpack_from('<IBBHQQ', d, k)
                if info & 15 == 2 and v: L.append((v, t[nm:t.index(b'\0', nm)].decode()[:200]))
    L.sort(); return [x[0] for x in L], [x[1] for x in L]
N = None
def capture(w, why):
    global N
    r = w.q('SELECT tid, thread_name, frames FROM sdb_stack_trace()'); N = N or names(); T_ = []
    for t in os.listdir(f'/proc/{pid}/task'): T_.append((t, text(f'/proc/{pid}/task/{t}/stat').rsplit(')', 1)[-1].split()[:1], text(f'/proc/{pid}/task/{t}/wchan'), text(f'/proc/{pid}/task/{t}/syscall').split(' ')[0].strip(), ' < '.join(x.split('] ')[-1] for x in subprocess.run(['sudo', '-n', 'cat', f'/proc/{pid}/task/{t}/stack'], capture_output=True, text=True).stdout.split('\n')[:10])))
    say(event='state', why=why, kernel=T_, stacks=r if isinstance(r, str) else [(x[0], x[1], [N[1][max(bisect.bisect_right(N[0], int(a)) - 1, 0)] for a in x[2].strip('{}').split(',') if a]) for x in r], temp=w.q('SELECT count(*), sum(size) FROM sdb_temporary_files()'), memory=w.q('SELECT tag, memory_usage_bytes FROM sdb_memory() WHERE memory_usage_bytes > 1000000'))
def say(**k): print(json.dumps(dict(side=way, t=round(time.time(), 1), **k)), file=open(out, 'a'), flush=True)
now, done = {}, []
def loop(q, until, pause, k):
    c = C(port)
    while time.perf_counter() < until:
        if k is not None: now[k] = time.perf_counter()
        z = time.perf_counter(); r = c.q(q); z = time.perf_counter() - z
        if k is not None: now.pop(k); done.append((round(z, 2), r if isinstance(r, str) else ''))
        time.sleep(pause)
w = C(port); [w.q(q) for q in qs * 3]; e = time.perf_counter() + seconds; X = [threading.Thread(target=loop, args=(A, e, 0, k)) for k in (0, 1)] + [threading.Thread(target=loop, args=(q, e, .02, None)) for q in qs]; [x.start() for x in X]
last, ring, quiet, taken = cpu(), [], 0, 0
while any(x.is_alive() for x in X[:2]):
    time.sleep(1); c = cpu(); used, last = c - last, c; ring.append((round(time.time(), 1), round(used, 2), len(now), *io(), *mem(), disks())); ring = ring[-240:]; quiet = quiet + 1 if used < .2 and now else 0
    if os.environ.get('TRY') and len(ring) == 5: capture(w, 'a try')
    if quiet >= 3 and taken < 12 and quiet % 5 == 3: taken += 1; capture(w, f'{quiet} s without work, open for {[round(time.perf_counter() - t, 1) for t in now.values()]}')
say(event='round', big=done, longest_quiet=max((len(list(g)) for k, g in __import__('itertools').groupby(x[1] < .2 and x[2] > 0 for x in ring) if k), default=0), taken=taken, samples=ring if taken or max([d[0] for d in done] or [0]) > 2.5 * S.median([d[0] for d in done] or [1]) else [])
PY
echo "probe: $(($(awk '/^MemTotal/ {print $2}' /proc/meminfo) / 1024)) MB of memory, $(nproc) CPUs, $rounds rounds of queries ${queries[*]}, $tries tries each, then the short statement and the big ones beside small ones"
client=(psql -h 127.0.0.1 -p "$port" -U postgres -qAt)
for round in $(seq "$rounds"); do
	for q in "${queries[@]}"; do
		for i in "${!ways[@]}"; do
			way=${ways[$(((i + round - 1) % ${#ways[@]}))]}
			fresh "$way"
			times=()
			for _ in $(seq "$tries"); do
				times+=("$(printf '%s\n' '\timing on' "${sql[q]}" | "${client[@]}" 2>&1 | sed -n 's/^Time: \([0-9.]*\) ms.*/\1/p' | tail -n 1)")
			done
			echo "$round $q $way ${times[*]}" >>"$PROBE_OUT/tries.txt"
			echo "probe: round $round Q$q $way: ${times[*]} ms"
		done
	done
done
for round in $(seq "${STALL_ROUNDS:-20}"); do
	for i in "${!ways[@]}"; do
		way=${ways[$(((i + round - 1) % ${#ways[@]}))]}
		fresh "$way"
		python3 "$PROBE_OUT/stall.py" "$port" "$(server_pid "$way")" "$way" "$PROBE_OUT/stall.jsonl" "${SECONDS_EACH:-90}"
		echo "probe: two big ones, round $round $way: $(tail -n 1 "$PROBE_OUT/stall.jsonl" | cut -c1-300)"
	done
done
./stop
