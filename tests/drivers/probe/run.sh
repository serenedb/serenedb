#!/bin/bash
# run-forms.sh <rounds> <tries> <query>... -- main now: what decides about #5172, main | once | stamp, in turns. "now" is one program for the last two: ONCE=1 in its environment lets a statement take each byte of decoded data once, without it a statement takes what no newer one has read.
# 1. the queries, each alone on a fresh server with an empty page cache, like run.sh, into tries.txt
# 2. a short statement that just doesn't fit (540 MB, every twentieth user), alone, twelve times, after two small ones have filled the cache, into short.txt
# 3. a big GROUP BY in a loop beside two clients that ask for texts of one site every 20 ms, three cases, and two big ones at once, SECONDS_EACH (90) seconds each, into beside.txt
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
ways=(main once stamp)
mkdir -p "$PROBE_SIDES/once"
printf '#!/bin/bash\nONCE=1 exec "%s" "$@"\n' "$PROBE_SIDES/now/serened" >"$PROBE_SIDES/once/serened"
chmod +x "$PROBE_SIDES/once/serened"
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
	[[ $1 != once ]] || server=$PROBE_SIDES/once/serened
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
cat >"$PROBE_OUT/forms.py" <<'PY'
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
what, port, pid, way, out = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4], sys.argv[5]
G = "SELECT count(*), max(c) FROM (SELECT UserID, URL, count(*) AS c FROM hits WHERE {} GROUP BY UserID, URL) x"
T = lambda c: f"SELECT {', '.join(f'max({x})' for x in c.split())} FROM hits WHERE CounterID = 62"
def written(): return next(int(l.split()[1]) for l in open(f'/proc/{pid}/io') if l.startswith('write_bytes')) / 1e6
def cpu(): f = open(f'/proc/{pid}/stat').read().rsplit(')', 1)[1].split(); return (int(f[11]) + int(f[12])) / 100
def timed(c, q): z = time.perf_counter(); r = c.q(q); z = (time.perf_counter() - z) * 1e3; return None if isinstance(r, str) else z
w = C(port); cached = lambda: int(w.q("SELECT memory_usage_bytes FROM sdb_memory() WHERE tag = 'OBJECT_CACHE'")[0][0]) / 1e6
med = lambda l: S.median([x for x in l if x is not None] or [0])
if what == 'short':
    for q in ("SET GLOBAL memory_limit = '540MB'", "SET GLOBAL sdb_object_cache_size = 68000000"): w.q(q)
    A, small, runs = G.format('UserID % 20 = 0'), [T('URL'), T('Title')], []
    for _ in range(int(os.environ.get('SHORT_RUNS', 13))):
        for q in small * 3: w.q(q)
        b, io, used = cached(), written(), cpu(); ms = timed(w, A); io, used, after = written() - io, cpu() - used, cached(); runs.append((ms, used * 1e3, io, b, after, sum(timed(w, q) or 0 for q in small), sum(timed(w, q) or 0 for q in small)))
    runs = runs[1:]; print(json.dumps(dict(side=way, ms=med([r[0] for r in runs]), cpu_ms=med([r[1] for r in runs]), written=med([r[2] for r in runs]), cache_before=med([r[3] for r in runs]), cache_after=med([r[4] for r in runs]), small_right_after_ms=med([r[5] for r in runs]), small_again_ms=med([r[6] for r in runs]), failed=sum(r[0] is None for r in runs), all=[round(r[0] or 0) for r in runs])), file=open(out, 'a'), flush=True)
    sys.exit()
size, seconds = sys.argv[6], float(sys.argv[7]); heavy, kind = size.split(); many = 2 if heavy == 'two' else 1
small_machine = int(next(l.split()[1] for l in open('/proc/meminfo') if l.startswith('MemTotal'))) < 6000000 or bool(os.environ.get('SMALL'))
A = G.format({'little': 'UserID % 4 = 0', 'much': 'UserID % 2 = 0'}[heavy.replace('two', 'little')] if small_machine else {'little': 'UserID % 2 = 0', 'much': 'true'}[heavy.replace('two', 'little')])
qs = {'url': [T('URL'), T('Title')], 'fill': [T('URL'), T('Title Referer')]}[kind]
def loop(q, until, times, pause):
    c = C(port)
    while time.perf_counter() < until: times.append(timed(c, q)); time.sleep(pause)
def all_(jobs): X = [threading.Thread(target=loop, args=j) for j in jobs]; [x.start() for x in X]; [x.join() for x in X]
for _ in range(3): [w.q(q) for q in qs]
alone = [[] for _ in qs]; e = time.perf_counter() + 8; all_([(q, e, a, .02) for q, a in zip(qs, alone)]); before = cached(); M, on = [], [1]
def look():
    while on: M.append(cached()); time.sleep(.2)
g = threading.Thread(target=look); g.start(); w0, c0, z = written(), cpu(), time.perf_counter(); big, beside = [], [[] for _ in qs]; e = z + seconds
all_([(A, e, big, 0)] * many + [(q, e, b, .02) for q, b in zip(qs, beside)]); z = time.perf_counter() - z; on.clear(); g.join(); good = [x for x in big if x is not None]; n = max(len(good), 1); p95 = lambda l: (lambda s: s[int(.95 * len(s))] if s else 0)(sorted(x for x in l if x is not None))
print(json.dumps(dict(side=way, size=size, minutes=z / 60, A=len(good), A_ms=med(big), A_all=[round(x) for x in good], small=[len([x for x in l if x is not None]) for l in beside], alone_ms=[med(l) for l in alone], beside_ms=[med(l) for l in beside], p95_ms=[p95(l) for l in beside], written_per_A=(written() - w0) / n, put_per_A=0, before=before, cache=S.median(M), cache_low=min(M), cpu_s=cpu() - c0, errors=sum(x is None for l in (big, *beside) for x in l), error='')), file=open(out, 'a'), flush=True)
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
for round in $(seq "${SHORT_ROUNDS:-3}"); do
	for i in "${!ways[@]}"; do
		way=${ways[$(((i + round - 1) % ${#ways[@]}))]}
		fresh "$way"
		python3 "$PROBE_OUT/forms.py" short "$port" "$(server_pid "$way")" "$way" "$PROBE_OUT/short.txt"
		echo "probe: short, round $round $way: $(tail -n 1 "$PROBE_OUT/short.txt")"
	done
done
cases=("little url" "much url" "much fill" "two url")
for round in $(seq "${BESIDE_ROUNDS:-2}"); do
	for k in "${!cases[@]}"; do
		for i in "${!ways[@]}"; do
			way=${ways[$(((i + k + round - 1) % ${#ways[@]}))]}
			fresh "$way"
			python3 "$PROBE_OUT/forms.py" beside "$port" "$(server_pid "$way")" "$way" "$PROBE_OUT/beside.txt" "${cases[k]}" "${SECONDS_EACH:-90}"
			echo "probe: beside, round $round ${cases[k]} $way: $(tail -n 1 "$PROBE_OUT/beside.txt" | cut -c1-300)"
		done
	done
done
./stop
