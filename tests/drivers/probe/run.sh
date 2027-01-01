#!/bin/bash
# run-first.sh <rounds> <tries> <query>... -- main now: why the first Q16 and Q18 after statements over URLs take longer with #4970. Every round has six servers, each runs all queries one after another, every one <tries> times, as run-hot.sh does:
# after: with an empty page cache, as in run-hot.sh; warm: the same once more without emptying it, so nothing is read from disk; pause: as after, with PAUSE (30) idle seconds before query PAUSE_BEFORE (5)
# per try one line in first.jsonl: ms, minor and major faults, user and system CPU ms, MB read by the server, MB anonymous memory before it, and of the disks: MB read, ms they were busy
root=${PROBE_SUDO-sudo -n}
port=${PROBE_PORT:-7890}
mapfile -t sql <"${PROBE_SQL:-probe.sql}"
rounds=$1 tries=$2
shift 2
queries=()
while [[ $1 != -- ]]; do
	queries+=("$1")
	shift
done
printf '%s\n' "${sql[@]}" >"$PROBE_OUT/first.sql"
server_pid() {
	local wanted
	wanted=$(readlink -f "$PROBE_SIDES/$1/serened")
	pgrep -f -x ".*serened .*" | while read -r x; do [[ $(readlink "/proc/$x/exe") == "$wanted" ]] && echo "$x"; done | tail -n 1
}
fresh() {
	./stop
	while ./check >/dev/null 2>&1; do sleep 0.5; done
	sync
	[[ $2 == warm || -z $root ]] || echo 3 | $root tee /proc/sys/vm/drop_caches >/dev/null
	cat "$PROBE_SIDES/$1/serened" >/dev/null
	PROBE_SERVER="$PROBE_SIDES/$1/serened" ./start
	for _ in $(seq 60); do
		./check >/dev/null 2>&1 && break
		sleep 1
	done
}
cat >"$PROBE_OUT/first.py" <<'PY'
import json, os, re, socket, sys, time
def pkt(t, b): return t + (len(b) + 4).to_bytes(4, 'big') + b
class C:
    def __init__(s, port):
        s.c = socket.create_connection(('127.0.0.1', port), timeout=900); b = (196608).to_bytes(4, 'big') + b'user\0postgres\0database\0postgres\0\0'
        s.c.sendall((len(b) + 4).to_bytes(4, 'big') + b); s.f = s.c.makefile('rb'); s.wait()
    def wait(s):
        err = None
        while True:
            h = s.f.read(5); b = s.f.read(int.from_bytes(h[1:], 'big') - 4)
            if h[:1] == b'E': err = b.replace(b'\0', b' ')[:200].decode()
            if h[:1] == b'Z': return err
    def q(s, x): s.c.sendall(pkt(b'Q', x.encode() + b'\0')); return s.wait()
port, pid, side, kind, number, tries, out, sql = int(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4], int(sys.argv[5]), int(sys.argv[6]), sys.argv[7], open(sys.argv[8]).read().split('\n')
def look():
    f = open(f'/proc/{pid}/stat').read().rsplit(')', 1)[1].split(); m = {l.split(':')[0]: int(l.split()[1]) / 1e3 for l in open(f'/proc/{pid}/status') if l.startswith('Rss')}
    d = [l.split() for l in open('/proc/diskstats') if re.fullmatch(r'nvme\d+n\d+|xvd[a-z]+|sd[a-z]+', l.split()[2])]
    return dict(minor=int(f[7]), major=int(f[9]), user=int(f[11]) * 10, system=int(f[12]) * 10, read=next(int(l.split()[1]) for l in open(f'/proc/{pid}/io') if l.startswith('read_bytes')) / 1e6, disk=sum(int(x[5]) for x in d) * 512 / 1e6, requests=sum(int(x[3]) for x in d), busy=sum(int(x[12]) for x in d)), m
c = C(port); L = open(out, 'a'); T = open(os.path.join(os.path.dirname(out), 'tries.txt'), 'a')
queries = [int(x) for x in sys.argv[9:]]; before = int(os.environ.get('PAUSE_BEFORE', 5))
for _ in range(3): assert not c.q(sql[queries[0]])
for q in queries:
    if kind == 'pause' and q == before: time.sleep(float(os.environ.get('PAUSE', 30)))
    ms = []
    for t in range(tries):
        a, m = look(); z = time.perf_counter(); e = c.q(sql[q]); z = (time.perf_counter() - z) * 1e3; b, _ = look(); assert not e, e; ms.append(f'{z:.3f}')
        print(json.dumps(dict(round=number, side=side, kind=kind, q=q, t=t + 1, ms=round(z, 1), anon=round(m['RssAnon']), **{k: round(b[k] - a[k], 1) for k in a})), file=L, flush=True)
    if kind == 'after': print(number, q, side, *ms, file=T, flush=True)
PY
echo "probe: $(($(awk '/^MemTotal/ {print $2}' /proc/meminfo) / 1024)) MB of memory, $(nproc) CPUs, $rounds rounds of queries ${queries[*]}, $tries tries each, after | warm | pause"
for round in $(seq "$rounds"); do
	sides=(main now)
	((round % 2)) || sides=(now main)
	for kinds in "after warm" "pause"; do
		for side in "${sides[@]}"; do
			for kind in $kinds; do
				fresh "$side" "$kind"
				python3 "$PROBE_OUT/first.py" "$port" "$(server_pid "$side")" "$side" "$kind" "$round" "$tries" "$PROBE_OUT/first.jsonl" "$PROBE_OUT/first.sql" "${queries[@]}"
				echo "probe: round $round $side $kind: $(grep "\"round\": $round, \"side\": \"$side\", \"kind\": \"$kind\", \"q\": 18, \"t\": 1," "$PROBE_OUT/first.jsonl" | tail -n 1)"
			done
		done
	done
done
./stop
