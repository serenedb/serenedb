#!/bin/bash
# run-cold.sh: run.sh that also looks at the first try: what the disk did (requests, MB, and MB after every 10 ms), the server's page
# faults and CPU time, and for the measuring branch the phases of counting first (TIMELINE=1: marks in server.log)
# run.sh <rounds> <tries> <query>... -- <side>...: every query on a fresh server with an empty page cache, the sides in turns; the
# program of a side is $PROBE_SIDES/<side>/serened, the queries are the lines of probe.sql counted from 0. A side <name>-way-c always
# counts first and <name>-way-m never does (WAY of the measuring branch wip/knobs4); even rounds go through the sides backwards
root=${PROBE_SUDO-sudo -n}
mapfile -t sql <probe.sql
rounds=$1 tries=$2
shift 2
queries=()
while [[ $1 != -- ]]; do
	queries+=("$1")
	shift
done
shift
sides=("$@")
client=(psql -h 127.0.0.1 -p 7890 -U postgres -qAt)
echo "probe: $(($(awk '/^MemTotal/ {print $2}' /proc/meminfo) / 1024)) MB of memory, $(nproc) CPUs, $rounds rounds of queries ${queries[*]} on ${sides[*]}, $tries tries each"
here=$(cd "$(dirname "$0")" && pwd)
cat >disk.py <<'P'
import os, sys, time
def now():
    n = b = t = 0
    for d in os.listdir("/sys/block"):
        if d.startswith("nvme") or d.startswith("xvd") or d.startswith("sd"):
            f = open(f"/sys/block/{d}/stat").read().split()
            n += int(f[0]); b += int(f[2]) * 512; t += int(f[9])
    return n, b, t
pid = open("server.pid").read().strip()
def server():
    f = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()
    return [int(f[7]), int(f[9]), int(f[11]) * 10, int(f[12]) * 10]
first, mine, begin, series = now(), server(), time.monotonic(), []
open("disk.ready", "w").close()
while not os.path.exists("disk.stop") and time.monotonic() - begin < 20:
    series.append((time.monotonic(), now()[1]))
    time.sleep(0.002)
last, end = now(), server()
start = next((t for t, b in series if b > first[1]), begin)
ends = next((t for t, b in series if b == last[1]), series[-1][0])
steps = []
at = 0
for i in range(1, 60):
    while at + 1 < len(series) and series[at + 1][0] <= start + i * 0.01:
        at += 1
    steps.append(round((series[at][1] - first[1]) / 1e6))
    if series[at][1] == last[1]:
        break
print(f"disk {last[0] - first[0]} requests, {(last[1] - first[1]) / 1e6:.1f} MB, busy {last[2] - first[2]} ms, from the first byte to the last {(ends - start) * 1e3:.0f} ms; server {end[0] - mine[0]} small and {end[1] - mine[1]} large page faults, CPU {end[2] - mine[2]} + {end[3] - mine[3]} ms; MB after every 10 ms {steps}")
P
phases() {
	awk '/^at / {t = $2; $1 = $2 = ""; if ($3 ~ /^[0-9]+$/) $3 = ""; sub(/^ +/, ""); if ($0 == "trial starts") {if (n++) exit; s = t}
		if (!($0 in a)) a[$0] = t - s; z[$0] = t - s}
		END {if (!("freed" in a)) exit
		printf "looks %.1f, threads out %.1f, read 1 starts %.1f to %.1f, first idle %.1f, over %.1f, winners %.1f, read 2 starts %.1f, over %.1f, freed %.1f ms\n",
		a["chosen"] / 1e3, a["trial is over"] / 1e3, a["thread starts the first read"] / 1e3, z["thread starts the first read"] / 1e3, a["thread has nothing left"] / 1e3, a["first read is over"] / 1e3,
		a["winners are known"] / 1e3, a["thread starts the second read"] / 1e3, a["second read is over"] / 1e3, a["freed"] / 1e3}' server.log
}
if [[ -f $here/setup.sql && ! -e setup.done ]]; then
	PROBE_SERVER="$PROBE_SIDES/${sides[0]}/serened" ./start
	for _ in $(seq 60); do
		./check >/dev/null 2>&1 && break
		sleep 1
	done
	psql -h 127.0.0.1 -p 7890 -U postgres -v ON_ERROR_STOP=1 -q -f "$here/setup.sql" && touch setup.done && echo "probe: tables made"
	./stop
fi
for round in $(seq "$rounds"); do
	for q in "${queries[@]}"; do
		for i in "${!sides[@]}"; do
			((round % 2)) || i=$((${#sides[@]} - 1 - i))
			side=${sides[$(((i + round - 1) % ${#sides[@]}))]}
			unset WAY TIMELINE
			[[ ! $side =~ -way-([cm])$ ]] || export WAY=${BASH_REMATCH[1]} TIMELINE=1
			./stop
			while ./check >/dev/null 2>&1; do sleep 0.5; done
			sync
			[[ -z $root ]] || echo 3 | $root tee /proc/sys/vm/drop_caches >/dev/null
			cat "$PROBE_SIDES/$side/serened" >/dev/null
			PROBE_SERVER="$PROBE_SIDES/$side/serened" ./start
			for _ in $(seq 60); do
				./check >/dev/null 2>&1 && break
				sleep 1
			done
			times=()
			rm -f disk.ready disk.stop
			python3 disk.py >disk.txt 2>&1 &
			until [[ -e disk.ready ]]; do sleep 0.01; done
			for try in $(seq "$tries"); do
				times+=("$(printf '%s\n' '\timing on' "${sql[q]}" | "${client[@]}" 2>&1 | sed -n 's/^Time: \([0-9.]*\) ms.*/\1/p' | tail -n 1)")
				if ((try == 1)); then
					touch disk.stop
					wait
				fi
			done
			echo "$round $q $side ${times[*]}" >>"$PROBE_OUT/tries.txt"
			echo "probe: round $round Q$q $side: ${times[*]} ms | $(cat disk.txt) | $(phases)"
			echo "$round $q $side ${times[0]} | $(cat disk.txt) | $(phases)" >>"$PROBE_OUT/first.txt"
		done
	done
done
./stop
