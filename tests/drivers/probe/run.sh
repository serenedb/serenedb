#!/bin/bash
# run-mem.sh <rounds> <tries> <query>... -- <side>...: like run.sh (every query on a fresh server with an empty page cache, the sides in turns; every second round goes backwards, so that each side follows each other one equally often), and beside the milliseconds
# the most memory the server had resident, the MB it wrote to disk meanwhile and the errors, one line per server in $PROBE_OUT/memory.txt: round, query, side, MB at the peak, MB before the query, MB written, errors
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
client=(psql -h 127.0.0.1 -p "${PROBE_PORT:-7890}" -U postgres -qAt)
of() { awk -v k="$2" '$1 == k {print int($2 / 1024)}' "/proc/$1/status" 2>/dev/null; }
written() { awk '/^write_bytes/ {print int($2 / 1e6)}' "/proc/$1/io" 2>/dev/null; }
echo "probe: $(($(awk '/^MemTotal/ {print $2}' /proc/meminfo) / 1024)) MB of memory, $(nproc) CPUs, $rounds rounds of queries ${queries[*]} on ${sides[*]}, $tries tries each"
for round in $(seq "$rounds"); do
	for q in "${queries[@]}"; do
		for i in "${!sides[@]}"; do
			place=$((round % 2 ? i : ${#sides[@]} - 1 - i))
			side=${sides[$(((place + (round - 1) / 2) % ${#sides[@]}))]}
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
			pid=$(pgrep -f -x ".*serened .*" | while read -r x; do [[ $(readlink "/proc/$x/exe") == *"/sides/$side/serened" || $(readlink "/proc/$x/exe") == "$(readlink -f "$PROBE_SIDES/$side/serened")" ]] && echo "$x"; done | head -n 1)
			before=$(of "$pid" VmHWM:) wrote=$(written "$pid") errors=0 times=()
			for _ in $(seq "$tries"); do
				out=$(printf '%s\n' '\timing on' "${sql[q]}" | "${client[@]}" 2>&1)
				if grep -qE "ERROR|FATAL|server closed|could not connect|connection to server" <<<"$out"; then
					errors=$((errors + 1))
					echo "$round $q $side $(grep -m 1 -E "ERROR|FATAL|server closed|could not connect|connection to server" <<<"$out")" >>"$PROBE_OUT/errors.txt"
					times+=("failed")
				else
					times+=("$(sed -n 's/^Time: \([0-9.]*\) ms.*/\1/p' <<<"$out" | tail -n 1)")
				fi
			done
			peak=$(of "$pid" VmHWM:) now=$(written "$pid")
			echo "$round $q $side ${times[*]}" >>"$PROBE_OUT/tries.txt"
			echo "$round $q $side ${peak:-0} ${before:-0} $((${now:-0} - ${wrote:-0})) $errors" >>"$PROBE_OUT/memory.txt"
			echo "probe: round $round Q$q $side: ${times[*]} ms, ${peak:-?} MB, $((${now:-0} - ${wrote:-0})) MB written, $errors errors"
		done
	done
done
./stop
[[ ! -s $PROBE_OUT/errors.txt ]] || { echo "errors:" && sort "$PROBE_OUT/errors.txt" | uniq -c | head -n 40; }
