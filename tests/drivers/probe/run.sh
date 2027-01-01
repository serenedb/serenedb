#!/bin/bash
# run-merge.sh <rounds> <tries> <query>... -- <side>...: hot times only. One program, the side "now", with other switches per variant; the variants in turns, every one on a server of its own per round.
# Beside the milliseconds (tries.txt) the most memory and the MB written per query (memory.txt: round, query, variant, MB at the peak, MB before, MB written, errors)
root=${PROBE_SUDO-sudo -n}
mapfile -t sql <probe.sql
rounds=$1 tries=$2
shift 2
queries=()
while [[ $1 != -- ]]; do
	queries+=("$1")
	shift
done
side=${*: -1}
variants=("base|S_RULE=0" "cache|S_RULE=0 S_MT=1" "open|S_RULE=0 S_OPEN=1 S_PEND=1" "cacheopen|S_RULE=0 S_MT=1 S_OPEN=1 S_PEND=1" "direct|S_RULE=0 S_ADOPT=1" "ahead|S_RULE=0 S_ADOPT=2" "all|S_RULE=0 S_MT=2 S_OPEN=1 S_PEND=1 S_ADOPT=2")
if (($(nproc) <= 2)); then
	variants=("one|S_RULE=0" "own|S_RULE=1" "open|S_RULE=1 S_OPEN=1 S_PEND=1" "small|S_RULE=1 S_TG=32768 S_OPEN=1 S_PEND=1" "all|S_RULE=1 S_MT=2 S_OPEN=1 S_PEND=1 S_ADOPT=2")
	shapes=()
	for q in "${queries[@]}"; do ((q >= 43)) && shapes+=("$q"); done
	queries=("${shapes[@]}")
fi
client=(psql -h 127.0.0.1 -p "${PROBE_PORT:-7890}" -U postgres -qAt)
of() { awk -v k="$2" '$1 == k {print int($2 / 1024)}' "/proc/$1/status" 2>/dev/null; }
written() { awk '/^write_bytes/ {print int($2 / 1e6)}' "/proc/$1/io" 2>/dev/null; }
echo "probe: $(($(awk '/^MemTotal/ {print $2}' /proc/meminfo) / 1024)) MB of memory, $(nproc) CPUs, $rounds rounds of queries ${queries[*]}, $tries tries each, variants ${variants[*]%%|*}"
for round in $(seq "$rounds"); do
	for i in "${!variants[@]}"; do
		variant=${variants[$(((i + round - 1) % ${#variants[@]}))]}
		name=${variant%%|*}
		./stop
		while ./check >/dev/null 2>&1; do sleep 0.5; done
		sync
		env ${variant#*|} PROBE_SERVER="$PROBE_SIDES/$side/serened" ./start
		for _ in $(seq 60); do
			./check >/dev/null 2>&1 && break
			sleep 1
		done
		pid=$(pgrep -f -x ".*serened .*" | while read -r x; do [[ $(readlink "/proc/$x/exe") == *"/sides/$side/serened" || $(readlink "/proc/$x/exe") == "$(readlink -f "$PROBE_SIDES/$side/serened")" ]] && echo "$x"; done | head -n 1)
		for q in "${queries[@]}"; do
			echo 5 | $root tee "/proc/$pid/clear_refs" >/dev/null 2>&1
			before=$(of "$pid" VmRSS:) wrote=$(written "$pid") errors=0 times=()
			for _ in $(seq "$tries"); do
				out=$(printf '%s\n' '\timing on' "${sql[q]}" | "${client[@]}" 2>&1)
				if grep -qE "ERROR|FATAL|server closed|could not connect|connection to server" <<<"$out"; then
					errors=$((errors + 1))
					echo "$round $q $name $(grep -m 1 -E "ERROR|FATAL|server closed|could not connect|connection to server" <<<"$out")" >>"$PROBE_OUT/errors.txt"
					times+=("failed")
				else
					times+=("$(sed -n 's/^Time: \([0-9.]*\) ms.*/\1/p' <<<"$out" | tail -n 1)")
				fi
			done
			peak=$(of "$pid" VmHWM:) now=$(written "$pid")
			echo "$round $q $name ${times[*]}" >>"$PROBE_OUT/tries.txt"
			echo "$round $q $name ${peak:-0} ${before:-0} $((${now:-0} - ${wrote:-0})) $errors" >>"$PROBE_OUT/memory.txt"
		done
		echo "probe: round $round $name done, $(date +%T)"
	done
done
./stop
[[ ! -s $PROBE_OUT/errors.txt ]] || { echo "errors:" && sort "$PROBE_OUT/errors.txt" | uniq -c | head -n 40; }
