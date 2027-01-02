#!/bin/bash
# run-written.sh, run.sh that also writes down what every try wrote to disk (written.txt), and with 8 GB of memory ten more rounds of Q18 into more.txt: <rounds> <tries> <query>... -- <side>...: every query on a fresh server with an empty page cache, the sides in turns; the
# program of a side is $PROBE_SIDES/<side>/serened, the queries are the lines of probe.sql counted from 0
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
echo "probe: $(($(awk '/^MemTotal/ {print $2}' /proc/meminfo) / 1024)) MB of memory, $(nproc) CPUs, $rounds rounds of queries ${queries[*]} on ${sides[*]}, $tries tries each"
written() { awk '/^write_bytes/ {print $2}' "/proc/$1/io" 2>/dev/null || echo 0; }
server_pid() {
	local wanted
	wanted=$(readlink -f "$PROBE_SIDES/$1/serened")
	pgrep -f -x ".*serened .*" | while read -r x; do [[ $(readlink "/proc/$x/exe") == "$wanted" ]] && echo "$x"; done | head -n 1
}
rounds_of() {
	for round in $(seq "$1"); do
		for q in "${@:4}"; do
			for i in "${!sides[@]}"; do
				side=${sides[$(((i + round - 1) % ${#sides[@]}))]}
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
				times=() wrote=()
				server=$(server_pid "$side")
				for _ in $(seq "$2"); do
					before=$(written "$server")
					times+=("$(printf '%s\n' '\timing on' "${sql[q]}" | "${client[@]}" 2>&1 | sed -n 's/^Time: \([0-9.]*\) ms.*/\1/p' | tail -n 1)")
					wrote+=($((($(written "$server") - before) / 1000000)))
				done
				echo "$round $q $side ${times[*]}" >>"$PROBE_OUT/$3"
				echo "$round $q $side ${times[*]} | ${wrote[*]} MB written" >>"$PROBE_OUT/written.txt"
				echo "probe: round $round Q$q $side: ${times[*]} ms, ${wrote[*]} MB written"
			done
		done
	done
}
rounds_of "$rounds" "$tries" tries.txt "${queries[@]}"
memory=$(($(awk '/^MemTotal/ {print $2}' /proc/meminfo) / 1024))
if ((${FORCE_MORE:-0} || (memory > 6000 && memory < 12000))); then
	rounds_of "${MORE_ROUNDS:-10}" 5 more.txt ${MORE_QUERIES:-18}
fi
./stop
