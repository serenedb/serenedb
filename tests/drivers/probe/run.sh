#!/bin/bash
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
			unset WAY
			[[ ! $side =~ -way-([cm])$ ]] || export WAY=${BASH_REMATCH[1]}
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
			for _ in $(seq "$tries"); do
				times+=("$(printf '%s\n' '\timing on' "${sql[q]}" | "${client[@]}" 2>&1 | sed -n 's/^Time: \([0-9.]*\) ms.*/\1/p' | tail -n 1)")
			done
			echo "$round $q $side ${times[*]}" >>"$PROBE_OUT/tries.txt"
			echo "probe: round $round Q$q $side: ${times[*]} ms"
		done
	done
done
./stop
