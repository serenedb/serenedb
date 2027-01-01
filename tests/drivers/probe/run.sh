#!/bin/bash
# run-ahead.sh <rounds> <tries> <query>... -- main now: GROUP BYs whose texts are read again: main | now (copies most of them) | ahead (the program of now that always refers and asks for the texts of a chunk before they are read). One server per round and side, all statements on it one after another, every one <tries> times in a row; the first statement runs three times before anything counts
root=${PROBE_SUDO-sudo -n}
mapfile -t sql <"${PROBE_SQL:-probe.sql}"
rounds=$1 tries=$2
shift 2
queries=()
while [[ $1 != -- ]]; do
	queries+=("$1")
	shift
done
mkdir -p "$PROBE_SIDES/ahead"
printf '#!/bin/bash\nALWAYS_REFER=1 ASK_AHEAD=1 exec "%s" "$@"\n' "$PROBE_SIDES/now/serened" >"$PROBE_SIDES/ahead/serened"
chmod +x "$PROBE_SIDES/ahead/serened"
sides=(main now ahead)
client=(psql -h 127.0.0.1 -p "${PROBE_PORT:-7890}" -U postgres -qAt)
measure() { printf '%s\n' '\timing on' "$1" | "${client[@]}" 2>&1 | sed -n 's/^Time: \([0-9.]*\) ms.*/\1/p' | tail -n 1; }
echo "probe: $(($(awk '/^MemTotal/ {print $2}' /proc/meminfo) / 1024)) MB of memory, $(nproc) CPUs, $rounds rounds of queries ${queries[*]} on ${sides[*]}, $tries tries each"
for round in $(seq "$rounds"); do
	for i in "${!sides[@]}"; do
		side=${sides[$(((i + round - 1) % ${#sides[@]}))]}
		program=$PROBE_SIDES/now/serened
		[[ $side != main ]] || program=$PROBE_SIDES/main/serened
		./stop
		while ./check >/dev/null 2>&1; do sleep 0.5; done
		sync
		[[ -z $root ]] || echo 3 | $root tee /proc/sys/vm/drop_caches >/dev/null
		cat "$program" >/dev/null
		PROBE_SERVER="$PROBE_SIDES/$side/serened" ./start
		for _ in $(seq 60); do
			./check >/dev/null 2>&1 && break
			sleep 1
		done
		for _ in 1 2 3; do measure "${sql[queries[0]]}" >/dev/null; done
		line="probe: round $round $side:"
		for q in "${queries[@]}"; do
			times=()
			for _ in $(seq "$tries"); do times+=("$(measure "${sql[q]}")"); done
			echo "$round $q $side ${times[*]}" >>"$PROBE_OUT/tries.txt"
			line+=" Q$q ${times[*]} |"
		done
		echo "$line"
	done
done
./stop
