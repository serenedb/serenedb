#!/bin/bash
# run.sh <rounds> <tries> <query>... -- <side>...: every query on a fresh server with an empty page cache, the sides in turns; the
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
# the last build once more with each cure for needless reads switched on, and with two and all three of them
sides+=("${sides[-1]}@wait" "${sides[-1]}@first" "${sides[-1]}@warm")
# minor faults, user and system time in 10 ms, voluntary and other context switches of all threads, anonymous memory in MB
counters() {
	local stat
	stat=$(<"/proc/$1/stat")
	# shellcheck disable=SC2086
	set -- "$1" ${stat##*) }
	echo "$9 ${13} ${14} $(cat /proc/"$1"/task/*/status 2>/dev/null | awk '/^voluntary/ {v += $2} /^nonvoluntary/ {n += $2} END {print v, n}') $(awk '/^RssAnon/ {print int($2 / 1024)}' "/proc/$1/status")"
}
# major faults and bytes read from the disk
disk() {
	local stat
	stat=$(<"/proc/$1/stat")
	# shellcheck disable=SC2086
	set -- "$1" ${stat##*) }
	echo "${11} $(awk '/^read_bytes/ {print $2}' "/proc/$1/io" 2>/dev/null)"
}
client=(psql -h 127.0.0.1 -p 7890 -U postgres -qAt)
echo "probe: $(($(awk '/^MemTotal/ {print $2}' /proc/meminfo) / 1024)) MB of memory, $(nproc) CPUs, $rounds rounds of queries ${queries[*]} on ${sides[*]}, $tries tries each"
for round in $(seq "$rounds"); do
	for q in "${queries[@]}"; do
		for i in "${!sides[@]}"; do
			side=${sides[$(((i + round - 1) % ${#sides[@]}))]}
			./stop
			while ./check >/dev/null 2>&1; do sleep 0.5; done
			sync
			[[ -z $root ]] || echo 3 | $root tee /proc/sys/vm/drop_caches >/dev/null
			cat "$PROBE_SIDES/${side%@*}/serened" >/dev/null
			conf=()
			case $side in
			*@wait) conf=(SDB_ASKWAIT=1) ;;
			*@warm) conf=(SDB_WARM=1) ;;
			*@first) conf=(SDB_ASKWAIT=2) ;;
			esac
			[[ $side == main ]] || conf+=(SDB_COLDLOG=1)
			conf+=("PROBE_LOG=$PROBE_OUT/server-$q-$round-$side.log")
			env "${conf[@]}" PROBE_SERVER="$PROBE_SIDES/${side%@*}/serened" ./start
			for _ in $(seq 60); do
				./check >/dev/null 2>&1 && break
				sleep 1
			done
			times=()
			pid=$(pgrep -f -x ".*serened .*" | while read -r x; do [[ $(readlink "/proc/$x/exe") == *"/sides/${side%@*}/serened" ]] && echo "$x"; done | head -n 1)
			[[ $side != *@nocache ]] || echo "SET GLOBAL sdb_object_cache_size = 1" | "${client[@]}"
			samples=$PROBE_OUT/samples-$q-$round-$side.txt
			python3 "$(dirname "$0")/sampler.py" "$pid" "$samples" &
			sampler=$!
			sleep 0.5
			for t in $(seq "$tries"); do
				[[ $side != *@pause || $t != 2 ]] || sleep 2
				before=$(counters "$pid")
				disk=$(disk "$pid")
				from=$(date +%s%N)
				times+=("$(printf '%s\n' '\timing on' "${sql[q]}" | "${client[@]}" 2>&1 | sed -n 's/^Time: \([0-9.]*\) ms.*/\1/p' | tail -n 1)")
				echo "$round $q $side $t ${times[-1]} $from $(date +%s%N)" >>"$PROBE_OUT/windows.txt"
				echo "$round $q $side $t ${times[-1]} $disk $(disk "$pid")" >>"$PROBE_OUT/disk.txt"
				echo "$round $q $side $t ${times[-1]} $before $(counters "$pid")" >>"$PROBE_OUT/diag.txt"
			done
			kill "$sampler" 2>/dev/null
			wait "$sampler" 2>/dev/null
			gzip -f "$samples"
			echo "$round $q $side ${times[*]}" >>"$PROBE_OUT/tries.txt"
			echo "probe: round $round Q$q $side: ${times[*]} ms"
		done
	done
done
./stop
