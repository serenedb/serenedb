#!/bin/bash
# run-peak.sh, run-swapped.sh that also writes down the largest resident memory of the server in every try (VmHWM, set back before each) and the largest anonymous part of it (looked at five times a second). run-swapped.sh: run-written.sh without the ten more rounds of Q18: run.sh that also writes down what every try wrote to disk and what the machine swapped meanwhile (written.txt): <rounds> <tries> <query>... -- <side>...: every query on a fresh server with an empty page cache, the sides in turns; the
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
swapped() { awk '/^pswpin|^pswpout/ {n += $2} END {print n * 4096}' /proc/vmstat; } # bytes moved to swap or back by the whole machine
written() { awk '/^write_bytes/ {print $2}' "/proc/$1/io" 2>/dev/null || echo 0; }
server_pid() {
	local wanted
	wanted=$(readlink -f "$PROBE_SIDES/$1/serened")
	pgrep -f -x ".*serened .*" | while read -r x; do [[ $(readlink "/proc/$x/exe") == "$wanted" ]] && echo "$x"; done | head -n 1
}
watch_memory() { # the largest anonymous memory of a server until the file is gone
	local most=0 key value rest
	while [[ -e $PROBE_OUT/.watch ]]; do
		while read -r key value rest; do [[ $key == RssAnon: ]] && ((value > most)) && most=$value; done 2>/dev/null <"/proc/$1/status"
		sleep 0.2
	done
	echo $((most / 1000)) >"$PROBE_OUT/.anon"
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
				times=() wrote=() swap=() peak=() anon=()
				server=$(server_pid "$side")
				for _ in $(seq "$2"); do
					before=$(written "$server") swap_before=$(swapped)
					echo 5 >"/proc/$server/clear_refs" 2>/dev/null
					: >"$PROBE_OUT/.watch"
					watch_memory "$server" &
					watcher=$!
					times+=("$(printf '%s\n' '\timing on' "${sql[q]}" | "${client[@]}" 2>&1 | sed -n 's/^Time: \([0-9.]*\) ms.*/\1/p' | tail -n 1)")
					rm -f "$PROBE_OUT/.watch"
					wait "$watcher"
					anon+=("$(cat "$PROBE_OUT/.anon")")
					peak+=($(($(awk '/^VmHWM/ {print $2}' "/proc/$server/status" 2>/dev/null || echo 0) / 1000)))
					wrote+=($((($(written "$server") - before) / 1000000)))
					swap+=($((($(swapped) - swap_before) / 1000000)))
				done
				echo "$round $q $side ${times[*]}" >>"$PROBE_OUT/$3"
				echo "$round $q $side ${times[*]} | ${wrote[*]} MB written | ${swap[*]} MB swapped | ${peak[*]} MB resident | ${anon[*]} MB anonymous" >>"$PROBE_OUT/written.txt"
				echo "probe: round $round Q$q $side: ${times[*]} ms, ${wrote[*]} MB written, ${swap[*]} MB swapped, ${peak[*]} MB resident, ${anon[*]} MB anonymous"
			done
		done
	done
}
rounds_of "$rounds" "$tries" tries.txt "${queries[@]}"
./stop
