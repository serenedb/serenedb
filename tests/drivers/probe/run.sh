#!/bin/bash
# run.sh <rounds> <tries> <query>... -- <side>...: every query on a fresh server with an empty page cache, the sides in turns; the
# program of a side is $PROBE_SIDES/<side>/serened, the queries are the lines of probe.sql counted from 0. Of each try it keeps the
# milliseconds and the MB that all disks of the machine read meanwhile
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
read_sectors() {
	awk '$3 ~ /^(nvme[0-9]+n[0-9]+|xvd[a-z]+|sd[a-z]+)$/ {sectors += $6} END {print sectors + 0}' /proc/diskstats
}
echo "probe: $(($(awk '/^MemTotal/ {print $2}' /proc/meminfo) / 1024)) MB of memory, $(nproc) CPUs, $rounds rounds of queries ${queries[*]} on ${sides[*]}, $tries tries each"
for round in $(seq "$rounds"); do
	for q in "${queries[@]}"; do
		for i in "${!sides[@]}"; do
			side=${sides[$(((i + round - 1) % ${#sides[@]}))]}
			./stop
			while ./check >/dev/null 2>&1; do sleep 0.5; done
			sync
			[[ -z $root ]] || echo 3 | $root tee /proc/sys/vm/drop_caches >/dev/null
			PROBE_SERVER="$PROBE_SIDES/$side/serened" ./start
			for _ in $(seq 60); do
				./check >/dev/null 2>&1 && break
				sleep 1
			done
			times=()
			reads=()
			for _ in $(seq "$tries"); do
				before=$(read_sectors)
				times+=("$(printf '%s\n' '\timing on' "${sql[q]}" | "${client[@]}" 2>&1 | sed -n 's/^Time: \([0-9.]*\) ms.*/\1/p' | tail -n 1)")
				reads+=("$((($(read_sectors) - before) * 512 / 1000000))")
			done
			echo "$round $q $side ${times[*]} ${reads[*]}" >>"$PROBE_OUT/tries.txt"
			echo "probe: round $round Q$q $side: ${times[*]} ms, ${reads[*]} MB read"
		done
	done
done
./stop
