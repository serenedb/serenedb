#!/bin/bash
# run.sh <rounds> <passes> <sessions> <query>... -- <side>...: several sessions at once on a fresh server with an empty page cache, the
# sides in turns. "same": every session runs the first query, "mixed": every session runs all queries, each beginning with another one.
# Of each pass it keeps the milliseconds of every statement and the MB that all disks of the machine read meanwhile
root=${PROBE_SUDO-sudo -n}
mapfile -t sql <probe.sql
rounds=$1 passes=$2 sessions=$3
shift 3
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
echo "probe: $(($(awk '/^MemTotal/ {print $2}' /proc/meminfo) / 1024)) MB of memory, $(nproc) CPUs, $rounds rounds of $sessions sessions with queries ${queries[*]} on ${sides[*]}, $passes passes each"
for round in $(seq "$rounds"); do
	for mode in same mixed; do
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
			for pass in $(seq "$passes"); do
				before=$(read_sectors)
				rm -f session.*.out
				for session in $(seq "$sessions"); do
					{
						echo '\timing on'
						if [[ $mode == same ]]; then
							echo "${sql[queries[0]]}"
						else
							for k in "${!queries[@]}"; do
								echo "${sql[queries[(k + session) % ${#queries[@]}]]}"
							done
						fi
					} | "${client[@]}" >"session.$session.out" 2>&1 &
				done
				wait
				times=$(sed -n 's/^Time: \([0-9.]*\) ms.*/\1/p' session.*.out | paste -sd' ')
				megabytes=$((($(read_sectors) - before) * 512 / 1000000))
				echo "$round $mode $side $pass $megabytes $times" >>"$PROBE_OUT/tries.txt"
				echo "probe: round $round $mode $side, pass $pass: $times ms, $megabytes MB read"
			done
		done
	done
done
./stop
