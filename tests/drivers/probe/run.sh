#!/bin/bash
# run.sh <rounds> <tries> <query>... -- <side>...: like the probe's own run.sh, but a side is <name>[-off][-<threads>]: with "-off" the table has no background merges, with a number the session says SET threads.
# Every query and side starts on the table as it was loaded, the page cache dropped. All tries of a query run in one session, one right after the other. read.txt: MB that the server asked the disk for in every try
root=${PROBE_SUDO-sudo -n} port=${PROBE_PORT:-7890}
mapfile -t sql <probe.sql
rounds=$1 tries=$2
shift 2
queries=()
while [[ $1 != -- ]]; do
	queries+=("$1")
	shift
done
shift
sides=("$@") n=$#
client=(psql -h 127.0.0.1 -p "$port" -U postgres -qAt)
echo "probe: $(($(awk '/^MemTotal/ {print $2}' /proc/meminfo) / 1024)) MB of memory, $(nproc) CPUs, $rounds rounds of queries ${queries[*]} on ${sides[*]}, $tries tries each"
segments() { find "$1" -path '*/segments/*.col' | wc -l; }
fresh() {
	rm -rf db
	mkdir -p db
	(cd db.keep && find . -type d -exec mkdir -p ../db/{} \; && find . -type f -path '*/segments/*' -exec ln {} ../db/{} \; && find . -type f ! -path '*/segments/*' -exec cp -p {} ../db/{} \;)
}
./stop
while ./check >/dev/null 2>&1; do sleep 0.5; done
rm -rf db.keep
mv db db.keep
loaded=$(segments db.keep)
echo "probe: the table as loaded has $loaded segments"
for round in $(seq "$rounds"); do
	for q in "${queries[@]}"; do
		for i in $(seq 0 $((n - 1))); do
			((round % 2)) || i=$((n - 1 - i))
			side=${sides[$(((i + round - 1) % n))]}
			before=
			[[ $side =~ -([0-9]+)$ ]] && before="SET threads = ${BASH_REMATCH[1]};"
			./stop
			while ./check >/dev/null 2>&1; do sleep 0.5; done
			fresh
			before_start=$(segments db)
			sync
			[[ -z $root ]] || echo 3 | $root tee /proc/sys/vm/drop_caches >/dev/null
			cat "$PROBE_SIDES/$side/serened" >/dev/null
			PROBE_SERVER="$PROBE_SIDES/$side/serened" ./start
			for _ in $(seq 60); do
				./check >/dev/null 2>&1 && break
				sleep 1
			done
			[[ $side != *-off* ]] || "${client[@]}" -c 'ALTER TABLE hits SET (compaction_interval = 0)' >/dev/null
			[[ ! $side =~ -ct([0-9]+) ]] || "${client[@]}" -c "SET GLOBAL compaction_threads = ${BASH_REMATCH[1]}" >/dev/null
			pid=$(pgrep -n -x serened)
			{
				echo "$before"
				echo '\timing on'
				echo "\\! echo IO \$(awk '/^read_bytes/ {print \$2}' /proc/$pid/io)"
				for try in $(seq "$tries"); do
					echo "${sql[q]%;};"
					echo "\\! echo IO \$(awk '/^read_bytes/ {print \$2}' /proc/$pid/io)"
				done
			} | "${client[@]}" >"$PROBE_OUT/last.txt" 2>&1
			times=$(sed -n 's/^Time: \([0-9.]*\) ms.*/\1/p' "$PROBE_OUT/last.txt" | tail -n "$tries" | tr '\n' ' ')
			read=$(awk '/^IO/ {if (n++) printf "%.1f ", ($2 - last) / 1e6; last = $2}' "$PROBE_OUT/last.txt")
			[[ $side != *-off* ]] || "${client[@]}" -c 'ALTER TABLE hits RESET (compaction_interval)' >/dev/null
			echo "$round $q $side ${times% }" >>"$PROBE_OUT/tries.txt"
			echo "$round $q $side ${read% }" >>"$PROBE_OUT/read.txt"
			[[ $before_start == "$loaded" ]] || echo "probe: WRONG TABLE, $before_start segments instead of $loaded"
			echo "probe: round $round Q$q $side: ${times}ms | MB read ${read}"
		done
	done
done
./stop
while ./check >/dev/null 2>&1; do sleep 0.5; done
rm -rf db
mv db.keep db
