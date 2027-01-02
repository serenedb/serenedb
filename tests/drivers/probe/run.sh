#!/bin/bash
# run.sh <rounds> <tries> <query>... -- <side>...: like the probe's own run.sh, but a side is <name>[-off][-ct<n>][-<threads>]: with "-off" the table has no background merges, with "-ct4" each merge runs on at most 4 threads (compaction_threads), with a number the session says SET threads.
# Even rounds go through the sides backwards, so no side always follows the same other one. After the first and the last try it notes the table's segments and the background merges that are running, and for every try the seconds since the server answered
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
now() { echo $((($(date +%s%N) - began) / 1000000)); }
note() { echo "$(ls db/segments/*.col 2>/dev/null | wc -l) segments, $("${client[@]}" -c "SELECT count(*) || ' merges of ' || coalesce(sum(input_docs), 0)::BIGINT / 1000000 || 'M rows' FROM sdb_merges WHERE state = 'running' AND origin = 'background'" 2>&1 | tail -n 1)"; }
echo "probe: $(($(awk '/^MemTotal/ {print $2}' /proc/meminfo) / 1024)) MB of memory, $(nproc) CPUs, $rounds rounds of queries ${queries[*]} on ${sides[*]}, $tries tries each"
merges=${PROBE_MERGES:-0}
if [[ $merges != 0 && ! -s $PROBE_OUT/merges.txt ]]; then
	for round in $(seq "$merges"); do
		for i in $(seq 0 $((n - 1))); do
			((round % 2)) || i=$((n - 1 - i))
			side=${sides[i]}
			[[ $side != *-off* ]] || continue
			./stop
			while ./check >/dev/null 2>&1; do sleep 0.5; done
			rm -rf db.keep
			mv db db.keep
			mkdir -p db
			(cd db.keep && find . -type d -exec mkdir -p ../db/{} \; && find . -type f -path '*/segments/*' -exec ln {} ../db/{} \; && find . -type f ! -path '*/segments/*' -exec cp -p {} ../db/{} \;)
			sync
			[[ -z $root ]] || echo 3 | $root tee /proc/sys/vm/drop_caches >/dev/null
			PROBE_SERVER="$PROBE_SIDES/$side/serened" ./start
			for _ in $(seq 60); do
				./check >/dev/null 2>&1 && break
				sleep 1
			done
			began=$(date +%s%N) quiet=0 seen=
			while ((quiet < 16 && $(now) < ${PROBE_MERGES_MS:-360000})); do
				sleep 0.5
				if [[ $("${client[@]}" -c "SELECT count(*) FROM sdb_merges" 2>&1) != 0 ]]; then
					quiet=0 seen=1
				elif [[ -n $seen ]] || (($(now) > 60000)); then
					quiet=$((quiet + 1))
				fi
			done
			line="$round $side | $("${client[@]}" -c "SELECT count(*) || ' merges, ' || round(sum(extract(epoch FROM finished - started)))::BIGINT || ' s added up, the longest ' || round(max(extract(epoch FROM finished - started)), 1) || ' s, all done after ' || round(extract(epoch FROM max(finished) - min(started)), 1) || ' s, ' || sum(input_docs) / 1000000 || 'M rows' FROM sdb_merges_history WHERE origin = 'background' AND outcome = 'merged'" 2>&1 | tail -n 1) | $(ls db/segments/*.col 2>/dev/null | wc -l) segments left"
			echo "$line" >>"$PROBE_OUT/merges.txt"
			echo "probe: merges that nobody disturbs, round $line"
			./stop
			while ./check >/dev/null 2>&1; do sleep 0.5; done
			rm -rf db
			mv db.keep db
		done
	done
fi
for round in $(seq "$rounds"); do
	for q in "${queries[@]}"; do
		for i in $(seq 0 $((n - 1))); do
			((round % 2)) || i=$((n - 1 - i))
			side=${sides[$(((i + round - 1) % n))]}
			before=
			[[ $side =~ -([0-9]+)$ ]] && before="SET threads = ${BASH_REMATCH[1]};"
			./stop
			while ./check >/dev/null 2>&1; do sleep 0.5; done
			sync
			[[ -z $root ]] || echo 3 | $root tee /proc/sys/vm/drop_caches >/dev/null
			cat "$PROBE_SIDES/$side/serened" >/dev/null
			unset SDB_BACK SDB_ALWAYS SDB_FIRST SDB_UNIT SDB_STEP
			[[ ! $side =~ -f([0-9]+) ]] || export SDB_FIRST=${BASH_REMATCH[1]}
			[[ ! $side =~ -u([0-9]+) ]] || export SDB_UNIT=${BASH_REMATCH[1]}
			[[ ! $side =~ -s([0-9]+) ]] || export SDB_STEP=${BASH_REMATCH[1]}
			[[ ! $side =~ -b([0-9]+) ]] || export SDB_BACK=${BASH_REMATCH[1]}
			[[ ! $side =~ -a([0-9]+) ]] || export SDB_ALWAYS=${BASH_REMATCH[1]}
			PROBE_SERVER="$PROBE_SIDES/$side/serened" ./start
			for _ in $(seq 60); do
				./check >/dev/null 2>&1 && break
				sleep 1
			done
			began=$(date +%s%N)
			[[ $side != *-off* ]] || "${client[@]}" -c 'ALTER TABLE hits SET (compaction_interval = 0)' >/dev/null
			[[ ! $side =~ -ct([0-9]+) ]] || "${client[@]}" -c "SET GLOBAL compaction_threads = ${BASH_REMATCH[1]}" >/dev/null
			times=() at=() notes=()
			for try in $(seq "$tries"); do
				at+=("$(now)")
				times+=("$(printf '%s\n' "$before" '\timing on' "${sql[q]}" | "${client[@]}" 2>&1 | sed -n 's/^Time: \([0-9.]*\) ms.*/\1/p' | tail -n 1)")
				if [[ $try == 1 || $try == "$tries" ]]; then notes+=("$(note)"); fi
			done
			[[ $side != *-off* ]] || "${client[@]}" -c 'ALTER TABLE hits RESET (compaction_interval)' >/dev/null
			echo "$round $q $side ${times[*]}" >>"$PROBE_OUT/tries.txt"
			echo "$round $q $side | ${at[*]} | ${notes[0]} | ${notes[-1]}" >>"$PROBE_OUT/notes.txt"
			echo "probe: round $round Q$q $side: ${times[*]} ms | started at ${at[*]} ms | after the first: ${notes[0]} | after the last: ${notes[-1]}"
		done
	done
done
./stop
