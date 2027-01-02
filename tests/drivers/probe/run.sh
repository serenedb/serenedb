#!/bin/bash
# run.sh <rounds> <tries> <query>... -- <side>...: like the probe's own run.sh, but a side is <name>[-off][-ct<n>][-<threads>]: with "-off" the table has no background merges, with "-ct4" each merge runs on at most 4 threads (compaction_threads), with a number the session says SET threads.
# Every query and side starts on the table as it was loaded: db is a clone of db.keep (hard links for the segments), so a merge that finishes in one of them changes nothing for the next. segments.txt: how many segments there were before the server started, after the first and after the last try
# Even rounds go through the sides backwards and every second round starts one side later: with every side first equally often (the first run depends on what the disk did right before). After the first and the last try it notes the table's segments and the background merges that are running, and for every try the seconds since the server answered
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
used() { awk '{print $10, ($14 + $15) * 10}' "/proc/$(pgrep -n -x serened)/stat" 2>/dev/null || echo "0 0"; }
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
			side=${sides[$(((i + (round - 1) / 2) % n))]}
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
			began=$(date +%s%N)
			[[ $side != *-off* ]] || "${client[@]}" -c 'ALTER TABLE hits SET (compaction_interval = 0)' >/dev/null
			[[ ! $side =~ -ct([0-9]+) ]] || "${client[@]}" -c "SET GLOBAL compaction_threads = ${BASH_REMATCH[1]}" >/dev/null
			times=() at=() notes=() faults=() cpu=()
			for try in $(seq "$tries"); do
				at+=("$(now)")
				read -r f0 c0 < <(used)
				times+=("$(printf '%s\n' "$before" '\timing on' "${sql[q]}" | "${client[@]}" 2>&1 | sed -n 's/^Time: \([0-9.]*\) ms.*/\1/p' | tail -n 1)")
				read -r f1 c1 < <(used)
				faults+=("$((f1 - f0))") cpu+=("$((c1 - c0))")
				if [[ $try == 1 || $try == "$tries" ]]; then notes+=("$(note)"); fi
			done
			[[ $side != *-off* ]] || "${client[@]}" -c 'ALTER TABLE hits RESET (compaction_interval)' >/dev/null
			echo "$round $q $side ${times[*]}" >>"$PROBE_OUT/tries.txt"
			echo "$round $q $side | ${at[*]} | ${notes[0]} | ${notes[-1]}" >>"$PROBE_OUT/notes.txt"
			echo "$round $q $side | $before_start before, $(grep -o '^[0-9]*' <<<"${notes[0]}") after the first, $(grep -o '^[0-9]*' <<<"${notes[-1]}") after the last" >>"$PROBE_OUT/segments.txt"
			[[ $before_start == "$loaded" ]] || echo "probe: WRONG TABLE, $before_start segments instead of $loaded"
			echo "$round $q $side | page faults ${faults[*]} | CPU ms ${cpu[*]}" >>"$PROBE_OUT/used.txt"
			echo "probe: round $round Q$q $side: ${times[*]} ms | started at ${at[*]} ms | after the first: ${notes[0]} | after the last: ${notes[-1]}"
		done
	done
done
./stop
while ./check >/dev/null 2>&1; do sleep 0.5; done
rm -rf db
mv db.keep db
