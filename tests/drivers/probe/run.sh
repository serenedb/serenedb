#!/bin/bash
# run-valve.sh <rounds> <tries> <query>... -- <side>...: two flows in one cloud run. With 3 tries the one of run-fresh.sh (hot queries beside steadily new rows: fresh.txt, segments.txt, means.txt), otherwise the one of run-rest.sh (ClickBench after a load, 3 s of rest before every server: tries.txt, notes.txt)
if [[ $2 == 3 ]]; then
root=${PROBE_SUDO-sudo -n} port=${PROBE_PORT:-7890} rows=${PROBE_ROWS:-500000} length=${PROBE_SECONDS:-240}
mapfile -t sql <probe.sql
rounds=$1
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
echo "probe: $(($(awk '/^MemTotal/ {print $2}' /proc/meminfo) / 1024)) MB of memory, $(nproc) CPUs, $rounds rounds of $length s, queries ${queries[*]} on ${sides[*]}, $rows new rows every 4 s"
ask() { for q in "${queries[@]}"; do printf '%s\n' "\\echo Q$q" "${sql[q]}"; done; }
for round in $(seq "$rounds"); do
	for i in $(seq 0 $((n - 1))); do
		((round % 2)) || i=$((n - 1 - i))
		side=${sides[i]}
		./stop
		while ./check >/dev/null 2>&1; do sleep 0.5; done
		rm -rf db.keep
		mv db db.keep
		mkdir -p db
		(cd db.keep && find . -type d -exec mkdir -p ../db/{} \; && find . -type f -path '*/segments/*' -exec ln {} ../db/{} \; && find . -type f ! -path '*/segments/*' -exec cp -p {} ../db/{} \;)
		cat db/segments/* "$PROBE_SIDES/$side/serened" >/dev/null
		sync
		sleep 3
		PROBE_SERVER="$PROBE_SIDES/$side/serened" ./start
		for _ in $(seq 60); do
			./check >/dev/null 2>&1 && break
			sleep 1
		done
		began=$(date +%s%N)
		[[ $side != *-off* ]] || "${client[@]}" -c 'ALTER TABLE hits SET (compaction_interval = 0)' >/dev/null
		pid=${PROBE_PID:+$(cat "$PROBE_PID")}
		pid=${pid:-$(pgrep -n -x serened)}
		(
			echo "SET threads = 1; CREATE TEMP TABLE fresh AS SELECT * FROM hits LIMIT $rows;"
			while (($(now) < length * 1000)); do
				sleep 4
				echo "INSERT INTO hits SELECT * FROM fresh;"
				echo "VACUUM (FLUSH_TABLE) hits;"
			done
		) | "${client[@]}" >"$PROBE_OUT/writer.log" 2>&1 &
		writer=$!
		(
			while (($(now) < length * 1000)); do
				echo "$round $side $(now) $(ls db/segments/*.col 2>/dev/null | wc -l) $(awk '{print ($14 + $15) * 10}' "/proc/$pid/stat")" >>"$PROBE_OUT/segments.txt"
				sleep 1
			done
		) &
		watcher=$!
		while (($(now) < length * 1000)); do
			at=$(now)
			{ echo '\timing on'; ask; } | "${client[@]}" 2>&1 | awk -v r="$round" -v s="$side" -v at="$at" '/^Q[0-9]+$/ {q = substr($0, 2)} /^Time: / {print r, s, q, at, $2}' >>"$PROBE_OUT/fresh.txt"
		done
		wait "$writer" "$watcher"
		awk -v r="$round" -v s="$side" -v half="$((length * 500))" '$1 == r && $2 == s {a[$3] += $5; n[$3]++; if ($4 >= half) {b[$3] += $5; m[$3]++}} END {for (q in a) if (m[q]) print r, q, s, a[q] / n[q], b[q] / m[q], b[q] / m[q]}' "$PROBE_OUT/fresh.txt" >>"$PROBE_OUT/means.txt"
		echo "probe: round $round $side: $(awk -v r="$round" -v s="$side" '$1 == r && $2 == s {n++} END {print n}' "$PROBE_OUT/fresh.txt") queries answered, $(ls db/segments/*.col | wc -l) segments at the end, writer: $(tail -n 1 "$PROBE_OUT/writer.log")"
		./stop
		while ./check >/dev/null 2>&1; do sleep 0.5; done
		rm -rf db
		mv db.keep db
	done
done
	exit 0
fi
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
			sleep "${PROBE_REST:-3}"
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
