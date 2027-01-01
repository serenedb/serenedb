#!/bin/bash
# run-written.sh <rounds> <tries> <query>... -- <side>...: hot queries beside steadily new rows, the everyday case. For every side a clone of the loaded table, everything in the page cache; a writer adds PROBE_ROWS rows and flushes them every 4 s, one client asks the queries in turns for PROBE_SECONDS.
# A side with "-off" has no background merges. Even rounds go through the sides backwards. <tries> is ignored
# tries.txt: <round> <query> <side> <mean ms over the whole time> <mean ms in the second half, twice>
# fresh.txt: <round> <side> <query> <ms since the start> <ms>; segments.txt: <round> <side> <ms since the start> <segments> <ms the server used the CPU>
# writes.txt: <round> <side> <ms since 1970> of every INSERT, right after its commit; merges.txt: <round> <side> <origin> <ms since 1970: start> <end> <rows> <bytes read> <bytes written> of every merge that ended; io.txt: <round> <side> <bytes the server read from the disk> <bytes it wrote>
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
				echo "SELECT 'written ' || (extract(epoch FROM clock_timestamp()) * 1000)::BIGINT;"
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
		awk -v r="$round" -v s="$side" -v half="$((length * 500))" '$1 == r && $2 == s {a[$3] += $5; n[$3]++; if ($4 >= half) {b[$3] += $5; m[$3]++}} END {for (q in a) if (m[q]) print r, q, s, a[q] / n[q], b[q] / m[q], b[q] / m[q]}' "$PROBE_OUT/fresh.txt" >>"$PROBE_OUT/tries.txt"
		echo "probe: round $round $side: $(awk -v r="$round" -v s="$side" '$1 == r && $2 == s {n++} END {print n}' "$PROBE_OUT/fresh.txt") queries answered, $(ls db/segments/*.col | wc -l) segments at the end, writer: $(tail -n 1 "$PROBE_OUT/writer.log")"
		"${client[@]}" -F ' ' -c "SELECT $round, '$side', origin, (extract(epoch FROM started) * 1000)::BIGINT, (extract(epoch FROM finished) * 1000)::BIGINT, input_docs, input_bytes, output_bytes FROM sdb_merges_history WHERE outcome = 'merged' ORDER BY started" >>"$PROBE_OUT/merges.txt"
		awk -v r="$round" -v s="$side" '$1 == "written" {print r, s, $2}' "$PROBE_OUT/writer.log" >>"$PROBE_OUT/writes.txt"
		echo "$round $side $(awk '/^(read|write)_bytes/ {print $2}' "/proc/$pid/io" | tr '\n' ' ')" >>"$PROBE_OUT/io.txt"
		./stop
		while ./check >/dev/null 2>&1; do sleep 0.5; done
		rm -rf db
		mv db.keep db
	done
done
