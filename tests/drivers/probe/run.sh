#!/bin/bash
# run-pair.sh <rounds> <tries> <query>... -- <side>...: called like run.sh, tries and queries don't matter: what a statement saves that doesn't have to spill, and what the next one pays that needs the decoded data it dropped; from the directory of ClickBench with ./start, ./stop and ./check, like run.sh.
# On a fresh server: B B B A B B. B reads decoded texts, A groups a quarter of the rows by UserID and URL. One line per statement in $PROBE_OUT/pair.txt: round, side, step, ms, MB written by the server meanwhile, CPU ms, MB of decoded data afterwards
root=${PROBE_SUDO-sudo -n}
rounds=$1
while [[ $1 != -- ]]; do shift; done
shift
sides=("$@")
b="SELECT max(length(lower(Title))), max(length(lower(SearchPhrase))) FROM hits WHERE CounterID < 20000"
a="SELECT count(*), max(c) FROM (SELECT UserID, URL, count(*) AS c FROM hits WHERE UserID % 4 = 0 GROUP BY UserID, URL) x"
client=(psql -h 127.0.0.1 -p "${PROBE_PORT:-7890}" -U postgres -qAt)
state() { echo "$(awk '/^write_bytes/ {print $2}' "/proc/$1/io") $(sed 's/.*) //' "/proc/$1/stat" | awk '{print ($12 + $13) * 10}')"; }
for round in $(seq "$rounds"); do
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
		pid=$(pgrep -f -x ".*serened .*" | while read -r x; do [[ $(readlink "/proc/$x/exe") == *"/sides/$side/serened" || $(readlink "/proc/$x/exe") == "$(readlink -f "$PROBE_SIDES/$side/serened")" ]] && echo "$x"; done | head -n 1)
		line="pair: round $round $side:"
		n=0
		for step in B1 B2 B3 A B4 B5; do
			sql=$b
			[[ $step != A ]] || sql=$a
			before=$(state "$pid")
			ms=$(printf '%s\n' '\timing on' "$sql;" | "${client[@]}" 2>&1 | sed -n 's/^Time: \([0-9.]*\) ms.*/\1/p' | tail -n 1)
			after=$(state "$pid")
			decoded=$("${client[@]}" -c "SELECT memory_usage_bytes // 1000000 FROM sdb_memory() WHERE tag = 'OBJECT_CACHE'")
			# shellcheck disable=SC2086
			read -r written cpu <<<"$(echo $before $after | awk '{print int(($3 - $1) / 1e6), $4 - $2}')"
			echo "$round $side $step $ms $written $cpu $decoded" >>"$PROBE_OUT/pair.txt"
			echo "$round $n $side $ms" >>"$PROBE_OUT/tries.txt"
			n=$((n + 1))
			line+=" $step $ms ms, $written MB, $decoded MB |"
		done
		echo "$line"
	done
done
./stop
awk '{key = $2 " " $3; ms[key] = ms[key] " " $4; mb[key] = mb[key] " " $5; if (!(key in seen)) {seen[key]; order[++n] = key}} END {for (i = 1; i <= n; i++) {print order[i], median(ms[order[i]]), "ms", median(mb[order[i]]), "MB written"}}
function median(s,   v, k, c) {c = split(s, v, " "); for (k = 1; k <= c; k++) for (j = k + 1; j <= c; j++) if (v[j] + 0 < v[k] + 0) {t = v[k]; v[k] = v[j]; v[j] = t} return c % 2 ? v[(c + 1) / 2] : (v[c / 2] + v[c / 2 + 1]) / 2}' "$PROBE_OUT/pair.txt" | sort -k2,2 -k1,1 | sed 's/^/pair: medians: /'
