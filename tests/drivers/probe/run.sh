#!/bin/bash
# run-pair-hash.sh <rounds> <tries> <query>... -- <side>...: called like run.sh, tries and queries don't matter: does a statement that has to spill write more when the cache before it is full of texts whose hashes are kept? From the directory of ClickBench with ./start, ./stop and ./check, like run.sh.
# On a fresh server: B B, then a GROUP BY over each of the two columns that B has decoded, twice, so that all cached texts have hashes, then A B A. One line per statement in $PROBE_OUT/pair.txt: round, side, step, ms, MB written by the server meanwhile, CPU ms, MB of decoded data and hashes afterwards
root=${PROBE_SUDO-sudo -n}
rounds=$1
while [[ $1 != -- ]]; do shift; done
shift
sides=("$@")
b="SELECT max(length(lower(Title))), max(length(lower(SearchPhrase))) FROM hits WHERE CounterID < 20000"
a="SELECT count(*), max(c) FROM (SELECT UserID, URL, count(*) AS c FROM hits WHERE UserID % 4 = 0 GROUP BY UserID, URL) x"
h="SELECT count(*), max(c) FROM (SELECT Title, count(*) AS c FROM hits WHERE CounterID < 20000 GROUP BY Title) x"
i="SELECT count(*), max(c) FROM (SELECT SearchPhrase, count(*) AS c FROM hits WHERE CounterID < 20000 GROUP BY SearchPhrase) x"
client=(psql -h 127.0.0.1 -p "${PROBE_PORT:-7890}" -U postgres -qAt)
state() { echo "$(awk '/^write_bytes/ {print $2}' "/proc/$1/io") $(sed 's/.*) //' "/proc/$1/stat" | awk '{print ($12 + $13) * 10}')"; }
for round in $(seq "$rounds"); do
	for k in "${!sides[@]}"; do
		side=${sides[$(((k + round - 1) % ${#sides[@]}))]}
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
		for step in B1 B2 H1 I1 H2 I2 A1 B3 A2; do
			case $step in
				A*) sql=$a ;;
				B*) sql=$b ;;
				H*) sql=$h ;;
				I*) sql=$i ;;
			esac
			before=$(state "$pid")
			ms=$(printf '%s\n' '\timing on' "$sql;" | "${client[@]}" 2>&1 | sed -n 's/^Time: \([0-9.]*\) ms.*/\1/p' | tail -n 1)
			after=$(state "$pid")
			decoded=$("${client[@]}" -c "SELECT memory_usage_bytes // 1000000 FROM sdb_memory() WHERE tag = 'OBJECT_CACHE'")
			# shellcheck disable=SC2086
			read -r written cpu <<<"$(echo $before $after | awk '{print int(($3 - $1) / 1e6), $4 - $2}')"
			echo "$round $side $step ${ms:-0} $written $cpu $decoded" >>"$PROBE_OUT/pair.txt"
			echo "$round $n $side ${ms:-0}" >>"$PROBE_OUT/tries.txt"
			n=$((n + 1))
			line+=" $step $ms ms, $written MB, $decoded MB |"
		done
		echo "$line"
	done
done
./stop
