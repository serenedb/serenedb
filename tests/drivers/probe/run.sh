#!/bin/bash
# run-h2.sh <rounds> <tries> <query>... -- main now: does a GROUP BY at the edge of the memory write more because hashes are kept beside cached texts? On a fresh server B B, then H (GROUP BY Title) and I (GROUP BY SearchPhrase) in turns, H three times. Ways in turns: main | now | nokeep (the same program with NO_KEEP=1, no hashes are kept, texts are referred to all the same). One line per statement in $PROBE_OUT/pair.txt like run-pair-hash.sh
root=${PROBE_SUDO-sudo -n}
rounds=$1
mkdir -p "$PROBE_SIDES/nokeep"
printf '#!/bin/bash\nNO_KEEP=1 exec "%s" "$@"\n' "$PROBE_SIDES/now/serened" >"$PROBE_SIDES/nokeep/serened"
chmod +x "$PROBE_SIDES/nokeep/serened"
b="SELECT max(length(lower(Title))), max(length(lower(SearchPhrase))) FROM hits WHERE CounterID < 20000"
h="SELECT count(*), max(c) FROM (SELECT Title, count(*) AS c FROM hits WHERE CounterID < 20000 GROUP BY Title) x"
i="SELECT count(*), max(c) FROM (SELECT SearchPhrase, count(*) AS c FROM hits WHERE CounterID < 20000 GROUP BY SearchPhrase) x"
client=(psql -h 127.0.0.1 -p "${PROBE_PORT:-7890}" -U postgres -qAt)
ways=(main now nokeep)
state() { echo "$(awk '/^write_bytes/ {print $2}' "/proc/$1/io") $(sed 's/.*) //' "/proc/$1/stat" | awk '{print ($12 + $13) * 10}')"; }
for round in $(seq "$rounds"); do
	for k in "${!ways[@]}"; do
		way=${ways[$(((k + round - 1) % ${#ways[@]}))]}
		program=$PROBE_SIDES/now/serened
		[[ $way != main ]] || program=$PROBE_SIDES/main/serened
		./stop
		while ./check >/dev/null 2>&1; do sleep 0.5; done
		sync
		[[ -z $root ]] || echo 3 | $root tee /proc/sys/vm/drop_caches >/dev/null
		cat "$program" >/dev/null
		PROBE_SERVER="$PROBE_SIDES/$way/serened" ./start
		for _ in $(seq 60); do
			./check >/dev/null 2>&1 && break
			sleep 1
		done
		pid=$(pgrep -f -x ".*serened .*" | while read -r x; do [[ $(readlink "/proc/$x/exe") == "$(readlink -f "$program")" ]] && echo "$x"; done | head -n 1)
		line="h2: round $round $way:"
		for step in B1 B2 H1 I1 H2 I2 H3; do
			case $step in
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
			echo "$round $way $step ${ms:-0} $written $cpu $decoded" >>"$PROBE_OUT/pair.txt"
			line+=" $step $ms ms, $written MB, $decoded MB |"
		done
		echo "$line"
		echo "$round 0 $way 1" >>"$PROBE_OUT/tries.txt"
	done
done
./stop
