#!/bin/bash
# run.sh <rounds> <tries> <query>... -- <side>...: the servers of all sides up at once on hard-linked copies of the table, the tries of
# a query in turns; the queries are the lines of probe.sql counted from 0. turns.py measures, this only finds out how ./start starts one
root=${PROBE_SUDO-sudo -n}
here=$(cd "$(dirname "$0")" && pwd)
ulimit -n "$(ulimit -Hn)"
[[ -z $root ]] || $root sysctl -w kernel.perf_event_paranoid=-1 >/dev/null 2>&1
./stop
while ./check >/dev/null 2>&1; do sleep 0.5; done
PROBE_SERVER="$PROBE_SIDES/main/serened" ./start
for _ in $(seq 60); do
	./check >/dev/null 2>&1 && break
	sleep 1
done
pid=$(pgrep -f "serened " | while read -r x; do [[ $(readlink "/proc/$x/exe") == *"/sides/main/serened" ]] && echo "$x"; done | head -n 1)
tr '\0' '\n' <"/proc/$pid/cmdline" >"$PROBE_OUT/cmdline.txt"
readlink "/proc/$pid/cwd" >"$PROBE_OUT/cwd.txt"
./stop
while ./check >/dev/null 2>&1; do sleep 0.5; done
python3 "$here/turns.py" "$PROBE_OUT" "$PROBE_SIDES" probe.sql "$@" || echo "turns.py failed"
