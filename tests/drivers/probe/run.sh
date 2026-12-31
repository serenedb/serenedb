#!/bin/bash
# run.sh: the frame's arguments are not used. A merge that drops groups stays at its partitions when few rows come (few), against main's measure alone (main), two processes per side in turns
set -u
here=$(cd "$(dirname "$0")" && pwd) out=$PROBE_OUT
b=$PROBE_SIDES/now/serened
./stop
export DEADLINE=$(($(date +%s) + ${PROBE_SECONDS:-2600}))
echo "1 0 now 1 1 1" >"$out/tries.txt"
cpus=$(nproc)
echo "probe: $(lscpu | grep "Model name" | cut -d: -f2 | xargs), $cpus CPUs, $(awk '/^MemTotal/ {print int($2 / 1048576)}' /proc/meminfo) GB"
turns() { python3 "$here/turns.py" "$@"; }
if [[ $cpus -ge 90 ]]; then
	limit=60000 threads="8 16 4 94"
elif [[ $cpus -ge 16 ]]; then
	limit=5000 threads="16 8 4"
else
	limit=2500 threads="8 4"
fi
for n in $threads; do SPEND=400 turns - "$here/made.tsv" "$n" 11 $limit "made$n" "$out" "$b" main few mainb fewb; done
for n in $threads; do turns "$PWD/db" "$here/hits.tsv" "$n" 7 $limit "hits$n" "$out" "$b" main few mainb fewb; done
echo "probe: done"
