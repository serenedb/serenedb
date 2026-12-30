#!/bin/bash
# run.sh: the frame's arguments are not used. Where the planner is far off, four rules for the number of partitions take turns on one machine: main, keep (main's own measure where the planner guesses), both (also the rows so far scaled by the part of the input that was read), hand (the same with the part that was handed out)
set -u
here=$(cd "$(dirname "$0")" && pwd) out=$PROBE_OUT
b=$PROBE_SIDES/now/serened
./stop
export DEADLINE=$(($(date +%s) + ${PROBE_SECONDS:-2600}))
echo "1 0 now 1 1 1" >"$out/tries.txt"
cpus=$(nproc)
echo "probe: $(lscpu | grep "Model name" | cut -d: -f2 | xargs), $cpus CPUs, $(awk '/^MemTotal/ {print int($2 / 1048576)}' /proc/meminfo) GB"
turns() { python3 "$here/turns.py" "$@"; }
if [[ $cpus -ge 100 ]]; then
	limit=60000 low="16 8 94 4" small="8 16 4 94 64 32" texts="94 64 32"
else
	limit=4000 low="16 8 4" small="16 8 4" texts=""
fi
for n in $low; do turns "$PWD/db" "$here/guess.tsv" "$n" 7 $limit "hits$n" "$out" "$b" main keep hand both mainb handb; done
for n in $small; do SPEND=400 turns - "$here/small.tsv" "$n" 8 $limit "edge$n" "$out" "$b" main keep hand both mainb handb; done
for n in $texts; do SPEND=400 turns - "$here/texts.tsv" "$n" 7 $limit "text$n" "$out" "$b" main hand mainb handb; done
[[ $cpus -lt 100 ]] || turns "$PWD/db" "$here/known.tsv" "$cpus" 9 $limit "hits$cpus" "$out" "$b" main hand mainb handb
echo "probe: done"
