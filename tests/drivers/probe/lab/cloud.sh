#!/bin/bash
# cloud.sh <out> <program of main> <program of #5766>: lookups in the real hash table, the benchmark look_up of tests/bench/micro/packed_key_agg.cpp, both programs in turns; main runs a second time in every round to show the chance
set -euo pipefail
out=$1; mkdir -p "$out/results"; exec > >(tee "$out/run.log") 2>&1; step() { echo "=== $(date -u +%T) $*"; }; echo "1 1 main 1 1 1" > "$out/tries.txt"
step "$(uname -m), $(nproc) CPUs"; lscpu | grep -E "Model name|L1d|L2|L3" || true
cp "$2" main.run; cp "$3" new.run; ln -f main.run again.run
for r in $(seq "${LOOK_ROUNDS:-7}"); do
  for p in $([ $((r % 2)) = 1 ] && echo main new again || echo again new main); do
    taskset -c 3 ./$p.run bench-micro packed_key_agg --benchmark_filter='^look_up' --benchmark_min_time=0.01s 2> /dev/null | grep "^look_up" >> "$out/results/look.$p.txt" || true
  done; step "round $r, $(cat "$out"/results/look.new.txt | wc -l) lines"
done
step "finished"
