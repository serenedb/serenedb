#!/bin/bash
# cloud.sh <out> <serened with the lab as its module packed_key_agg>: the merge lab (lab/merge_lab.cpp, no engine, no data) on a machine of the cloud workflow. All CPUs, half of them, 48 and 16 threads, each pinned to as many CPUs; 1.25 rows per key, then all keys different and ten rows per key. Every way has to find the same groups. What it printed goes to <out>
set -euo pipefail
out=$1; mkdir -p "$out/results"; ln -sfn "$(readlink -f "$2")" serenedb; program=$PWD/serenedb  # by the name serened it would start as a server
exec > >(tee "$out/run.log") 2>&1; step() { echo "=== $(date -u +%T) $*"; }
trap 'echo "1 1 main 1 1 1" > "$out/tries.txt"' EXIT
step "$(uname -m), $(nproc) CPUs, $(free -g | awk '/Mem/ {print $2}') GB, load $(cut -d' ' -f1-3 /proc/loadavg)"; lscpu | grep -E "Model name|Thread|Core|L2|L3|NUMA node" || true
all=$(nproc); counts=$(printf '%s\n' $all $((all / 2)) 48 16 | awk -v n=$all '$1 <= n && $1 > 0' | sort -rnu)
lab() { taskset -c 0-$(($1 - 1)) "$program" bench-micro packed_key_agg "$@"; }
for n in ${LAB_COUNTS:-$counts}; do step "$n threads, 1.25 rows per key"; lab $n ${LAB_ROWS:-22} 1.25 ${LAB_RUNS:-9} | tee -a "$out/results/lab.txt"; done
for dup in 1 10; do for n in ${LAB_COUNTS:-$counts}; do step "$n threads, $dup rows per key"; lab $n ${LAB_ROWS:-22} $dup ${LAB_RUNS:-7} 8,24,48,text | tee -a "$out/results/lab-$dup.txt"; done; done
step "finished"
