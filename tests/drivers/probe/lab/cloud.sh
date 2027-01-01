#!/bin/bash
# cloud.sh <out> <program of main, not used> <program with the grid>: (under the name serened the program is always the server, so it gets another name) every form of the slot search, one thread; what it found goes to <out>
set -euo pipefail
out=$1; mkdir -p "$out/results"; exec > >(tee "$out/run.log") 2>&1; step() { echo "=== $(date -u +%T) $*"; }; echo "1 1 main 1 1 1" > "$out/tries.txt"
step "$(uname -m), $(nproc) CPUs"; lscpu | grep -E "Model name|L1d|L2|L3" || true
[ -z "${GITHUB_ACTIONS:-}" ] || sudo -n sysctl -qw kernel.perf_event_paranoid=-1 2>/dev/null || true; echo "counters allowed: $(cat /proc/sys/kernel/perf_event_paranoid)"
grid() { taskset -c 3 "$P" bench-micro packed_key_agg "$@"; }; cp "$3" grid.run; P=$PWD/grid.run; r=${GRID_ROUNDS:-25} n=65536
L=main,line,own-line,own-before-line,half,own-half,own-before-half,four,own-four,own-before-four,sort-line,S+own-before-line,S+before-line,S?own-before-line,T,least
: > "$out/results/kinds.tsv"; for k in own moved free taken; do for f in 5 39 60; do grid --kind $k --slots 14 --fill $f --known 0 --runs 1,10 --rounds $r --rows $n | grep -v ^slots | sed "s/^/$k\t/" >> "$out/results/kinds.tsv"; done; done; step "kinds done"
grid --slots 14 --fill 1,5,15,25,33,39,45,50,55,60,66 --known 0,25,50,75,90,100 --runs 1,2,3,10 --rounds $r --rows $n > "$out/results/mix-14.tsv"; step "128 KB done"
grid --slots 17,19 --fill 5,25,39,50,60 --known 0,25,50,75,100 --runs 1,3,10 --rounds $((r / 4 + 1)) --rows $((n * 4)) --forms $L > "$out/results/mix-17.tsv"; step "1 and 4 MB done"
step "finished"
