#!/bin/bash
export FILTER='^look_up/' ROUNDS=8
# cloud.sh <out> <name>=<program>...: lookups, one chunk of a GROUP BY and filling with fresh keys in the real hash table, every program in turns, main twice
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd); out=$1; shift; mkdir -p "$out/results" bin; exec > >(tee "$out/run.log") 2>&1; echo "1 1 main 1 1 1" > "$out/tries.txt"
echo "=== $(date -u +%T) $(uname -m), $(nproc) CPUs"; lscpu | grep -E "Model name|L1d|L2|L3" || true
names=""; for a in "$@"; do n=${a%%=*}; cp "${a#*=}" "bin/$n.run"; [ "$n" = main ] || names="$names $n"; done; sha256sum bin/*.run | cut -c1-16,65-
bash "$here/round.sh" "$out/results" "${ROUNDS:-6}" 3 bin "$names"
echo "=== $(date -u +%T) finished"
