#!/bin/bash
# cloud.sh <out> <program of main> <program with LAB_FORM>: look_up and group of the real hash table, eight forms and main twice, in turns
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd); out=$1; mkdir -p "$out/results"; exec > >(tee "$out/run.log") 2>&1; echo "1 1 main 1 1 1" > "$out/tries.txt"
echo "=== $(date -u +%T) $(uname -m), $(nproc) CPUs"; lscpu | grep -E "Model name|L1d|L2|L3" || true
cp "$2" main.run; cp "$3" forms.run
bash "$here/forms.sh" "$out/results" "${FORM_ROUNDS:-4}" 3 ./main.run ./forms.run
echo "=== $(date -u +%T) finished"
