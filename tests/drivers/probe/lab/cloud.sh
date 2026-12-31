#!/bin/bash
# cloud.sh <out> <program with main's table> <program with #5766's>: the lab on a machine of the cloud workflow, started in a folder on its data disk: loads 20 of the 100 files of ClickBench, makes the columns, runs the lists. What it found goes to <out>
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd); out=$1; files=${FILES:-20}; step() { echo "=== $(date -u +%T) $*"; }
rm -rf lab-run; mkdir -p lab-run/bin lab-run/columns lab-run/hits "$out"; cp "$2" lab-run/bin/main.run; cp "$3" lab-run/bin/5766.run; cp "$here/run.sh" "$here/table.py" lab-run/; cd lab-run; exec > >(tee "$out/run.log") 2>&1
trap 'cp -r results "$out/" 2>/dev/null || true; echo "1 1 main 1 1 1" > "$out/tries.txt"' EXIT
step "$(uname -m), $(nproc) CPUs, $(free -g | awk '/Mem/ {print $2}') GB, huge pages $(cat /sys/kernel/mm/transparent_hugepage/enabled)"; lscpu | grep -E "Model name|L1d|L2|L3" || true
[ -z "${GITHUB_ACTIONS:-}" ] || sudo -n sysctl -qw kernel.perf_event_paranoid=-1 2>/dev/null || true; echo "counters allowed: $(cat /proc/sys/kernel/perf_event_paranoid)"
seq 0 $((files - 1)) | xargs -P 8 -I{} curl -sSf --retry 5 -o hits/hits_{}.parquet https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_{}.parquet; step "$files files, $(du -sh hits | cut -f1)"
export SOME=${SOME:-$(nproc)}
bin/main.run bench-micro packed_key_agg --make-columns columns hits/*.parquet; rm -rf hits; step "columns, $(du -sh columns | cut -f1)"
bash run.sh real
bash run.sh first
bash run.sh rest
step "finished"
