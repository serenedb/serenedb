#!/bin/bash
# cloud.sh <out> <serened with the timeline and the switches>: what does the first run cost that goes to 64 partitions, and which way to hold their blocks cures it? On a machine of the cloud workflow, started in a folder on its data disk: loads the 100 files of ClickBench, then every statement and side on a server of its own, every run recorded (fresh.py); then where the threads stand still (where.py, and waits.py where perf is there). What it found goes to <out>
# From outside: FRESH_FILES (100), FRESH_HITS (a folder that has them), FRESH_ROUNDS (5), FRESH_RUNS (6), FRESH_ONLY, FRESH_LOOK (regex of statements), FRESH_SIDES
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd); out=$1 program=$(readlink -f "$2"); mkdir -p "$out/results"; exec > >(tee "$out/run.log") 2>&1; step() { echo "=== $(date -u +%T) $*"; }
rm -rf fresh-run; mkdir -p fresh-run/hits fresh-run/work/seed fresh-run/results fresh-run/builds/probe/bin; cd fresh-run; cp "$here"/*.py "$here"/*.tsv "$here"/queries.sql .; cp -r "$here"/sql .; export WORK=$PWD/work; server=
trap '[ -z "$server" ] || kill $server 2> /dev/null || true; cp -r results/. "$out/results/" 2> /dev/null || true; rm -rf "$WORK" hits; echo "1 1 main 1 1 1" > "$out/tries.txt"' EXIT
cp "$program" builds/probe/bin/serenedb; cp "$program" "$WORK/seed/serened"; n=${FRESH_THREADS:-$(nproc)} files=${FRESH_FILES:-100} port=${FRESH_PORT:-55433}
step "$(uname -m), $n CPUs, $(free -g | awk '/Mem/ {print $2}') GB, kernel $(uname -r), huge pages $(cat /sys/kernel/mm/transparent_hugepage/enabled), perf $(command -v perf || echo none), paranoid $(cat /proc/sys/kernel/perf_event_paranoid), $(df -h . | awk 'NR==2{print $4}') free, shm $(df -h /dev/shm | awk 'NR==2{print $4}')"; lscpu | grep -E "Model name|Thread|NUMA node" || true
if [ -n "${FRESH_HITS:-}" ]; then for i in $(seq 0 $((files - 1))); do ln -s "$FRESH_HITS/hits_$i.parquet" hits/; done; else seq 0 $((files - 1)) | xargs -P 16 -I{} curl -sSf --retry 5 -o hits/hits_{}.parquet https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_{}.parquet; fi; step "$(ls hits | wc -l) files, $(du -shL hits | cut -f1)"
"$WORK/seed/serened" "$WORK/loaded" --listen=postgres://127.0.0.1:$port --cpu_threads=$n > results/load.log 2>&1 & server=$!
{ sed "s#{{files}}#[$(ls "$PWD"/hits/*.parquet | sed "s/.*/'&'/" | paste -sd,)]#" sql/load.sql; echo; echo "ALTER TABLE hits RESET (compaction_interval);"; } > results/load.sql
step "$(SETTLE=1 ASK='SELECT count(*) FROM hits' python3 load.py $port sql/create.sql results/load.sql | paste -sd' ') rows, $(ls "$WORK"/loaded/segments/*.col | wc -l) segments"; kill $server; wait $server || true; server=; rm -rf hits
IFS=' ' read -r -a sides <<< "${FRESH_SIDES:-main:SIX_GUESS=off full:SIX_GUESS=full3 now:SIX_GUESS=early3/8o shared:SIX_GUESS=early3/8o,SIX_SHARE=1 quarter:SIX_GUESS=early3/8o,SIX_SHARE=2 grows:SIX_GUESS=early3/8o,SIX_BLOCK=16}"
ONLY="${FRESH_ONLY:-}" PIN=$([ $n -lt $(nproc) ] && echo 1 || echo 0) python3 fresh.py "$WORK/loaded" first.tsv $n ${FRESH_ROUNDS:-5} ${FRESH_RUNS:-6} "${sides[@]}" | tee results/fresh.txt
look=(main:SIX_GUESS=off now:SIX_GUESS=early3/8o shared:SIX_GUESS=early3/8o,SIX_SHARE=1); step "where the threads stand still"
ONLY="${FRESH_LOOK:-^different (pages of 1 user in (7|8)|visits of 1 user in 10)$}" PIN=$([ $n -lt $(nproc) ] && echo 1 || echo 0) python3 where.py "$WORK/loaded" first.tsv $n 3 5 "${look[@]}" | tee results/where.txt || true
if command -v perf > /dev/null && [ "$(cat /proc/sys/kernel/perf_event_paranoid)" -le 1 ]; then ONLY="${FRESH_LOOK:-^different (pages of 1 user in (7|8)|visits of 1 user in 10)$}" PIN=$([ $n -lt $(nproc) ] && echo 1 || echo 0) python3 waits.py "$WORK/loaded" first.tsv $n 4 "${look[@]}" | tee results/waits.txt || true; fi
step "finished"
