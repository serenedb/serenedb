#!/bin/bash
# cloud.sh <out> <serened with the timeline and the switches>: two questions with one program. Does it help main when used memory is counted in larger steps per CPU (serenedb/serenedb#6018 showed it on c7a.metal), also freed memory, and also numbers of blocks per thread? And does it help serenedb/serenedb#6018 when a thread follows the others to 64 partitions at its next chunk? On a machine of the cloud workflow, started in a folder on its data disk: loads the 100 files of ClickBench, then the way through the statements (path.py), every side on a server of its own. What it found goes to <out>
# From outside: FRESH_FILES (100), FRESH_HITS (a folder that has them), FRESH_ROUNDS (12), FRESH_RUNS (6), FRESH_ONLY, FRESH_OTHERS, FRESH_FEWER (10), FRESH_THREADS
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd); out=$1 program=$(readlink -f "$2"); mkdir -p "$out/results"; exec > >(tee "$out/run.log") 2>&1; step() { echo "=== $(date -u +%T) $*"; }
rm -rf fresh-run; mkdir -p fresh-run/hits fresh-run/work/seed fresh-run/results fresh-run/builds/counted/bin; cd fresh-run; cp "$here"/*.py "$here"/*.tsv "$here"/queries.sql .; cp -r "$here"/sql .; export WORK=$PWD/work; server=
trap '[ -z "$server" ] || kill $server 2> /dev/null || true; cp -r results/. "$out/results/" 2> /dev/null || true; rm -rf "$WORK" hits; echo "1 1 main 1 1 1" > "$out/tries.txt"' EXIT
cp "$program" builds/counted/bin/serenedb; cp "$program" "$WORK/seed/serened"; n=${FRESH_THREADS:-$(nproc)} files=${FRESH_FILES:-100} port=${FRESH_PORT:-55433}
step "$(uname -m), $n CPUs, $(free -g | awk '/Mem/ {print $2}') GB, kernel $(uname -r), huge pages $(cat /sys/kernel/mm/transparent_hugepage/enabled), perf $(command -v perf || echo none), paranoid $(cat /proc/sys/kernel/perf_event_paranoid), $(df -h . | awk 'NR==2{print $4}') free, shm $(df -h /dev/shm | awk 'NR==2{print $4}')"; lscpu | grep -E "Model name|Thread|NUMA node" || true
if [ -n "${FRESH_HITS:-}" ]; then for i in $(seq 0 $((files - 1))); do ln -s "$FRESH_HITS/hits_$i.parquet" hits/; done; else seq 0 $((files - 1)) | xargs -P 16 -I{} curl -sSf --retry 5 -o hits/hits_{}.parquet https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_{}.parquet; fi; step "$(ls hits | wc -l) files, $(du -shL hits | cut -f1)"
"$WORK/seed/serened" "$WORK/loaded" --listen=postgres://127.0.0.1:$port --cpu_threads=$n > results/load.log 2>&1 & server=$!
{ sed "s#{{files}}#[$(ls "$PWD"/hits/*.parquet | sed "s/.*/'&'/" | paste -sd,)]#" sql/load.sql; echo; echo "ALTER TABLE hits RESET (compaction_interval);"; } > results/load.sql
step "$(SETTLE=1 ASK='SELECT count(*) FROM hits' python3 load.py $port sql/create.sql results/load.sql | paste -sd' ') rows, $(ls "$WORK"/loaded/segments/*.col | wc -l) segments"; kill $server; wait $server || true; server=; rm -rf hits
export PIN=$([ $n -lt $(nproc) ] && echo 1 || echo 0); counts=(main:SIX_GUESS=off budgets:SIX_GUESS=off,SIX_COUNT=c freed:SIX_GUESS=off,SIX_COUNT=b numbered:SIX_GUESS=off,SIX_COUNT=bi) follows=(main:SIX_GUESS=off both:SIX_GUESS=bytes3/8os,SIX_SHARE=1 bothw:SIX_GUESS=bytes3/8osw,SIX_SHARE=1)
step "on main: used memory counted in larger steps per CPU (budgets), freed memory too (freed), and the numbers of blocks per thread too (numbered)"
ONLY="${FRESH_ONLY:-^(Q1[368]|Q3[23])$}" python3 path.py "$WORK/loaded" path.tsv $n ${FRESH_ROUNDS:-12} ${FRESH_RUNS:-6} "${counts[@]}" | tee results/counts.txt; mv results/path.tsv results/counts.tsv
step "threads that follow the others to 64 partitions at their next chunk (bothw)"
ONLY="${FRESH_OTHERS:-^(Q13|visits|users|different|pages)}" python3 path.py "$WORK/loaded" path.tsv $n ${FRESH_FEWER:-10} ${FRESH_RUNS:-6} "${follows[@]}" | tee results/follows.txt; mv results/path.tsv results/follows.tsv
step "finished"
