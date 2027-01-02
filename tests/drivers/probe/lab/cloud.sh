#!/bin/bash
# cloud.sh <out> <serened with the timeline and the switches>: when does a GROUP BY go to 64 partitions, and how are they handed over and merged? One program, every side on a server of its own. On a machine of the cloud workflow, started in a folder on its data disk: loads the 100 files of ClickBench, then the way through the statements (path.py). What it found goes to <out>
# From outside: FRESH_FILES (100), FRESH_HITS (a folder that has them), FRESH_ROUNDS (8), FRESH_RUNS (6), FRESH_ONLY, FRESH_THREADS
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
export PIN=$([ $n -lt $(nproc) ] && echo 1 || echo 0); r=${FRESH_ROUNDS:-8} k=${FRESH_RUNS:-6}
go() { step "$1"; ONLY="${FRESH_ONLY:-$3}" python3 path.py "$WORK/loaded" one.tsv $n $r $k "${@:4}" | tee "results/$2.txt"; mv results/path.tsv "results/$2.tsv" 2> /dev/null || true; }
go "ORDER BY ... LIMIT: main | the 2 MB of a thread foreseen at the first eighth of a table | the same question as for everybody else" limits '^Q(12|14|15|16|18|30|31|32|33|35)$' main:SIX_GUESS=off early:SIX_GUESS=bytes3/8oske,SIX_SHARE=p general:SIX_GUESS=bytes3/8oskg,SIX_SHARE=p
go "the plan knows the rows: main | one question with the plan as its source" known '^(Q[4589]|.*minutes and engines)$' main:SIX_GUESS=off one:SIX_GUESS=bytes3/8osk,SIX_SHARE=p
go "behind a filter: serenedb/serenedb#6018 | partitions handed over without reading every piece | and merges that begin with the rows of different threads" filters '^(Q1[013]|visits|users|pages|different)' pr:SIX_GUESS=bytes3/8os,SIX_SHARE=p hand:SIX_GUESS=bytes3/8os,SIX_SHARE=p,SIX_HAND=1 turned:SIX_GUESS=bytes3/8os,SIX_SHARE=p,SIX_HAND=1,SIX_TURN=1
step "finished"
