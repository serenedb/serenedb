#!/bin/bash
# cloud.sh <out> <serened with the timeline and the switches>: where is the border between 16 and 64 partitions, in bytes of a partition's merged table? On a machine of the cloud workflow, started in a folder on its data disk: loads the 100 files of ClickBench, then main | never divided | divided above 2, 3, 4, 6 and 8 MB, with all CPUs and with half of them: 20 statements around the border, then the grid (ten kinds of GROUP BY that step over the border). What it found goes to <out>
# From outside: BORDER_FILES (100), BORDER_HITS (a folder that has them), BORDER_COUNTS, BORDER_STEPS, BORDER_KINDS, BORDER_ONLY, BORDER_SERVERS (2)
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd); out=$1 program=$(readlink -f "$2"); mkdir -p "$out/results"; exec > >(tee "$out/run.log") 2>&1; step() { echo "=== $(date -u +%T) $*"; }
rm -rf border-run; mkdir -p border-run/hits border-run/work/seed border-run/results/near border-run/results/grid border-run/builds/probe/bin; cd border-run; cp "$here"/*.py "$here"/*.tsv "$here"/queries.sql "$here"/share .; cp -r "$here"/sql .; export WORK=$PWD/work; server=
trap '[ -z "$server" ] || kill $server 2> /dev/null || true; cp -r results/. "$out/results/" 2> /dev/null || true; rm -rf "$WORK" hits; echo "1 1 main 1 1 1" > "$out/tries.txt"' EXIT
cp "$program" builds/probe/bin/serenedb; cp "$program" "$WORK/seed/serened"; n=$(nproc) files=${BORDER_FILES:-100} port=${BORDER_PORT:-55433}; counts=${BORDER_COUNTS:-$n $((n / 2))}
step "$(uname -m), $n CPUs, $(free -g | awk '/Mem/ {print $2}') GB, kernel $(uname -r), $(df -h . | awk 'NR==2{print $4}') free, shm $(df -h /dev/shm | awk 'NR==2{print $4}')"; lscpu | grep -E "Model name|Thread|NUMA node|L2|L3" || true
if [ -n "${BORDER_HITS:-}" ]; then for i in $(seq 0 $((files - 1))); do ln -s "$BORDER_HITS/hits_$i.parquet" hits/; done; else seq 0 $((files - 1)) | xargs -P 16 -I{} curl -sSf --retry 5 -o hits/hits_{}.parquet https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_{}.parquet; fi; step "$(ls hits | wc -l) files, $(du -shL hits | cut -f1)"
"$WORK/seed/serened" "$WORK/loaded" --listen=postgres://127.0.0.1:$port > results/load.log 2>&1 & server=$!
{ sed "s#{{files}}#[$(ls "$PWD"/hits/*.parquet | sed "s/.*/'&'/" | paste -sd,)]#" sql/load.sql; echo; echo "ALTER TABLE hits RESET (compaction_interval);"; } > results/load.sql
step "$(SETTLE=1 ASK='SELECT count(*) FROM hits' python3 load.py $port sql/create.sql results/load.sql | paste -sd' ') rows, $(ls "$WORK"/loaded/segments/*.col | wc -l) segments"; kill $server; wait $server || true; server=; rm -rf hits
share=$(cat share); sides=(main:SIX_GUESS=off never:SIX_GUESS=early99/8o); for b in 2 3 4 6 8; do sides+=("b$b:SIX_GUESS=bytes$b/8os,SIX_SHARE=$share"); done; step "sides: ${sides[*]}"
for c in $counts; do
  pin=$([ $c -lt $n ] && echo 1 || echo 0)
  ONLY="${BORDER_ONLY:-}" PIN=$pin RESULTS=results/near CHUNK=10 python3 turns.py "$WORK/loaded" near.tsv $c ${BORDER_SERVERS:-2} 2 5 "${sides[@]}" | tee results/near-$c.txt
  step "$c threads: the grid"; KINDS="${BORDER_KINDS:-}" STEPS=${BORDER_STEPS:-.1,.35,.6,.85,1.2,1.6,2.5} PLAIN= PIN=$pin python3 grid.py "$WORK/loaded" $c results/grid-$c.tsv
  PIN=$pin RESULTS=results/grid python3 turns.py "$WORK/loaded" results/grid-$c.tsv $c ${BORDER_SERVERS:-2} 2 5 "${sides[@]}" | tee results/grid-$c.txt
done
step "finished"
