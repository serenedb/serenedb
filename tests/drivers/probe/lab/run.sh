#!/bin/bash
# run.sh: ClickBench's columns, texts too, in the order of the table and in random order, then random keys: main 6d39cd87d5, #5766 (21ed9d0ac1) and the new table (it is in both programs), in turns. One thread alone on its core, then all threads through the real operator.
# "warm": every chunk lies in the cache before a table gets it, as in the engine.
# From outside: LAB_SOME (threads, 16), LAB_SCALE (rows of random keys with threads, 2), LAB_ROUNDS (7), LAB_GEN, LAB_LIGHT=1 for a try with few rows. The workflow has variables of its own, SCALE is one of them
set -euo pipefail
step() { echo "=== $(date -u +%T) $*"; }
mkdir -p results; export LAB_GEN=${LAB_GEN:-8}; rounds=${LAB_ROUNDS:-7} some=${LAB_SOME:-16} scale=${LAB_SCALE:-2} rows=20000000; [ -z "${LAB_LIGHT:-}" ] || { rounds=1 scale=0.05 rows=300000; }
two() {
  local name=$1 cpu=$2; shift 2; local turns=$PWD/turns-$name i=0; rm -f $turns
  for v in main 5766; do bin/$v.run bench-micro packed_key_agg --turns $turns 2 $i --cpus $cpu --rounds $rounds --tsv results/$name.$v.tsv "$@" > results/$name.$v.txt 2>&1 & i=$((i + 1)); done
  wait; rm -f $turns; grep -h "WRONG\|doesn't come\|lab:\|terminat" results/$name.*.txt || true; step "$name done, $(grep -c '|' results/$name.main.txt) and $(grep -c '|' results/$name.5766.txt) lines"
}
real=(--list none --columns columns --only /count --warm --real-rows $rows) most=SearchPhrase,URL,UserID+SearchPhrase,UserID,RegionID+UserID,ClientIP,WatchID+ClientIP few=UserID,RegionID+UserID,ClientIP,WatchID+ClientIP,SearchPhrase
two one 4 "${real[@]}" --real $most --tables single,fresh_calls,fresh
two many 0 "${real[@]}" --real $most --tables ours,fresh_calls,fresh --threads $some
two onerandom 4 "${real[@]}" --real $few --shuffle --tables single,fresh_calls,fresh
two manyrandom 0 "${real[@]}" --real $few --shuffle --tables ours,fresh_calls,fresh --threads $some
two keys 4 --list basic,i64/1/count,i64/runs/count,i64/300k/count,text/1m/count --scale $([ -z "${LAB_LIGHT:-}" ] && echo 1 || echo 0.05) --tables single,fresh_calls,fresh --warm
two keysmany 0 --list large --scale $scale --tables ours,fresh_calls,fresh --threads $some --warm
python3 ms.py results "one=ClickBench, one thread" "many=ClickBench, $some threads" "onerandom=The same rows in random order, one thread" "manyrandom=Random order, $some threads" "keys=Random keys, one thread" "keysmany=Random keys, $some threads" > results/ms.md; cat results/ms.md
