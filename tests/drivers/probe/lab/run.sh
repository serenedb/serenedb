#!/bin/bash
# run.sh <real|first|rest>: three tables in turns, main 6d39cd87d5, #5766 (21ed9d0ac1) and the new one (it is in both programs, the second time shows the noise).
# real: columns of ClickBench; first: random keys; both with one thread alone on its core and with all threads through the real operator; rest: everything else with one thread.
# From outside: SOME (threads of the second part, 16), SCALE (rows there, 2), ROUNDS (7), LAB_GEN, LIGHT=1 for a try with few rows
set -euo pipefail
step() { echo "=== $(date -u +%T) $*"; }
mkdir -p results; export LAB_GEN=${LAB_GEN:-8} NOTEXT=fresh,fresh_calls; rounds=${ROUNDS:-7} some=${SOME:-16} scale=${SCALE:-2}; few=; [ -z "${LIGHT:-}" ] || { rounds=1; few="--rows 300000"; }
two() {
  local name=$1 cpu=$2; shift 2; local turns=$PWD/turns-$name; rm -f $turns
  for x in "main 0" "5766 1"; do local v=${x% *} me=${x#* }
    bin/$v.run bench-micro packed_key_agg --turns $turns 2 $me --cpus $cpu --rounds $rounds --no-text $NOTEXT --tsv results/$name.$v.tsv "$@" $few > results/$name.$v.txt 2>&1 &
  done
  wait; rm -f $turns; grep -h "WRONG\|doesn't come\|lab:" results/$name.*.txt || true
  python3 table.py "$name" main=results/$name.main.tsv:$t "#5766=results/$name.5766.tsv:$t" "new, calls=results/$name.main.tsv:fresh_calls" new=results/$name.main.tsv:fresh "new again=results/$name.5766.tsv:fresh" > results/$name.md || echo "no table for $name"
  step "$name done, $(grep -c '|' results/$name.main.txt) and $(grep -c '|' results/$name.5766.txt) lines"
}
case $1 in
first)
  t=single; two basic 4 --list basic --tables single,fresh,fresh_calls; cat results/basic.md
  t=ours; two threads 0 --list large --tables ours,fresh,fresh_calls --threads $some --scale $scale; cat results/threads.md;;
real)
  t=single; two real 4 --list none --columns columns --only /count --tables single,fresh,fresh_calls
  t=ours; two threadsreal 0 --list none --columns columns --only /count --tables ours,fresh,fresh_calls --threads $some;;
rest)
  t=single; two rest 4 --list rest --tables single,fresh,fresh_calls;;
esac
step "$1 finished"
