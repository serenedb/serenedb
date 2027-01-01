#!/bin/bash
# round.sh <out dir> <rounds> <cpu> <folder with *.run> [names]: lookups, one chunk of a GROUP BY and filling with fresh keys, every program in turns, main twice, every second round backwards
o=$1 r=$2 c=$3 b=$4; names=${5:-$(cd "$b" && ls *.run | sed 's/\.run$//' | grep -v '^main$' | tr '\n' ' ')}; mkdir -p "$o"
for i in $(seq "$r"); do
  l="main $names again"; [ $((i % 2)) = 1 ] || l=$(echo $l | tr ' ' '\n' | tac | tr '\n' ' ')
  for x in $l; do p=$x; [ $x = again ] && p=main
    taskset -c "$c" "$b/$p.run" bench-micro packed_key_agg --benchmark_filter="${FILTER:-^(look_up|group|fill)/}" --benchmark_min_time=0.01s 2> /dev/null | grep -E "^(look_up|group|fill)/" >> "$o/$x.txt"; done; echo "$(date +%T) round $i"
done
