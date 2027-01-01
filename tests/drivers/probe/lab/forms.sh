#!/bin/bash
# forms.sh <out dir> <rounds> <cpu> <main's program> <program with LAB_FORM> [forms, "0 1 2 3 4 5 6 7"]: look_up and group of the real hash table, every form and main twice, in turns
o=$1 r=$2 c=$3 m=$4 p=$5 f=${6:-0 1 2 3 4 5 6 7}; mkdir -p "$o"
run() { LAB_FORM=$2 taskset -c "$c" "$3" bench-micro packed_key_agg --benchmark_filter="${FILTER:-^(look_up|group)/}" --benchmark_min_time=0.01s 2> /dev/null | grep -E "^(look_up|group)/" >> "$o/$1.txt"; }
for i in $(seq "$r"); do
  l="main $(for x in $f; do echo "form$x"; done) again"; [ $((i % 2)) = 1 ] || l=$(echo $l | tr ' ' '\n' | tac | tr '\n' ' ')
  for x in $l; do case $x in form*) run $x ${x#form} "$p";; *) run $x 0 "$m";; esac; done; echo "$(date +%T) round $i"
done
