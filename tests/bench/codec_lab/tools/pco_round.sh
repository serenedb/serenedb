#!/usr/bin/env bash
# pco_round.sh <out dir> <file>...: pcodec bench over each Parquet file, 12 at a time, each pinned to one L3 group.
set -uo pipefail
out=$1
shift
mkdir -p "$out"
PCO=/home/mbkkt/projects/pcodec-pcodec/target/release/pcodec
i=0
for f in "$@"; do
	cpu=$(((i % 12) * 8))
	name=$(basename "$(dirname "$f")")__$(basename "$f" .parquet)
	(
		taskset -c $cpu $PCO bench -i "$f" --codecs pco,pco:level=4,openzl,zstd:level=3 --dtypes all_including_8_bit \
			--iters 3 --results-csv "$out/$name.csv" >"$out/$name.log" 2>&1
		echo "$name rc=$?"
	) &
	i=$((i + 1))
	if [ $((i % 12)) -eq 0 ]; then wait; fi
done
wait
