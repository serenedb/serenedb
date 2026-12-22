#!/usr/bin/env bash
# pco_sizes.sh <out dir> <codecs> <file>...: pcodec sizes only (no timing), every file at once.
set -uo pipefail
out=$1
codecs=$2
shift 2
PCO=/home/mbkkt/projects/pcodec-pcodec/target/release/pcodec
for f in "$@"; do
	name=$(basename "$(dirname "$f")")__$(basename "$f" .parquet)
	(
		$PCO bench -i "$f" --codecs "$codecs" --dtypes all_including_8_bit --iters 1 --no-decompress \
			--results-csv "$out/$name.csv" >"$out/$name.log" 2>&1
		echo "$name rc=$?"
	) &
done
wait
