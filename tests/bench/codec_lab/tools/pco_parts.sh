#!/usr/bin/env bash
# pco_parts.sh <out dir> <file>...: pcodec sizes per delta/mode variant (no timing), all files at once.
set -uo pipefail
out=$1
shift
PCO=/home/mbkkt/projects/pcodec-pcodec/target/release/pcodec
CODECS=pco:delta=NoOp:mode=Classic,pco:delta=NoOp,pco:delta=Consecutive@1:mode=Classic,pco:delta=Consecutive@2:mode=Classic,pco:delta=Lookback:mode=Classic,pco:delta=NoOp:mode=Dict,pco:chunk-n=122880,pco:level=4:delta=NoOp:mode=Classic
for f in "$@"; do
	name=$(basename "$(dirname "$f")")__$(basename "$f" .parquet)
	(
		$PCO bench -i "$f" --codecs "$CODECS" --dtypes all_including_8_bit --iters 1 --no-decompress \
			--results-csv "$out/$name.csv" >"$out/$name.log" 2>&1
		echo "$name rc=$?"
	) &
done
wait
