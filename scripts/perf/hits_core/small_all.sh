#!/usr/bin/env bash
set -uo pipefail
if [ $# -ne 1 ]; then
	echo "usage: small_all.sh <validate|full>" >&2
	exit 2
fi
MODE=$1
source "$(dirname "$0")/lib.sh"
for side in main branch; do
	rm -f "$(out_dir "$side" "$MODE")/small.tsv"
done
read -ra readers_kinds <<<"${HB_SMALL_READERS:-none column index}"
read -ra pks <<<"${HB_SMALL_PKS:-pk nopk}"
read -ra ops <<<"${HB_SMALL_OPS:-insert update delete upsert replace merge}"
n=0
for readers in "${readers_kinds[@]}"; do
	for pk in "${pks[@]}"; do
		for op in "${ops[@]}"; do
			if [ "$pk" = nopk ] && { [ "$op" = upsert ] || [ "$op" = replace ]; }; then
				continue
			fi
			if [ $((n % 2)) -eq 0 ]; then
				order=(main branch)
			else
				order=(branch main)
			fi
			n=$((n + 1))
			for side in "${order[@]}"; do
				bash "$HB_DIR/cell.sh" "$side" "$MODE" "$pk" "$op" "$readers" 2>&1 | tail -1
			done
		done
	done
done
