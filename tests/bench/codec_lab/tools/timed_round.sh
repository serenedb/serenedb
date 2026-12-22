#!/usr/bin/env bash
# timed_round.sh <out csv> <tables globs, comma separated> [extra codec_lab args]: one timed bench round, 12 workers,
# one per L3 group.
set -euo pipefail
out=$1
tables=$2
shift 2
exec /home/mbkkt/serenedb-scan/build_perf/bin/serenedb-bench-micro codec_lab --corpus /home/mbkkt/data/codec/corpus \
	--tables "$tables" --timed --cpus 0,8,16,24,32,40,48,56,64,72,80,88 --out "$out" "$@"
