#!/bin/bash
# run.sh: few rows of a dictionary are hashed alone, on the machine that has just loaded the hits. Both sides are the same program,
# "main" hashes a whole dictionary as soon as one of its texts is asked for. A step that would begin after 36 minutes is left out.
set -uo pipefail
cd "$PROBE_WORK" || exit 1
mkdir -p run results
n=$(nproc) begun=$SECONDS
step() { echo "=== $(date -u +%T) $*"; }
main="main=$PROBE_SIDES/main/serened;HASHES_ALL=1" new="new=$PROBE_SIDES/new/serened"
all() {
	local what=$1 t=$2 r=$3 o=$4 w=$5 file=$6
	if [ $((SECONDS - begun)) -gt "${PROBE_SECONDS:-2160}" ]; then
		step "$what, $t: no time left"
		return
	fi
	[ -z "${QUICK:-}" ] || t=8 r=1 o=1 w=1
	step "$what, $t"
	WARM=$w ROUNDS=$o python3 modes.py "$PROBE_DB" "$t" "$r" "$file" "$main" "$new"
}
step "$(lscpu | sed -n 's/^Model name: *//p'), $n CPUs, $(free -g | awk '/^Mem/{print $2}') GB, load $(cut -d' ' -f1-3 /proc/loadavg)"
all "statements that hash texts" 16 7 2 2 hash.tsv
all "all queries" 16 7 2 2 places.tsv
all "statements that hash texts" 1 2 1 1 hash.tsv
all "all queries" 1 2 1 1 places.tsv
[ "$n" -le 16 ] || all "statements that hash texts" "$n" 5 2 2 hash.tsv
[ "$n" -le 16 ] || all "all queries" "$n" 5 2 2 places.tsv
step "finished"
cp -r results/. "$PROBE_OUT/"
