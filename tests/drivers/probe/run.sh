#!/bin/bash
# run.sh: how serenedb/serenedb#5233 chooses between counting first and main's way, on the machine that has just loaded the hits.
# Sides: main, count (always counts first), rule (chooses, and says what its looks saw). A step that would begin after 36 minutes is left out.
set -uo pipefail
cd "$PROBE_WORK" || exit 1
mkdir -p run sql results
n=$(nproc) begun=$SECONDS
step() { echo "=== $(date -u +%T) $*"; }
main="main=$PROBE_SIDES/main/serened" count="count=$PROBE_SIDES/count/serened;WAY=c" rule="rule=$PROBE_SIDES/rule/serened;RULE_LOG=1"
if [ "$n" -gt 16 ]; then threads="$n 48 16 4 2 1" few="$n 16 2 1"; else threads="16 8 4 2 1" few="16 8 2 1"; fi
[ -z "${QUICK:-}" ] || threads=8 few=8 n=8
all() {
	local what=$1 list=$2 data=$3 file=$4 t r o w
	shift 4
	for t in $list; do
		if [ "$t" -gt "$n" ]; then continue; fi
		if [ $((SECONDS - begun)) -gt "${PROBE_SECONDS:-2160}" ]; then
			step "$what, $t: no time left"
			continue
		fi
		r=5 o=2 w=2
		if [ "$t" -le 4 ] || [ -n "${QUICK:-}" ]; then r=2 o=1 w=1; fi
		step "$what, $t"
		WARM=$w ROUNDS=$o python3 modes.py "$data" "$t" "$r" "$file" "$@"
	done
}
step "$(lscpu | sed -n 's/^Model name: *//p'), $n CPUs, $(free -g | awk '/^Mem/{print $2}') GB, load $(cut -d' ' -f1-3 /proc/loadavg)"
binary=$PROBE_SIDES/main/serened
for data in uniform-data rare-data cases begins; do python3 $data.py "$binary"; done
all "counted queries, 100M rows" "$threads" "$PROBE_DB" counted.tsv "$main" "$count" "$rule"
all "the shapes" "$few" run/cases-data sql/cases.tsv "$main" "$count" "$rule"
all "a small share of rare keys" "$few" run/rare-data rare.tsv "$main" "$count" "$rule"
all "frequent keys beside rare ones" "$few" run/uniform-data skew.tsv "$main" "$count" "$rule"
all "number of keys" "$few" run/uniform-data groups.tsv "$main" "$count" "$rule"
all "a filter leaves out most" "$few" run/cases-data filtered.tsv "$main" "$count" "$rule"
all "unlike beginnings" "$few" run/begins-data sql/begins.tsv "$main" "$count" "$rule"
all "equally frequent keys" "$few" run/uniform-data uniform.tsv "$main" "$count" "$rule"
all "large limits" "$n 2" "$PROBE_DB" limits.tsv "$main" "$rule"
step "finished"
cp -r results/. "$PROBE_OUT/"
