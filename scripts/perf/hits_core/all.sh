#!/usr/bin/env bash
set -uo pipefail
if [ $# -lt 1 ] || [ $# -gt 2 ]; then
	echo "usage: all.sh <validate|full> [phases]" >&2
	exit 2
fi
MODE=$1
PHASES=${2:-}
source "$(dirname "$0")/lib.sh"
if [ "$MODE" = validate ]; then
	ROUNDS=${HB_ROUNDS:-1}
else
	ROUNDS=${HB_ROUNDS:-3}
fi

snapshot() {
	{
		echo "=== $1 $(date '+%F %T')"
		uptime
		top -b -n 2 -d 1 -o %CPU | awk '/^top -/{n++} n == 2' | head -20
	} >>"$HB_OUT/load.log"
}

for r in $(seq 1 "$ROUNDS"); do
	if [ $((r % 2)) -eq 1 ]; then
		order=(main branch)
	else
		order=(branch main)
	fi
	for side in "${order[@]}"; do
		snapshot "$side round $r"
		echo "=== $side round $r $(date +%T)"
		HB_ROUND=$r bash "$HB_DIR/run.sh" "$side" "$MODE" ${PHASES:+"$PHASES"} >"$HB_OUT/${MODE}_$side.r$r.log" 2>&1
		echo "exit $? $(date +%T)"
		tail -2 "$HB_OUT/${MODE}_$side.r$r.log"
	done
	if [ "${HB_SMALL:-1}" = 1 ]; then
		snapshot "small round $r"
		echo "=== small round $r $(date +%T)"
		HB_ROUND=$r bash "$HB_DIR/small_all.sh" "$MODE" >"$HB_OUT/${MODE}_small.r$r.log" 2>&1
		echo "exit $? $(date +%T)"
	fi
done
python3 "$HB_DIR/compare.py" "$MODE" "$HB_RESULTS" | tee "$HB_OUT/${MODE}_compare.txt"
