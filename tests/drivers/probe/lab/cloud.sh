#!/bin/bash
# cloud.sh <out> <main's serened> <the serened to check>: random statements on random tables, the answers of both programs compared; as many testers side by side as a third of the CPUs, each with its own seeds
set -uo pipefail
here=$(cd "$(dirname "$0")" && pwd)
out=$1
mkdir -p "$out"
exec > >(tee "$out/run.log") 2>&1
step() { echo "=== $(date -u +%T) $*"; }
trap 'cp -r runs "$out/" 2>/dev/null; echo "1 1 main 1 1 1" >"$out/tries.txt"' EXIT
rm -rf odd && mkdir -p odd/main odd/now odd/lab/runs odd/runs
cp "$2" odd/main/serened
cp "$3" odd/now/serened
cp "$here"/*.py odd/lab/
cd odd || exit 1
export ODD_DIR=${ODD_DIR:-/dev/shm/odd}
mkdir -p "$ODD_DIR"
testers=${ODD_TESTERS:-$(($(nproc) / 3))}
seconds=${ODD_SECONDS:-480}
base=${ODD_BASE:-1000000}
step "$(uname -m), $(nproc) CPUs, $(free -g | awk '/Mem/ {print $2}') GB, $testers testers for $seconds seconds; main $(sha256sum main/serened | cut -c1-12), now $(sha256sum now/serened | cut -c1-12)"
for i in $(seq "$testers"); do
	t=odd.py
	((i % 2)) || t=odd2.py
	timeout $((seconds + 300)) python3 "lab/$t" now/serened main/serened $((base + i * 1000 + RANDOM % 2)) "$seconds" >"runs/$i-$t.txt" 2>&1 &
done
wait $(jobs -p)
step "testers ended"
for t in odd.py odd2.py; do
	tail -qn 1 runs/*-$t.txt | sed -n 's/^next seed [0-9]*: \([0-9]*\) tables, \([0-9]*\) statements, \([0-9]*\) bad, \([0-9]*\) with an error$/\1 \2 \3 \4/p' |
		awk -v t=$t '{n++; a += $1; b += $2; c += $3; d += $4} END {printf "%s: %d testers, %d tables, %d statements, %d bad, %d with an error\n", t, n, a, b, c, d}'
done
echo "testers without a last line: $(grep -L '^next seed' runs/*.txt | wc -l)"
grep -h "DIFFERS\|CRASH\|SETUP\|Traceback\|server died" runs/*.txt | cut -c1-600 | head -40
step "finished"
