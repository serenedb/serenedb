#!/bin/bash

set -uo pipefail

WORKSPACE="${WORKSPACE:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)}"
cd "$WORKSPACE"
digest="$1"
benchmark="$2"
scale="$3"
storage="$4"
machine="$5"
store=false
day=$(date -u +%F)
case "$benchmark" in
clickbench) label="$storage" ;;
*) label="$scale" ;;
esac
name="bench/cloud/$benchmark/$day/${SDB_RUN_ID:-manual}-$label-$machine"

upload_report() {
	local kind
	for kind in comparison rows cost; do
		[[ -f "$1/$kind.json" ]] || continue
		python3 scripts/ci/ci.py upload "$1/$kind.json" "$name-$kind.json" || echo "warning: the $kind did not reach the store" >&2
	done
}

job_cost() {
	python3 scripts/ci/bench_report.py cost --benchmark "$benchmark" --label "$label" --machine "$machine" \
		--out out/bench-cloud || echo "warning: the cost of this job is unknown" >&2
	! $store || upload_report out/bench-cloud
}
trap job_cost EXIT

bundle=$(python3 scripts/ci/ci.py fetch --config bench --arch "$(uname -m)" --digest "$digest") || exit 1
sudo apt-get -o Acquire::Retries=5 -qq update &&
	sudo DEBIAN_FRONTEND=noninteractive apt-get -o Acquire::Retries=5 -qq install -y \
		postgresql-client wget jq python3-venv python3-yaml make bzip2 >/dev/null ||
	exit 1
if jq -e --arg machine "$machine" '.benchmarks.clickbench | index($machine)' scripts/ci/bench_machines.json >/dev/null; then
	sudo fallocate -l 16G /swapfile && sudo chmod 600 /swapfile && sudo mkswap /swapfile >/dev/null &&
		sudo swapon /swapfile &&
		sudo DEBIAN_FRONTEND=noninteractive apt-get -o Acquire::Retries=5 -qq install -y earlyoom >/dev/null &&
		sudo systemctl enable --now earlyoom ||
		exit 1
fi
out=out/bench-cloud
mkdir -p "$out"
lscpu >"$out/lscpu.txt"
sudo sysctl -w kernel.perf_event_paranoid=1
case "$benchmark" in
tpch) items="uk=full tpch=10 ssb=sf10 mgbench=full taxi=8 coffeeshop=50m jsonbench=10m" ;;
*) items="$benchmark=$scale" ;;
esac
rc=0
for item in $items; do
	export SDB_CYCLE_LOADS=4 SDB_CYCLES=3
	case "$item" in
	jsonbench=*) export SDB_CYCLE_LOADS=2 ;;
	clickbench=large) export SDB_CYCLE_LOADS=2 SDB_CYCLES=4 ;;
	clickbench=*) export SDB_CYCLE_LOADS=1 SDB_CYCLES=5 ;;
	esac
	python3 scripts/ci/test.py --build-dir "$bundle" --config bench --suite bench --test "bench:${item%%=*}" \
		--bench-published --bench-scale "$item" --bench-entry "$storage" --bench-ref "${SDB_BENCH_REF:-}" \
		--bench-machine "$machine" --out "$out/${item%%=*}" || rc=1
done
exit $rc
