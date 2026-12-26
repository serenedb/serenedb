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
[[ "${GITHUB_ACTIONS:-false}" == true && -n "${SDB_STORE_S3:-${SDB_STORE_HOST:-}}" ]] && store=true
day=$(date -u +%F)
case "$benchmark" in
clickbench) label="$storage" ;;
*) label="$scale" ;;
esac
run="${SDB_RUN_ID:-manual}-$label-$machine"
name="bench/cloud/$benchmark/$day/$run"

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

case "$benchmark" in
tpch | tpcds)
	SDB_STORE_RESULTS=false SDB_BENCH_PREFIX="bench/cloud/$benchmark" SDB_RUN_ID="$run" \
		./scripts/ci/bench.sh "$digest" "" "" --test "bench:$benchmark" --bench-scale "$benchmark=$scale" \
		--no-bench-pin --no-bench-tune --bench-loads 1
	rc=$?
	cases="out/test-bench-1of1/bench/$benchmark/cases.jsonl"
	dir="out/bench-cloud/bench/$benchmark"
	if ((rc == 0)) && [[ -f "$cases" ]] && $store; then
		work=$(mktemp -d)
		python3 scripts/ci/bench_report.py history --benchmark "$benchmark" --cases "$cases" --run "$run" \
			--machine "$machine" --label "$label" --work "$work" --out "$dir" || rc=$?
		rm -rf "$work"
		((rc != 0)) || upload_report "$dir"
	fi
	exit $rc
	;;
esac

bundle=$(python3 scripts/ci/ci.py fetch --config bench --arch "$(uname -m)" --digest "$digest") || exit 1
sudo apt-get -o Acquire::Retries=5 -qq update &&
	sudo DEBIAN_FRONTEND=noninteractive apt-get -o Acquire::Retries=5 -qq install -y \
		postgresql-client wget jq python3-venv python3-yaml make bzip2 >/dev/null ||
	exit 1
if [[ "$benchmark" == clickbench ]]; then
	sudo fallocate -l 16G /swapfile && sudo chmod 600 /swapfile && sudo mkswap /swapfile >/dev/null &&
		sudo swapon /swapfile &&
		sudo DEBIAN_FRONTEND=noninteractive apt-get -o Acquire::Retries=5 -qq install -y earlyoom >/dev/null &&
		sudo systemctl enable --now earlyoom ||
		exit 1
fi
out=out/bench-cloud
python3 scripts/ci/test.py --build-dir "$bundle" --config bench --suite bench --test "bench:$benchmark" \
	--bench-published --bench-scale "$benchmark=$scale" --bench-entry "$storage" --bench-ref "${SDB_BENCH_REF:-}" \
	--bench-machine "$machine" --out "$out"
rc=$?
dir="$out/bench/$benchmark"
if ((rc == 0)) && [[ -f "$dir/result.json" ]]; then
	if $store; then
		python3 scripts/ci/ci.py upload "$dir/result.json" "$name.json" || echo "warning: the result did not reach the store" >&2
	fi
	work=$(mktemp -d)
	python3 scripts/ci/bench_report.py compare --benchmark "$benchmark" --result "$dir/result.json" --machine "$machine" \
		--label "$label" --work "$work" --out "$dir" || rc=$?
	rm -rf "$work"
	if ((rc == 0)) && $store; then
		upload_report "$dir"
	fi
fi
exit $rc
