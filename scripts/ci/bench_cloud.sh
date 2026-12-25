#!/bin/bash

set -uo pipefail

WORKSPACE="${WORKSPACE:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)}"
cd "$WORKSPACE"
digest="$1"
benchmark="$2"
scale="$3"
storage="$4"
machine="$5"

case "$benchmark" in
tpch | tpcds)
	SDB_STORE_RESULTS=false SDB_BENCH_PREFIX="bench/cloud/$benchmark" SDB_RUN_ID="${SDB_RUN_ID:-manual}-$scale-$machine" \
		exec ./scripts/ci/bench.sh "$digest" "" "" --test "bench:$benchmark" --bench-scale "$benchmark=$scale" \
		--no-bench-pin --no-bench-tune --bench-loads 1
	;;
clickbench) key="$storage-$machine" ;;
search-benchmark-game) key="$machine" ;;
*) key="$scale-$machine" ;;
esac

bundle=$(python3 scripts/ci/ci.py fetch --config bench --arch "$(uname -m)" --digest "$digest") || exit 1
sudo apt-get -o Acquire::Retries=5 -qq update &&
	sudo DEBIAN_FRONTEND=noninteractive apt-get -o Acquire::Retries=5 -qq install -y \
		postgresql-client wget jq python3-venv make bzip2 >/dev/null ||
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
result="$out/bench/$benchmark/result.json"
if ((rc == 0)) && [[ -f "$result" && "${GITHUB_ACTIONS:-false}" == true && -n "${SDB_STORE_S3:-${SDB_STORE_HOST:-}}" ]]; then
	python3 scripts/ci/ci.py upload "$result" "bench/cloud/$benchmark/$(date -u +%F)/${SDB_RUN_ID:-manual}-$key.json" ||
		echo "warning: the result did not reach the store" >&2
fi
exit $rc
