#!/bin/bash

set -uo pipefail

WORKSPACE="${WORKSPACE:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)}"
cd "$WORKSPACE"
digest="$1"
benchmark="$2"
scale="$3"
storage="$4"
machine="$5"

if [[ "$benchmark" != clickbench ]]; then
	SDB_STORE_RESULTS=false SDB_BENCH_PREFIX="bench/cloud/$benchmark" SDB_RUN_ID="${SDB_RUN_ID:-manual}-$scale-$machine" \
		exec ./scripts/ci/bench.sh "$digest" "" "" --test "bench:$benchmark" --bench-scale "$benchmark=$scale" \
		--no-bench-pin --no-bench-tune --bench-loads 1
fi

bundle=$(python3 scripts/ci/ci.py fetch --config bench --arch "$(uname -m)" --digest "$digest") || exit 1
sudo apt-get -o Acquire::Retries=5 -qq update &&
	sudo DEBIAN_FRONTEND=noninteractive apt-get -o Acquire::Retries=5 -qq install -y postgresql-client wget >/dev/null ||
	exit 1
rm -rf out/clickbench
git clone -q --depth 1 --filter=blob:none --sparse --branch "${SDB_CLICKBENCH_REF:-main}" \
	https://github.com/serenedb/ClickBench.git out/clickbench || exit 1
git -C out/clickbench sparse-checkout set lib duckdb serenedb-parquet "$storage" || exit 1
mkdir -p out/bench-cloud
sudo fallocate -l 16G /swapfile && sudo chmod 600 /swapfile && sudo mkswap /swapfile >/dev/null &&
	sudo swapon /swapfile &&
	sudo DEBIAN_FRONTEND=noninteractive apt-get -o Acquire::Retries=5 -qq install -y earlyoom >/dev/null &&
	sudo systemctl enable --now earlyoom ||
	exit 1
name="clickbench-$storage-$machine"
(cd "out/clickbench/$storage" && SERENED_BIN="$bundle/bin/serened" ./benchmark.sh) 2>&1 | tee "out/bench-cloud/$name.log"
rc=${PIPESTATUS[0]}
python3 scripts/ci/clickbench_result.py --log "out/bench-cloud/$name.log" --entry "out/clickbench/$storage" \
	--machine "$machine" --out "out/bench-cloud/$name.json" || rc=1
if ((rc == 0)) && [[ "${GITHUB_ACTIONS:-false}" == true && -n "${SDB_STORE_S3:-${SDB_STORE_HOST:-}}" ]]; then
	python3 scripts/ci/ci.py upload "out/bench-cloud/$name.json" \
		"bench/cloud/clickbench/$(date -u +%F)/${SDB_RUN_ID:-manual}-$storage-$machine.json" ||
		echo "warning: the result did not reach the store" >&2
fi
exit $rc
