#!/bin/bash

set -uo pipefail

WORKSPACE="${WORKSPACE:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)}"
cd "$WORKSPACE"
head_digest="$1"
base_digest="$2"
base="$3"
shift 3

out=out/test-bench-1of1
SDB_BENCH_BASELINE="$base_digest" SDB_BENCH_BASE_SHA="$base" \
	./scripts/ci/run_shard.sh bench "$head_digest" 1/1 - --suite bench --bench-base-rev "$base" "$@"
rc=$?
if [[ -f "$out/bench/summary.json" && "${GITHUB_ACTIONS:-false}" == true && -n "${SDB_STORE_HOST:-}" ]]; then
	latest=()
	[[ "${SDB_BENCH_LATEST:-false}" != true ]] || latest=(--latest)
	python3 scripts/ci/ci.py bench-results --dir "$out/bench" --run "$SDB_RUN_ID" "${latest[@]}" ||
		echo "warning: the benchmark results did not reach the store" >&2
fi
exit $rc
