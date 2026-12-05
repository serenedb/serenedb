#!/bin/bash

set -uo pipefail

WORKSPACE="${WORKSPACE:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)}"
cd "$WORKSPACE"
BASE="${1:-origin/main}"
shift

head=$(git rev-parse HEAD)
git fetch -q --no-tags --depth=1000 origin main "$head"
if [[ "$BASE" == last-nightly ]]; then
	BASE=$(python3 scripts/ci/ci.py bench-baseline)
	if [[ -n "$BASE" ]]; then
		git fetch -q --no-tags --depth=1 origin "$BASE" || exit 1
	else
		echo "no earlier nightly benchmarked main: comparing $head with itself"
		BASE=$head
	fi
fi
base=$(git merge-base "$BASE" HEAD) || exit 1
mkdir -p out
scripts=$(mktemp -d)
trap 'rm -rf "$scripts"' EXIT
cp -a scripts/ci "$scripts/"

digest() {
	rm -f "out/bench-$1.env"
	GITHUB_OUTPUT="$WORKSPACE/out/bench-$1.env" ./scripts/ci/build_bundle.sh bench >&2 || return 1
	sed -n 's/^digest=//p' "out/bench-$1.env"
}

echo "building $head, or reusing its bundle"
head_digest=$(digest head)
[[ -n "$head_digest" ]] || exit 1
base_digest=$head_digest
if [[ "$base" != "$head" ]]; then
	echo "building the merge base $base with the build scripts and image of $head, or reusing its bundle"
	git checkout -q --force "$base" && git submodule update -q --init --force --recursive || exit 1
	cp -a "$scripts/ci/." scripts/ci/
	base_digest=$(digest base)
	git checkout -q --force "$head" && git submodule update -q --init --force --recursive || exit 1
	[[ -n "$base_digest" ]] || exit 1
fi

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
