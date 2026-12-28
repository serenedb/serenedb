#!/usr/bin/env bash

set -euo pipefail

BASE_REF="${1:-origin/main}"

git fetch --no-tags origin "${BASE_REF#origin/}" 2>/dev/null || true
changed="$(git diff --name-only "${BASE_REF}...HEAD")"

SQL_DIRS="iresearch/io iresearch/parallel iresearch/runtime iresearch/types iresearch/utils iresearch/vector server/catalog server/execution server/formats server/function server/optimizer server/parser server/planner server/session server/storage"
BUNDLED_DIRS="concurrentqueue dbgen dsdgen linenoise parquet tdigest"
ENGINE_DIRS="abseil-cpp ada brotli fast_float fmt jemalloc jemalloc-cmake llvm-project lz4 postgres-cmake re2 simdjson simdutf snappy zlib-ng zstd $BUNDLED_DIRS"

iresearch=false other_tp=false re2=false croaring=false pg=false duck="" sqlsmith=false everything=false

while IFS= read -r f; do
	[[ -z "$f" ]] && continue
	case "$f" in
	CMakeLists.txt | CMakePresets.json | cmake/* | scripts/ci/build-ubuntu.Dockerfile | scripts/ci/build.bash | \
		scripts/ci/config.sh | scripts/ci/test.py | scripts/ci/run_shard.sh | scripts/ci/testlib/* | \
		tests/drivers/harness/*)
		everything=true
		;;
	esac
	case "$f" in
	third_party/re2 | third_party/re2/* | third_party/abseil-cpp | third_party/abseil-cpp/* | \
		third_party/googletest | third_party/googletest/* | third_party/simdutf | third_party/simdutf/* | \
		third_party/llvm-project | third_party/llvm-project/* | \
		third_party/jemalloc | third_party/jemalloc/* | third_party/jemalloc-cmake | third_party/jemalloc-cmake/* | \
		third_party/CMakeLists.txt)
		re2=true
		;;
	esac
	case "$f" in
	third_party/croaring | third_party/croaring/* | third_party/cmocka | third_party/cmocka/* | \
		third_party/CMakeLists.txt)
		croaring=true
		;;
	esac
	case "$f" in
	third_party/sqllogictest-rs | third_party/sqllogictest-rs/*)
		duck=all
		;;
	esac
	case "$f" in
	iresearch/utils/serializer/version_map.json)
		continue
		;;
	iresearch/* | server/*)
		dir="${f#*/}"
		[[ " $SQL_DIRS " != *" ${f%%/*}/${dir%%/*} "* ]] || sqlsmith=true
		[[ "$f" != iresearch/* ]] || iresearch=true
		[[ "$f" != iresearch/utils/icu/* ]] || re2=true
		continue
		;;
	scripts/codegen/*)
		iresearch=true re2=true sqlsmith=true
		continue
		;;
	tests/iresearch/* | resources/tests/iresearch/*)
		iresearch=true
		continue
		;;
	tests/sqllogic/pg/* | tests/sqllogic/any/pg/*)
		pg=true
		continue
		;;
	tests/sqllogic/duck/* | tests/sqllogic/any/duck/*)
		[[ "$duck" == all ]] || duck=changed
		continue
		;;
	esac

	case "$f" in
	third_party/CMakeLists.txt)
		other_tp=true
		sqlsmith=true
		;;
	third_party/*)
		dir="${f#third_party/}"
		dir="${dir%%/*}"
		other_tp=true
		[[ " $ENGINE_DIRS " != *" $dir "* ]] || sqlsmith=true
		[[ " $BUNDLED_DIRS " != *" $dir "* ]] || re2=true
		;;
	esac
done <<<"$changed"

if [[ "$other_tp" == true ]]; then
	iresearch=true
fi
if [[ "$everything" == true ]]; then
	iresearch=true re2=true croaring=true pg=true duck=all sqlsmith=true
fi

emit() {
	echo "$1=$2"
	if [[ -n "${GITHUB_OUTPUT:-}" ]]; then
		echo "$1=$2" >>"$GITHUB_OUTPUT"
	fi
}
emit iresearch "$iresearch"
emit sqlsmith "$sqlsmith"
emit re2 "$re2"
emit croaring "$croaring"
emit pg "$pg"
emit duck "$duck"
emit everything "$everything"
