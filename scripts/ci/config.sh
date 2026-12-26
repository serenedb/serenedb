#!/bin/bash

BUILD_IMAGE=$(python3 "$(dirname "${BASH_SOURCE[0]}")/ci.py" image)
export BUILD_IMAGE

sdb_test_targets() {
	local suites=()
	while (($#)); do
		[[ "$1" == --suite ]] && suites+=("$2") && shift
		shift
	done
	((${#suites[@]})) || suites=(croaring)
	local suite
	for suite in "${suites[@]}"; do
		[[ "$suite" != croaring ]] || echo croaring-tests
	done
}

sdb_config() {
	CONFIG="$1"
	shift
	EXTRA_CMAKE_FLAGS=""
	TARGETS=(serenedb)
	case "$CONFIG" in
	perf | bench) ;;
	dev | asan | tsan | msan) mapfile -t -O 1 TARGETS < <(sdb_test_targets "$@" | sort -u) ;;
	*)
		echo "unknown config '$CONFIG'" >&2
		return 1
		;;
	esac
	if [[ "$CONFIG" == dev ]]; then
		EXTRA_CMAKE_FLAGS="-DSDB_COVERAGE=On"
	fi
	BUILD_DIR="build_${CONFIG}"
	ARCH="$(uname -m)"
	BUILD_FLAGS="$EXTRA_CMAKE_FLAGS TARGETS=${TARGETS[*]}"
	export CONFIG EXTRA_CMAKE_FLAGS BUILD_DIR ARCH BUILD_FLAGS
}
