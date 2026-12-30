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
	BUILDMODE=RelWithDebInfo
	SDB_DEBUG_INFO=STACK
	SDB_LTO=Off
	SDB_VTUNE=Off
	SDB_ALLOC=JE
	SDB_COVERAGE=Off
	SANITIZERS=None
	SDB_DEV=On
	SDB_GTEST=On
	SDB_FAULT_INJECTION=On
	EXTRA_CMAKE_FLAGS=""
	TARGETS=(serenedb)
	case "$CONFIG" in
	perf)
		SDB_DEV=Off
		SDB_GTEST=Off
		SDB_FAULT_INJECTION=Off
		;;
	bench)
		BUILDMODE=Release
		SDB_LTO=Off
		SDB_DEV=Off
		SDB_GTEST=Off
		SDB_FAULT_INJECTION=Off
		EXTRA_CMAKE_FLAGS="-DSDB_FRAME_POINTERS=ON -DSDB_REMAP_EXECUTABLE=OFF -DSDB_BENCH_MICRO=ON"
		;;
	dev) SDB_COVERAGE=On ;;
	asan) SANITIZERS=UndefinedAddress ;;
	tsan) SANITIZERS=Thread ;;
	msan) SANITIZERS=MemoryWithOrigins ;;
	*)
		echo "unknown config '$CONFIG'" >&2
		return 1
		;;
	esac
	if [[ "$CONFIG" == perf || "$CONFIG" == dev ]]; then
		EXTRA_CMAKE_FLAGS="-DSDB_BENCH_MICRO=ON"
	fi
	if [[ "$SDB_GTEST" == On ]]; then
		mapfile -t -O "${#TARGETS[@]}" TARGETS < <(sdb_test_targets "$@" | sort -u)
	fi
	BUILD_DIR="build_${CONFIG}"
	ARCH="$(uname -m)"
	BUILD_FLAGS="BUILDMODE=$BUILDMODE SDB_DEBUG_INFO=$SDB_DEBUG_INFO SDB_LTO=$SDB_LTO SDB_VTUNE=$SDB_VTUNE SDB_ALLOC=$SDB_ALLOC"
	BUILD_FLAGS+=" SDB_COVERAGE=$SDB_COVERAGE SANITIZERS=$SANITIZERS SDB_DEV=$SDB_DEV SDB_GTEST=$SDB_GTEST"
	BUILD_FLAGS+=" SDB_FAULT_INJECTION=$SDB_FAULT_INJECTION EXTRA=$EXTRA_CMAKE_FLAGS TARGETS=${TARGETS[*]}"
	export CONFIG BUILDMODE SDB_DEBUG_INFO SDB_LTO SDB_VTUNE SDB_ALLOC SDB_COVERAGE SANITIZERS SDB_DEV
	export SDB_GTEST SDB_FAULT_INJECTION EXTRA_CMAKE_FLAGS BUILD_DIR ARCH BUILD_FLAGS
}
