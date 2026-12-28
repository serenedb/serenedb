#!/bin/bash
set -eo pipefail

print_banner() {
	local title="$1"
	local targets="$2"

	echo ""
	echo "╔════════════════════════════════════════════════════════╗"
	echo "║  ____  _____ ____  _____ _   _ _____ ____  ____        ║"
	echo "║ / ___|| ____|  _ \| ____| \\ | | ____|  _ \\| __ )       ║"
	echo "║ \\___ \\|  _| | |_) |  _| |  \\| |  _| | | | |  _ \\       ║"
	echo "║  ___) | |___|  _ <| |___| |\\  | |___| |_| | |_) |      ║"
	echo "║ |____/|_____|_| \\_\\_____|_| \\_|_____|____/|____/       ║"
	echo "║                                                        ║"
	echo "╠════════════════════════════════════════════════════════╣"
	printf "║  %-54s║\n" "$(date '+%Y-%m-%d %H:%M:%S')"
	echo "╚════════════════════════════════════════════════════════╝"
	echo ">> $title"
	echo "Targets: $targets"
	echo ""
}

if [ "$#" -eq 0 ]; then
	echo "Usage: $0 <target1> [target2 ...]"
	exit 1
fi

TARGETS=("$@")

LOG_SUFFIX="${TARGETS[*]}"
LOG_SUFFIX="${LOG_SUFFIX// /_}"

: "${BUILD_DIR:=build}"
: "${SDB_DEV:=On}"
: "${SDB_LTO:=Off}"
: "${SDB_GTEST:=Off}"
: "${SDB_VTUNE:=Off}"
: "${SDB_ALLOC:=JE}"
: "${SANITIZERS:=None}"
: "${SDB_STATIC:=On}"
: "${SDB_FAULT_INJECTION:=On}"
: "${SDB_COVERAGE:=Off}"

cd /serenedb
git config --global --add safe.directory '*'

# Build steps tee into out/logs; not every caller pre-creates it (make-package).
mkdir -p /serenedb/out/logs

mkdir -p $BUILD_DIR
cd $BUILD_DIR

CMAKE_FLAGS=(
	"-GNinja"
	"-DCMAKE_BUILD_TYPE=$BUILDMODE"
	"-DSDB_DEBUG_INFO=$SDB_DEBUG_INFO"
	"-DSDB_SPLIT_DWARF=Off"
	"-DCMAKE_C_COMPILER=/usr/bin/clang"
	"-DCMAKE_CXX_COMPILER=/usr/bin/clang++"
	"-DCMAKE_EXE_LINKER_FLAGS=-fuse-ld=lld"
	"-DCMAKE_SHARED_LINKER_FLAGS=-fuse-ld=lld"
	"-DSDB_UPDATE_SUBMODULES=Off"
	"-DSDB_DEV=$SDB_DEV"
	"-DSDB_FAULT_INJECTION=$SDB_FAULT_INJECTION"
	"-DSDB_GTEST=$SDB_GTEST"
	"-DSDB_LTO=$SDB_LTO"
	"-DSDB_COVERAGE=$SDB_COVERAGE"
	"-DSDB_VTUNE=$SDB_VTUNE"
)

if [[ -n "${SERENEDB_VERSION_PATCH:-}" && "${SERENEDB_VERSION_PATCH}" != "0" ]]; then
	CMAKE_FLAGS+=("-DSERENEDB_VERSION_PATCH=${SERENEDB_VERSION_PATCH}")
fi

if [[ -n "${EXTRA_CMAKE_FLAGS:-}" ]]; then
	read -ra EXTRA_FLAGS <<<"$EXTRA_CMAKE_FLAGS"
	CMAKE_FLAGS+=("${EXTRA_FLAGS[@]}")
fi

if [[ "$SANITIZERS" == "None" || -z "$SANITIZERS" ]]; then
	CMAKE_FLAGS+=("-DSDB_STATIC=$SDB_STATIC" "-DSDB_ALLOC=$SDB_ALLOC" "-DSDB_SANITIZE=")
else
	CMAKE_FLAGS+=("-DSDB_STATIC=Off" "-DSDB_ALLOC=SYS" "-DSDB_SANITIZE=$SANITIZERS")
fi

print_banner "CMAKE CONFIGURATION" "${TARGETS[*]}"
echo "nproc=$(nproc) cmake ${CMAKE_FLAGS[*]} .." | tee /serenedb/out/logs/cmake_${LOG_SUFFIX}.log
cmake "${CMAKE_FLAGS[@]}" .. 2>&1 | tee -a /serenedb/out/logs/cmake_${LOG_SUFFIX}.log || exit 1

export CC=/usr/bin/clang
export CXX=/usr/bin/clang++

print_banner "BUILDING TARGETS" "${TARGETS[*]}"
export CCACHE_STATSLOG=/serenedb/out/logs/ccache_${LOG_SUFFIX}.stats
rm -f "$CCACHE_STATSLOG"
ninja "${TARGETS[@]}" 2>&1 | tee -a /serenedb/out/logs/make_${LOG_SUFFIX}.log || exit 1
ccache --show-log-stats -v | tee -a /serenedb/out/logs/ccache_${LOG_SUFFIX}.log

print_banner "SYSTEM DEPENDENCY CHECK" "${TARGETS[*]}"
if [[ "$SANITIZERS" == "None" || -z "$SANITIZERS" ]]; then
	/serenedb/scripts/ci/check-system-deps.sh "$PWD" None "$SDB_STATIC" || exit 1
else
	/serenedb/scripts/ci/check-system-deps.sh "$PWD" "$SANITIZERS" Off || exit 1
fi
