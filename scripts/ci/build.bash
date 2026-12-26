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

if [ "$#" -eq 0 ] || [ -z "$CONFIG" ]; then
	echo "Usage: CONFIG=<preset of CMakePresets.json> $0 <target1> [target2 ...]"
	exit 1
fi

TARGETS=("$@")

LOG_SUFFIX="${TARGETS[*]}"
LOG_SUFFIX="${LOG_SUFFIX// /_}"

: "${BUILD_DIR:=build_$CONFIG}"

cd /serenedb
git config --global --add safe.directory '*'

# Build steps tee into out/logs; not every caller pre-creates it (make-package).
mkdir -p /serenedb/out/logs

CMAKE_FLAGS=(--preset "$CONFIG" -B "$BUILD_DIR")

if [[ -n "${SERENEDB_VERSION_PATCH:-}" && "${SERENEDB_VERSION_PATCH}" != "0" ]]; then
	CMAKE_FLAGS+=("-DSERENEDB_VERSION_PATCH=${SERENEDB_VERSION_PATCH}")
fi

if [[ -n "${EXTRA_CMAKE_FLAGS:-}" ]]; then
	read -ra EXTRA_FLAGS <<<"$EXTRA_CMAKE_FLAGS"
	CMAKE_FLAGS+=("${EXTRA_FLAGS[@]}")
fi

print_banner "CMAKE CONFIGURATION" "${TARGETS[*]}"
echo "nproc=$(nproc) cmake ${CMAKE_FLAGS[*]}" | tee /serenedb/out/logs/cmake_${LOG_SUFFIX}.log
cmake "${CMAKE_FLAGS[@]}" 2>&1 | tee -a /serenedb/out/logs/cmake_${LOG_SUFFIX}.log || exit 1
cd "$BUILD_DIR"

export CC=/usr/bin/clang
export CXX=/usr/bin/clang++

print_banner "BUILDING TARGETS" "${TARGETS[*]}"
export CCACHE_STATSLOG=/serenedb/out/logs/ccache_${LOG_SUFFIX}.stats
rm -f "$CCACHE_STATSLOG"
ninja "${TARGETS[@]}" 2>&1 | tee -a /serenedb/out/logs/make_${LOG_SUFFIX}.log || exit 1
ccache --show-log-stats -v | tee -a /serenedb/out/logs/ccache_${LOG_SUFFIX}.log

print_banner "SYSTEM DEPENDENCY CHECK" "${TARGETS[*]}"
cached() {
	sed -n "s/^$1:[A-Z]*=//p" CMakeCache.txt
}
/serenedb/scripts/ci/check-system-deps.sh "$PWD" "$(cached SDB_SANITIZE)" "$(cached SDB_STATIC)" || exit 1
