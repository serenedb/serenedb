#!/bin/bash

set -euo pipefail

WORKSPACE="${WORKSPACE:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)}"
cd "$WORKSPACE"
# shellcheck source=scripts/ci/config.sh
source scripts/ci/config.sh
sdb_config "$@"

: "${CCACHE_HOST_DIR:=/mnt/data/.ccache}"
: "${CARGO_HOME_CACHE:=/mnt/data/.cargo-home-sqllogic}"
: "${CARGO_TARGET_CACHE:=/mnt/data/.cargo-target-sqllogic}"

output() {
	echo "$1=$2"
	if [[ -n "${GITHUB_OUTPUT:-}" ]]; then
		echo "$1=$2" >>"$GITHUB_OUTPUT"
	fi
}

for i in 1 2 3; do
	docker pull -q "$BUILD_IMAGE" && break
	sleep 10
done
python3 scripts/ci/ci.py prune

digest=$(python3 scripts/ci/ci.py digest --config "$CONFIG" --flags "$BUILD_FLAGS" --image "$BUILD_IMAGE")
output digest "$digest"

where=$(python3 scripts/ci/ci.py locate --config "$CONFIG" --arch "$ARCH" --digest "$digest") || exit 1
if [[ "$where" != none ]]; then
	echo "the bundle of $CONFIG $digest is in the $where: nothing to build"
	output reused true
	exit 0
fi
output reused false

if [[ " ${TARGETS[*]} " == *" croaring-tests "* ]]; then
	git submodule update --init --checkout --depth 1 third_party/cmocka
fi

mkdir -p "$WORKSPACE/out/logs" "$WORKSPACE/out/home" "$CARGO_HOME_CACHE" "$CARGO_TARGET_CACHE"

storages=()
network=()
proxy=""
if [[ "$ARCH" == x86_64 && -n "${SDB_STORE_HOST:-}" ]] &&
	[[ "$(curl -s -o /dev/null --max-time 3 -w '%{http_code}' "$SDB_STORE_HOST/ccache/")" != 000 ]]; then
	storages+=("$SDB_STORE_HOST/ccache|layout=bazel")
fi
if [[ "$ARCH" == x86_64 && -n "${SDB_STORE_S3:-}" ]]; then
	port_file=$(mktemp)
	python3 scripts/ci/ccache_s3.py --port-file "$port_file" &
	proxy=$!
	trap 'kill "$proxy" 2>/dev/null' EXIT
	for _ in $(seq 100); do
		[[ -s "$port_file" ]] && break
		sleep 0.1
	done
	if [[ ! -s "$port_file" ]]; then
		echo "scripts/ci/ccache_s3.py did not start in 10 seconds" >&2
		exit 1
	fi
	storages+=("http://127.0.0.1:$(cat "$port_file")/ccache|layout=subdirs|operation-timeout=60000")
	network=(--network host)
fi
remote=()
if ((${#storages[@]})); then
	remote=(-e "CCACHE_REMOTE_STORAGE=${storages[*]}")
fi

./scripts/ci/machine.sh shared docker run --rm \
	${SDB_DOCKER_OWNER:+--label "serenedb.owner=$SDB_DOCKER_OWNER"} \
	--user "$(id -u):$(id -g)" \
	"${network[@]}" \
	-e HOME=/serenedb/out/home \
	-e CCACHE_DIR=/.ccache \
	-e CCACHE_BASEDIR=/serenedb \
	-e CCACHE_NOHASHDIR=1 \
	-e CCACHE_MAXSIZE=100G \
	"${remote[@]}" \
	-e BUILD_DIR -e BUILDMODE -e SDB_DEBUG_INFO -e SDB_DEV -e SDB_GTEST -e SDB_FAULT_INJECTION \
	-e SDB_LTO -e SDB_COVERAGE -e SDB_VTUNE -e SDB_ALLOC -e SANITIZERS -e EXTRA_CMAKE_FLAGS \
	-v "$WORKSPACE:/serenedb" \
	-v "$CCACHE_HOST_DIR:/.ccache" \
	"$BUILD_IMAGE" /serenedb/scripts/ci/build.bash "${TARGETS[@]}"
if [[ -n "$proxy" ]]; then
	kill "$proxy"
	wait "$proxy" || true
	trap - EXIT
fi

runner=()
if [[ "$CONFIG" != bench ]]; then
	./scripts/ci/machine.sh shared docker run --rm \
		${SDB_DOCKER_OWNER:+--label "serenedb.owner=$SDB_DOCKER_OWNER"} \
		--user "$(id -u):$(id -g)" \
		-e HOME=/serenedb/out/home \
		-e CARGO_HOME=/cargo-home \
		-v "$WORKSPACE:/serenedb" \
		-v "$CARGO_HOME_CACHE:/cargo-home" \
		-v "$CARGO_TARGET_CACHE:/cargo-target" \
		-w /serenedb \
		"$BUILD_IMAGE" cargo build --release --quiet --features duckdb \
		--manifest-path third_party/sqllogictest-rs/sqllogictest-bin/Cargo.toml --target-dir /cargo-target
	runner=(--runner "$CARGO_TARGET_CACHE/release/sqllogictest")
fi

python3 scripts/ci/ci.py stage --config "$CONFIG" --arch "$ARCH" --digest "$digest" \
	--build-dir "$WORKSPACE/$BUILD_DIR" "${runner[@]}"
