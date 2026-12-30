#!/bin/bash

set -euo pipefail

WORKSPACE="${WORKSPACE:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)}"
cd "$WORKSPACE"
# shellcheck source=scripts/ci/config.sh
source scripts/ci/config.sh
# shellcheck source=scripts/ci/ccache.sh
source scripts/ci/ccache.sh
sdb_config "$@"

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

network=()
if [[ -n "${SDB_STORE_S3:-}" ]] && on_aws; then
	ccache_s3 "$SDB_STORE_S3"
	if signer=$(docker run -d --rm \
		${SDB_DOCKER_OWNER:+--label "serenedb.owner=$SDB_DOCKER_OWNER"} \
		-e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_SESSION_TOKEN \
		"${CCACHE_S3_SERVER[@]}"); then
		trap 'docker rm -f "$signer" >/dev/null || true' EXIT
		network=(--network "container:$signer")
	else
		CCACHE_S3_REMOTE=""
		echo "the S3 compiler cache does not start: building without it" >&2
	fi
fi
ccache_container

./scripts/ci/machine.sh shared docker run --rm \
	${SDB_DOCKER_OWNER:+--label "serenedb.owner=$SDB_DOCKER_OWNER"} \
	--user "$(id -u):$(id -g)" \
	"${network[@]}" \
	-e HOME=/serenedb/out/home \
	"${CCACHE_ARGS[@]}" \
	-e BUILD_DIR -e BUILDMODE -e SDB_DEBUG_INFO -e SDB_DEV -e SDB_GTEST -e SDB_FAULT_INJECTION \
	-e SDB_LTO -e SDB_COVERAGE -e SDB_VTUNE -e SDB_ALLOC -e SANITIZERS -e EXTRA_CMAKE_FLAGS \
	-v "$WORKSPACE:/serenedb" \
	"$BUILD_IMAGE" /serenedb/scripts/ci/build.bash "${TARGETS[@]}"

if [[ "$CONFIG" == dev && "$ARCH" == x86_64 && -n "${SDB_PR:-}" ]]; then
	git diff -M -U0 --inter-hunk-context=0 --no-color --no-ext-diff origin/main...HEAD -- server iresearch |
		./scripts/ci/machine.sh shared docker run --rm -i \
			${SDB_DOCKER_OWNER:+--label "serenedb.owner=$SDB_DOCKER_OWNER"} \
			--user "$(id -u):$(id -g)" -e HOME=/serenedb/out/home \
			-v "$WORKSPACE:/serenedb" -w /serenedb "$BUILD_IMAGE" \
			python3 scripts/ci/clang_tidy.py "$BUILD_DIR" 2>&1 | tee out/logs/clang-tidy.log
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
