#!/bin/bash
set -eo pipefail

# Tests the production Docker image: start, sqllogic tests, verify logs.
# Expects: WORKSPACE, BUILD_IMAGE, DOCKER_TEST_IMAGE

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CI_DIR="$(dirname "$SCRIPT_DIR")"

if [[ -z "${DOCKER_TEST_IMAGE}" ]]; then
	echo "ERROR: DOCKER_TEST_IMAGE not set"
	exit 1
fi

echo "=== Docker RTA: ${DOCKER_TEST_IMAGE} ==="
mkdir -p "${WORKSPACE}/out/logs"

# The tests container cannot generate the iceberg fixture (no workspace,
# host-owned docker socket) -- generate it here and serve it through the
# serenedb container's /workspace mount (see RESOURCES in the compose).
"${WORKSPACE}/scripts/ensure_iceberg_fixture.sh"

export DOCKER_UID="$(id -u)"
export DOCKER_GID="$(id -g)"
export CARGO_TARGET_CACHE="${CARGO_TARGET_CACHE:-${HOME}/.cache/serenedb-cargo-target}"
export CARGO_HOME_CACHE="${CARGO_HOME_CACHE:-${HOME}/.cache/serenedb-cargo-home}"
mkdir -p "$CARGO_TARGET_CACHE" "$CARGO_HOME_CACHE"

PREFIX="docker-rta-$$"
COMPOSE_FILE="${CI_DIR}/docker-compose.docker-rta.yml"

cleanup() {
	docker compose -p "$PREFIX" -f "$COMPOSE_FILE" logs serenedb 2>&1 >"${WORKSPACE}/out/logs/docker-rta-serened.log" || true
	docker compose -p "$PREFIX" -f "$COMPOSE_FILE" down --volumes --remove-orphans 2>/dev/null || true
}
trap cleanup EXIT INT TERM

test_rc=0
docker compose -p "$PREFIX" -f "$COMPOSE_FILE" up \
	--attach tests \
	--exit-code-from tests \
	--remove-orphans || test_rc=$?

# Verify serened produced logs
log_lines=$(docker compose -p "$PREFIX" -f "$COMPOSE_FILE" logs serenedb 2>&1 | wc -l)
if [[ "$log_lines" -eq 0 ]]; then
	echo "ERROR: No serened log output found - service likely failed to start"
	test_rc=1
fi

if [[ $test_rc -eq 0 ]]; then
	echo "=== Data volume mode ==="
	volume_mode=$(docker run --rm ${SDB_DOCKER_OWNER:+--label "serenedb.owner=$SDB_DOCKER_OWNER"} \
		--entrypoint stat "$DOCKER_TEST_IMAGE" -c %a:%U:%g /var/lib/serenedb) || test_rc=$?
	if [[ "$volume_mode" != 770:serenedb:0 ]]; then
		echo "ERROR: a new data volume is '$volume_mode', expected 770:serenedb:0"
		test_rc=1
	fi
fi

# HBA network tests: standalone service (launches its own released serened
# in-container), so it goes through `run`, not the client/server `up`.
if [[ $test_rc -eq 0 ]]; then
	echo "=== HBA network tests ==="
	serened_container=$(docker create ${SDB_DOCKER_OWNER:+--label "serenedb.owner=$SDB_DOCKER_OWNER"} "$DOCKER_TEST_IMAGE")
	mkdir -p "${WORKSPACE}/out/docker-rta"
	docker cp -L "$serened_container:/usr/bin/serened" "${WORKSPACE}/out/docker-rta/serened"
	docker rm -v "$serened_container" >/dev/null
	docker compose -p "$PREFIX" -f "$COMPOSE_FILE" run --rm network-tests \
		2>&1 | tee "${WORKSPACE}/out/logs/docker-rta-network.log" || test_rc=$?
fi

# Optional drivers RTA. Gated on RTA_DRIVERS for the same reason as
# the .deb / tarball paths.
if [[ $test_rc -eq 0 && "${RTA_DRIVERS:-false}" == "true" ]]; then
	echo "=== Drivers RTA (python+java) ==="
	DRIVERS_COMPOSE="${CI_DIR}/docker-compose.docker-drivers-rta.yml"
	docker compose -p "${PREFIX}-drv" -f "$DRIVERS_COMPOSE" \
		up --attach tests --exit-code-from tests --remove-orphans \
		2>&1 | tee "${WORKSPACE}/out/logs/docker-rta-drivers.log" || test_rc=$?
	docker compose -p "${PREFIX}-drv" -f "$DRIVERS_COMPOSE" \
		down --volumes --remove-orphans >/dev/null 2>&1 || true
fi

echo "DOCKER_RTA=$([ $test_rc -eq 0 ] && echo PASSED || echo FAILED)"
exit $test_rc
