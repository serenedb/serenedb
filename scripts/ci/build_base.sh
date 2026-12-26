#!/bin/bash

set -uo pipefail

main() {
	local base_ref="$1"
	shift
	local head base scripts rc
	head=$(git rev-parse HEAD)
	git fetch -q --no-tags --depth=1000 origin main "$head"
	if [[ "$base_ref" == last-nightly ]]; then
		base_ref=$(python3 scripts/ci/ci.py bench-baseline)
		if [[ -n "$base_ref" ]]; then
			git fetch -q --no-tags --depth=1 origin "$base_ref" || return 1
		else
			echo "no earlier nightly benchmarked main: comparing $head with itself"
			base_ref=$head
		fi
	fi
	base=$(git merge-base "$base_ref" HEAD) || return 1
	echo "base=$base" >>"${GITHUB_OUTPUT:-/dev/null}"
	if [[ "$base" == "$head" ]]; then
		echo "the base is $head itself: its build is the bundle of the head"
		return 0
	fi
	scripts=$(mktemp -d)
	cp -a scripts/ci CMakePresets.json "$scripts/"
	touch "$scripts/outputs"
	echo "building $base with the build scripts, presets and image of $head"
	git checkout -q --force "$base" && git submodule update -q --init --force --recursive || return 1
	cp -a "$scripts/ci/." scripts/ci/
	cp -a "$scripts/CMakePresets.json" .
	git -c user.name=serenedb-ci -c user.email=ci@localhost -c commit.gpgsign=false \
		commit -q --no-verify --allow-empty -a -m "$base with the build scripts and presets of $head" || return 1
	GITHUB_OUTPUT="$scripts/outputs" ./scripts/ci/build_bundle.sh "$@"
	rc=$?
	sed -n 's/^digest=/base_digest=/p' "$scripts/outputs" >>"${GITHUB_OUTPUT:-/dev/null}"
	rm -rf "$scripts"
	git checkout -q --force "$head" && git submodule update -q --init --force --recursive &&
		git clean -ffdxq -e /out || return 1
	return $rc
}

WORKSPACE="${WORKSPACE:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)}"
cd "$WORKSPACE" || exit 1
main "$@"
exit
