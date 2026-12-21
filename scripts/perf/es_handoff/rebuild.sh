#!/bin/bash
set -euo pipefail
umask 077
here=$(cd "$(dirname "$0")" && pwd)
repo=$(git -C "$1" rev-parse --show-toplevel)
out=$(cd "$2" && pwd)
src=$out/build-source
preid=78d30655aacfe249fb9ace2d514deb7dd530beb8
before=72ef38975f876a83b56b270e5258eaf26b972283
head=b1fa3db5d0762b0b02a22e4ece83e4c32ae3b834
test ! -e "$src"
for tag in preid before ref mark pending returns request worker; do test ! -e "$out/$tag-bin"; done
git -C "$repo" worktree add --detach "$src" "$preid"
cd "$src"
git submodule update --init --depth 1 --jobs=6
cmake --preset perf -B build_perf -DSDB_BENCH_MICRO=ON -DSDB_FRAME_POINTERS=ON -DSDB_DEBUG_INFO=STACK "-DSDB_ARCH=${SDB_ARCH:-}"
function build_server_for_bulk() {
	local tag=$1
	git diff --binary >"$out/$tag-build.patch"
	timeout 5400 ninja -C build_perf -j"${JOBS:-8}" serenedb >"$out/$tag-build.log" 2>&1 || {
		tail -n 25 "$out/$tag-build.log"
		return 1
	}
	mkdir "$out/$tag-bin"
	cp build_perf/bin/serenedb "$out/$tag-bin/"
	ln -s serenedb "$out/$tag-bin/serened"
}
build_server_for_bulk preid
git switch --detach "$before"
build_server_for_bulk before
git diff "$before" "$head" -- tests/bench/micro/es_bulk.cpp >"$out/fixture.patch"
git apply "$out/fixture.patch"
build_server_for_bulk ref
git apply -R "$out/fixture.patch"
git switch --detach "$head"
build_server_for_bulk mark
for trial in worker request-only; do
	git apply "$here/$trial.patch"
	build_server_for_bulk "${trial%-only}"
	git apply -R "$here/$trial.patch"
done
git apply "$here/pending.patch"
build_server_for_bulk pending
cp "$here/returned.h" tests/bench/micro/
git apply "$here/register-bench.diff"
build_server_for_bulk returns
git apply -R "$here/register-bench.diff"
mv tests/bench/micro/returned.h "$out/returned.h"
git apply -R "$here/pending.patch"
git status --short
touch "$out/locally-built"
