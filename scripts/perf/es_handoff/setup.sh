#!/bin/bash
set -euo pipefail
umask 077
here=$(cd "$(dirname "$0")" && pwd)
repo=$(git -C "$1" rev-parse --show-toplevel)
work=$2
head=b1fa3db5d0762b0b02a22e4ece83e4c32ae3b834
git -C "$repo" rev-parse --verify "$head^{commit}" >/dev/null
mkdir "$work"
mkdir -p "$work/scripts/perf" "$work/harness"
git -C "$repo" show "$head:scripts/perf/es_ingest.py" >"$work/scripts/perf/es_ingest.py"
cp "$here"/{scans,scancpu,run-idle,idle-server,portable,post,partition.awk,bulk-compare.py,reproduce.py,summarize.py,smoke.py,parallel-deletes.py,differential.py} "$work/"
cp "$here"/{cases.py,larger.py,check.py,pending.py,candidate.py,wire.cpp} "$work/harness/"
index=$(mktemp -d)
trap 'rm -f "$index/index" && rmdir "$index"' EXIT
export GIT_INDEX_FILE="$index/index"
git -C "$repo" read-tree "$head"
for patch in "$here"/*.patch "$here"/*.diff; do
	printf 'check %s\n' "$patch"
	git -C "$repo" apply --cached --check "$patch"
done
printf 'Work directory is %s\n' "$work"
