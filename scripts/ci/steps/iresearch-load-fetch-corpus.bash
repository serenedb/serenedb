#!/bin/bash
# Caches the iresearch-load corpus on this machine and prints its path. A warm cache is a no-op; a cold one needs
# SDB_CORPUS_URL, the link run_shard.sh makes to corpora/wiki_small/corpus.json.gz in the CI store.

set -euo pipefail

corpus_path=/mnt/data/searchbench/wiki_small/corpus.json
mkdir -p "${corpus_path%/*}"

# Serialize concurrent jobs on the same runner so they share one download.
exec 9>"${corpus_path%/*}/.fetch.lock"
flock 9

if [[ ! -s "$corpus_path" ]]; then
	if [[ -z "${SDB_CORPUS_URL:-}" ]]; then
		echo "$corpus_path is not cached, and SDB_CORPUS_URL, the link to the corpus in the CI store, is not set" >&2
		exit 1
	fi
	trap 'rm -f "$corpus_path.partial"' EXIT
	curl -fsS --retry 4 "$SDB_CORPUS_URL" | gunzip >"$corpus_path.partial"
	mv "$corpus_path.partial" "$corpus_path"
	trap - EXIT
fi
echo "$corpus_path"
