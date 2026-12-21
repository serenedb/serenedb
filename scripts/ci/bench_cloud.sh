#!/bin/bash

set -uo pipefail

WORKSPACE="${WORKSPACE:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)}"
cd "$WORKSPACE"
digest="$1"
benchmark="$2"
scale="$3"
storage="$4"
machine="$5"

case "$benchmark" in
clickbench)
	repo=ClickBench
	key="$storage-$machine"
	;;
searchbench | vectorbench)
	repo="$benchmark"
	key="$scale-$machine"
	;;
search-benchmark-game)
	repo="$benchmark"
	key="$machine"
	;;
*)
	exec ./scripts/ci/bench.sh "$digest" "" "" --test "bench:$benchmark" --bench-scale "$benchmark=$scale" \
		--no-bench-pin --no-bench-tune --bench-loads 1
	;;
esac

bundle=$(python3 scripts/ci/ci.py fetch --config bench --arch "$(uname -m)" --digest "$digest") || exit 1
sudo apt-get -o Acquire::Retries=5 -qq update &&
	sudo DEBIAN_FRONTEND=noninteractive apt-get -o Acquire::Retries=5 -qq install -y \
		postgresql-client wget jq python3-venv make bzip2 >/dev/null ||
	exit 1
checkout="out/$benchmark"
rm -rf "$checkout"
git clone -q --depth 1 --filter=blob:none --sparse --branch "${SDB_BENCH_REF:-main}" \
	"https://github.com/serenedb/$repo.git" "$checkout" || exit 1
mkdir -p out/bench-cloud
name="$benchmark-$key"
log="out/bench-cloud/$name.log"
result="$WORKSPACE/out/bench-cloud/$name.json"

case "$benchmark" in
clickbench)
	git -C "$checkout" sparse-checkout set lib duckdb serenedb-parquet "$storage" || exit 1
	(cd "$checkout/$storage" && SERENED_BIN="$bundle/bin/serened" ./benchmark.sh) 2>&1 | tee "$log"
	rc=${PIPESTATUS[0]}
	python3 scripts/ci/clickbench_result.py make --log "$log" --entry "$checkout/$storage" \
		--machine "$machine" --out "$result" || rc=1
	;;
searchbench)
	git -C "$checkout" sparse-checkout set lib serenedb || exit 1
	python3 -m venv out/searchbench-venv &&
		out/searchbench-venv/bin/pip install -q -r "$checkout/lib/requirements.txt" ||
		exit 1
	(cd "$checkout/serenedb" && SERENED_BIN="$bundle/bin/serened" SEARCHBENCH_DATASET="otel_logs_$scale" \
		SEARCHBENCH_DATA_DIR="$WORKSPACE/out/searchbench-data" SEARCHBENCH_RESULTS="$result" \
		SEARCHBENCH_PYTHON="$WORKSPACE/out/searchbench-venv/bin/python" ./benchmark.sh --index) 2>&1 | tee "$log"
	rc=${PIPESTATUS[0]}
	measured="$result"
	;;
vectorbench)
	git -C "$checkout" sparse-checkout set lib datasets serenedb-hnsw-quant || exit 1
	python3 -m venv "$checkout/.venv" && "$checkout/.venv/bin/pip" install -q -e "$checkout" || exit 1
	dataset="wiki-v3-1024-$scale"
	export VECTORBENCH_DATA_DIR="$WORKSPACE/out/vectorbench-data"
	(cd "$checkout" && PYTHONPATH=lib .venv/bin/python -m vectorbench.cli prepare --dataset "$dataset" --workers 8 &&
		cd serenedb-hnsw-quant && VB_BINARY="$bundle/bin/serened" VECTORBENCH_DATASET="$dataset" \
		./benchmark.sh --index) 2>&1 | tee "$log"
	rc=${PIPESTATUS[0]}
	measured="$checkout/serenedb-hnsw-quant/results/serenedb-hnsw-quant_$dataset.json"
	;;
search-benchmark-game)
	git -C "$checkout" sparse-checkout set engines/iresearch src || exit 1
	mkdir -p "$checkout/engines/iresearch/build/bin" &&
		ln -s "$bundle/bin/search-benchmark-game-build" "$bundle/bin/search-benchmark-game-query" \
			"$checkout/engines/iresearch/build/bin/" ||
		exit 1
	(cd "$checkout" && make corpus && make index ENGINES=iresearch && make bench ENGINES=iresearch) 2>&1 | tee "$log"
	rc=${PIPESTATUS[0]}
	measured="$checkout/results.json"
	;;
esac
if [[ -n "${measured:-}" && -f "$measured" ]]; then
	jq --arg machine "$machine" '. + {machine: $machine}' "$measured" >"$result.tmp" &&
		mv "$result.tmp" "$result" || rc=1
fi
if ((rc == 0)) && [[ -n "${SDB_STORE_S3:-}" ]]; then
	python3 scripts/ci/ci.py upload "$result" \
		"bench/cloud/$benchmark/$(date -u +%F)/${SDB_RUN_ID:-manual}-$key.json" ||
		echo "warning: the result did not reach the store" >&2
fi
exit $rc
