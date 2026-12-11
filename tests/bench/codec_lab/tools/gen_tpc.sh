#!/usr/bin/env bash
set -euo pipefail
W=/home/mbkkt/data/codec/raw/tpc
C=/home/mbkkt/data/codec/corpus
SDB=/home/mbkkt/serenedb-scan/build_perf/bin/serenedb
mkdir -p $W
rm -f $W/tpch.duckdb $W/tpcds.duckdb
$SDB shell -X -no-agent $W/tpch.duckdb -c "SET threads = 96; CALL dbgen(sf = 10)" >/dev/null
$SDB shell -X -no-agent $W/tpcds.duckdb -c "SET threads = 96; CALL dsdgen(sf = 10)" >/dev/null
/home/mbkkt/data/codec/tools/sample_db.sh $W/tpch.duckdb $C/tpch
/home/mbkkt/data/codec/tools/sample_db.sh $W/tpcds.duckdb $C/tpcds
