#!/usr/bin/env bash
set -euo pipefail
R=/home/mbkkt/data/codec/raw/imdb
SDB=/home/mbkkt/serenedb-scan/build_perf/bin/serenedb
rm -f $R/imdb.duckdb $R/imdb.duckdb.wal
{
	echo "SET threads = 96;"
	sed -e 's/ PRIMARY KEY//' $R/schema.sql
	for f in $R/*.csv; do
		t=$(basename "$f" .csv)
		echo "COPY $t FROM '$f' (DELIMITER ',', QUOTE '\"', ESCAPE '\\', HEADER false, NULL '');"
	done
} >$R/load.sql
$SDB shell -X -no-agent --bail $R/imdb.duckdb -f $R/load.sql >/dev/null
/home/mbkkt/data/codec/tools/sample_db.sh $R/imdb.duckdb /home/mbkkt/data/codec/corpus/imdb
