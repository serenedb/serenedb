#!/usr/bin/env bash
# sample_db.sh <duckdb file> <corpus dir>: every table of the database -> <corpus dir>/<table>.parquet, 8 row groups of
# 122880 rows spread over the table (the whole table when it has 8 row groups or fewer), in the table's row order.
set -euo pipefail
db=$1
out=$2
SDB=/home/mbkkt/serenedb-scan/build_perf/bin/serenedb
mkdir -p "$out"
tables=$($SDB shell -X -no-agent "$db" -noheader -list -c "SHOW TABLES" | grep -v '^$')
for t in $tables; do
	rows=$($SDB shell -X -no-agent "$db" -noheader -list -c "SELECT count(*) FROM \"$t\"" | tr -dc 0-9)
	groups=$(((rows + 122879) / 122880))
	if [ "$groups" -le 8 ]; then
		where=""
	else
		picks=$(awk -v g=$groups 'BEGIN { for (i = 0; i < 8; i++) printf "%s%d", (i ? "," : ""), int(i * (g - 1) / 7) }')
		where="WHERE rowid // 122880 IN ($picks)"
	fi
	$SDB shell -X -no-agent "$db" -c "SET threads = 96; COPY (SELECT * FROM \"$t\" $where ORDER BY rowid) TO '$out/$t.parquet' (FORMAT parquet, ROW_GROUP_SIZE 122880, COMPRESSION zstd)" >/dev/null
	echo "$t rows=$rows groups=$groups -> $(stat -c %s "$out/$t.parquet") bytes"
done
