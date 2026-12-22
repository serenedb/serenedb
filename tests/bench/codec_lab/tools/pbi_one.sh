#!/usr/bin/env bash
# pbi_one.sh <table>: Public BI <table>.csv.bz2 -> corpus/publicbi/<table>.parquet (8 spread row groups), temp files removed.
set -euo pipefail
t=$1
P=/home/mbkkt/data/codec/raw/publicbi
SDB=/home/mbkkt/serenedb-scan/build_perf/bin/serenedb
w=$P/tmp/$t
rm -rf "$w"
mkdir -p "$w"
trap 'rm -rf "$w"' EXIT
python3 -I -c "
import bz2, shutil, sys
with bz2.open(sys.argv[1], 'rb') as src, open(sys.argv[2], 'wb') as dst:
    shutil.copyfileobj(src, dst, 16 << 20)
" "$P/$t.csv.bz2" "$w/$t.csv"
{
	echo "SET threads = 8;"
	cat "$P/schema/$t.table.sql"
	echo "COPY \"$t\" FROM '$w/$t.csv' (DELIMITER '|', HEADER false, NULL 'null', QUOTE '', ESCAPE '');"
} >"$w/load.sql"
$SDB shell -X -no-agent --bail "$w/db.duckdb" -f "$w/load.sql" >/dev/null
rm -f "$w/$t.csv"
/home/mbkkt/data/codec/tools/sample_db.sh "$w/db.duckdb" /home/mbkkt/data/codec/corpus/publicbi
