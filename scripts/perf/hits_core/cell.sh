#!/usr/bin/env bash
set -euo pipefail
if [ $# -ne 5 ]; then
	echo "usage: cell.sh <main|branch> <validate|full> <pk|nopk> <insert|update|delete|upsert|replace|merge> <none|column|index>" >&2
	exit 2
fi
source "$(dirname "$0")/lib.sh"
source "$HB_DIR/sql.sh"

SIDE=$1
MODE=$2
PK=$3
OP=$4
READERS_KIND=$5
full_or_validate
TERMS=(смотреть онлайн бесплатно рецепт)
OUT=$(out_dir "$SIDE" "$MODE")
W=$OUT/pgbench
mkdir -p "$W"
RESULTS=$OUT/small.tsv
NAME=small.$PK.$OP.$READERS_KIND
DATA=$(mktemp -d -p "$HB_DATA_ROOT" "data.$SIDE.XXXX")
cleanup() {
	stop_server
	rm -rf "$DATA"
}
trap cleanup EXIT
start_server "$SIDE" "$DATA" "$OUT/serened.$NAME.log"
prepare_server

ROW="(:id, :c, :r, :c, :id, 'https://example.com/' || :r, 'title смотреть ' || :r, 'phrase онлайн ' || :c)"
VARS=$'\\set c random(1, 100000)\n\\set r random(1, 1000)'
case $OP in
insert) printf '%s\n%s\nINSERT INTO events VALUES %s;\n' '\set id random(1000000000, 9000000000000000000)' "$VARS" "$ROW" ;;
update) printf '%s\n%s\nUPDATE events SET regionid = :r WHERE id = :id;\n' "\\set id random(1, $EVENTS_ROWS)" "$VARS" ;;
delete) printf '%s\nDELETE FROM events WHERE id = :id;\n' "\\set id random(1, $EVENTS_ROWS)" ;;
upsert) printf '%s\n%s\nINSERT INTO events VALUES %s ON CONFLICT (id) DO UPDATE SET regionid = excluded.regionid;\n' "\\set id random(1, $((EVENTS_ROWS * 2)))" "$VARS" "$ROW" ;;
replace) printf '%s\n%s\nINSERT OR REPLACE INTO events VALUES %s;\n' "\\set id random(1, $((EVENTS_ROWS * 2)))" "$VARS" "$ROW" ;;
merge) printf '%s\n%s\nMERGE INTO events t USING (SELECT :id::BIGINT AS id, :r::INTEGER AS regionid) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET regionid = s.regionid WHEN NOT MATCHED THEN INSERT (id, counterid, regionid, userid, eventtime, url, title, searchphrase) VALUES (s.id, 1, s.regionid, 1, 1, %s, %s, %s);\n' "\\set id random(1, $((EVENTS_ROWS * 2)))" "$VARS" "'https://example.com/m'" "'title рецепт'" "'phrase бесплатно'" ;;
*)
	echo "unknown operation $OP" >&2
	exit 2
	;;
esac >"$W/$NAME.sql"
echo 'SELECT regionid, count(*) FROM events GROUP BY regionid ORDER BY 2 DESC LIMIT 10;' >"$W/read_column.sql"
READ_INDEX=()
for i in "${!TERMS[@]}"; do
	echo "SELECT count(*) FROM events_idx WHERE searchphrase @@ '${TERMS[$i]}';" >"$W/read_index_$i.sql"
	READ_INDEX+=(-f "$W/read_index_$i.sql")
done

KEY=""
if [ "$PK" = pk ]; then
	KEY=" PRIMARY KEY"
fi
q "CREATE TABLE events (id BIGINT$KEY, counterid INTEGER, regionid INTEGER, userid BIGINT, eventtime BIGINT, url TEXT, title TEXT, searchphrase TEXT)"
q "INSERT INTO events SELECT row_number() OVER () AS id, \"CounterID\", \"RegionID\", \"UserID\", \"EventTime\", \"URL\", \"Title\", \"SearchPhrase\" FROM $(hits_source) LIMIT $EVENTS_ROWS"
q "CREATE INDEX events_idx ON events USING inverted (searchphrase hb_dict, title hb_dict)"
q "VACUUM (COMPACT_TABLE) events" >/dev/null
settle

PGB=(pgbench -h 127.0.0.1 -p "$PORT" -U postgres -n -M prepared -T "$PGB_T" -l)
rm -f "$W/$NAME".*.lat.*
perf_start "$NAME"
mark
c0=$(server_ticks)
t0=$(date +%s.%N)
rpid=""
case $READERS_KIND in
column)
	"${PGB[@]}" -c "$READERS" -j "$READERS" --log-prefix="$W/$NAME.readers.lat" -f "$W/read_column.sql" postgres >"$W/$NAME.readers.log" 2>&1 &
	rpid=$!
	;;
index)
	"${PGB[@]}" -c "$READERS" -j "$READERS" --log-prefix="$W/$NAME.readers.lat" "${READ_INDEX[@]}" postgres >"$W/$NAME.readers.log" 2>&1 &
	rpid=$!
	;;
esac
"${PGB[@]}" -c "$WRITERS" -j "$WRITERS" --max-tries=10 --log-prefix="$W/$NAME.writers.lat" -f "$W/$NAME.sql" postgres >"$W/$NAME.writers.log" 2>&1 &
wpid=$!
buffered=0
while kill -0 "$wpid" 2>/dev/null; do
	b=$(metric events num_buffered_docs)
	if [ "$b" -gt "$buffered" ]; then
		buffered=$b
	fi
	timeout 0.5 tail -f /dev/null || true
done
wait "$wpid" || true
if [ -n "$rpid" ]; then
	wait "$rpid" || true
fi
t1=$(echo "$t0 + $PGB_T" | bc)
cpu=$(echo "scale=1; ($(server_ticks) - $c0) / $CLK_TCK" | bc)
settle
perf_stop

wfail=$(pgb_field "$W/$NAME.writers.log" "number of failed transactions: ")
wretry=$(pgb_field "$W/$NAME.writers.log" "number of transactions retried: ")
wabort=$(grep -c "aborted" "$W/$NAME.writers.log" || true)
read -r wtps wp50 wp95 wp99 <<<"$(pgb_window "$W/$NAME.writers.lat" "$t0" "$t1")"
if [ "$wtps" = NA ]; then
	pgb_failed "$NAME" "$W/$NAME.writers.log"
	exit 1
fi
rtps=NA rp50=NA rp95=NA rp99=NA rabort=NA
if [ -n "$rpid" ]; then
	read -r rtps rp50 rp95 rp99 <<<"$(pgb_window "$W/$NAME.readers.lat" "$t0" "$t1")"
	if [ "$rtps" = NA ]; then
		pgb_failed "$NAME" "$W/$NAME.readers.log"
		exit 1
	fi
	rabort=$(grep -c "aborted" "$W/$NAME.readers.log" || true)
fi
rows=$(qa "SELECT count(*) FROM events")
segments=$(metric events num_segments)
record "$NAME" "$wtps" "$wp50" "$wp99" "${wfail:-NA}" "${wretry:-NA}" "$wabort" "$rtps" "$rp50" "$rp99" "$rabort" "$cpu" "$BG_CPU_S" "$SETTLE_S" "$(peak_rss_mb)" "$(written_mb)" "$buffered" "$rows" "$segments"
echo "$SIDE $NAME: writers $wtps tps p50 $wp50 p99 $wp99 ms failed ${wfail:-NA} retried ${wretry:-NA} aborted $wabort; readers $rtps tps p50 $rp50 p99 $rp99 ms; cpu ${cpu} s, after ${BG_CPU_S} s over ${SETTLE_S} s; peak rss $(peak_rss_mb) MB, written $(written_mb) MB, buffered <= $buffered docs; rows $rows, segments $segments"
