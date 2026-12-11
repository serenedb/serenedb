HB_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
MAIN_BIN=${MAIN_BIN:?set MAIN_BIN to main's serenedb executable (a perf build)}
BRANCH_BIN=${BRANCH_BIN:?set BRANCH_BIN to the branch's serenedb executable (a perf build)}
HITS=${HITS:?set HITS to the hits parquet file (an absolute path), or a glob of its parts}
HB_OUT=${HB_OUT:-$PWD/hits_core}
HB_RESULTS=$HB_OUT/results
HB_DATA_ROOT=${HB_DATA_ROOT:-$HB_OUT}
CLK_TCK=$(getconf CLK_TCK)
NEW_ID_SHIFT=4611686018427387904
SORT_KEY="counterid, eventdate, userid"
for tool in psql pgbench bc awk ss md5sum timeout getconf; do
	if ! command -v "$tool" >/dev/null; then
		echo "$tool is missing" >&2
		exit 1
	fi
done
for tool in psql pgbench; do
	if ! out=$("$tool" --version 2>&1); then
		echo "$tool does not run: $out" >&2
		exit 1
	fi
done
mkdir -p "$HB_RESULTS" "$HB_DATA_ROOT"

warm_hits() {
	find "$(dirname "$HITS")" -maxdepth 1 -name "$(basename "$HITS")" -exec cat {} + >/dev/null
}

full_or_validate() {
	if [ "$MODE" = validate ]; then
		EVENTS_ROWS=20000
		PGB_T=3
		WRITERS=2
		READERS=1
		REPEAT=2
		BATCHES=4
	else
		EVENTS_ROWS=${HB_EVENTS_ROWS:-1000000}
		PGB_T=${HB_SECONDS:-30}
		WRITERS=${HB_WRITERS:-16}
		READERS=${HB_READERS:-4}
		REPEAT=${HB_REPEAT:-5}
		BATCHES=${HB_BATCHES:-40}
	fi
}

out_dir() {
	echo "$HB_RESULTS/$1.$2${HB_ROUND:+.r$HB_ROUND}"
}

side_bin() {
	case $1 in
	main) echo "$MAIN_BIN" ;;
	branch) echo "$BRANCH_BIN" ;;
	*)
		echo "unknown side $1, expected main or branch" >&2
		return 1
		;;
	esac
}

sort_kinds() {
	if [ "$1" = branch ] && [ "${HB_SORTED:-1}" = 1 ]; then
		echo "plain sorted"
	else
		echo plain
	fi
}

sort_clause() {
	if [ "$1" = sorted ]; then
		echo " SORTED BY ($SORT_KEY)"
	fi
}

free_port() {
	local p
	for p in $(seq 7400 7499); do
		if [ -z "$(ss -ltnH "sport = :$p")" ]; then
			echo "$p"
			return 0
		fi
	done
	return 1
}

start_server() {
	local side=$1 dir=$2 log=$3 bin i
	bin=$(side_bin "$side")
	PORT=$(free_port)
	"$bin" server "$dir" --listen="postgres://127.0.0.1:$PORT" >"$log" 2>&1 &
	SERVER_PID=$!
	PSQL=(psql -h 127.0.0.1 -p "$PORT" -U postgres -d postgres -X -q -v ON_ERROR_STOP=1)
	for i in $(seq 1 240); do
		if "${PSQL[@]}" -Atc 'SELECT 1' >/dev/null 2>&1; then
			return 0
		fi
		if ! kill -0 "$SERVER_PID" 2>/dev/null; then
			echo "serened exited, see $log" >&2
			return 1
		fi
		timeout 0.5 tail -f /dev/null || true
	done
	echo "serened did not come up, see $log" >&2
	return 1
}

stop_server() {
	if [ -n "${SERVER_PID:-}" ]; then
		kill "$SERVER_PID" 2>/dev/null || true
		wait "$SERVER_PID" 2>/dev/null || true
		SERVER_PID=
	fi
}

prepare_server() {
	q "SET GLOBAL preserve_insertion_order = false"
	if [ -n "${HB_MEMORY_LIMIT:-}" ]; then
		q "SET GLOBAL memory_limit = '$HB_MEMORY_LIMIT'"
	fi
	if [ -n "${HB_THREADS:-}" ]; then
		q "SET GLOBAL threads = $HB_THREADS"
	fi
	q "CREATE TEXT SEARCH DICTIONARY hb_dict AS split_text(case := 'lower') WITH (frequency, position)"
}

server_ticks() {
	awk '{print $14 + $15}' "/proc/$SERVER_PID/stat"
}

server_written() {
	awk '/^write_bytes:/{print $2}' "/proc/$SERVER_PID/io"
}

mark() {
	echo 5 >"/proc/$SERVER_PID/clear_refs" 2>/dev/null || true
	WRITTEN0=$(server_written)
}

peak_rss_mb() {
	awk '/^VmHWM:/{printf "%.0f", $2 / 1024}' "/proc/$SERVER_PID/status"
}

written_mb() {
	echo "scale=1; ($(server_written) - $WRITTEN0) / 1048576" | bc
}

IDLE_WINDOW=${IDLE_WINDOW:-3}
settle() {
	local start t0 last now idle_since="" now_s idle_ticks=0
	start=$(date +%s.%N)
	t0=$(server_ticks)
	last=$t0
	for _ in $(seq 1 600); do
		timeout 0.5 tail -f /dev/null || true
		now=$(server_ticks)
		now_s=$(date +%s.%N)
		if [ $((now - last)) -le $((CLK_TCK / 40)) ]; then
			if [ -z "$idle_since" ]; then
				idle_since=$now_s
				idle_ticks=$last
			fi
			if [ "$(echo "$now_s - $idle_since >= $IDLE_WINDOW" | bc)" = 1 ]; then
				SETTLE_S=$(echo "$idle_since - $start" | bc)
				BG_CPU_S=$(echo "scale=2; ($idle_ticks - $t0) / $CLK_TCK" | bc)
				return 0
			fi
		else
			idle_since=""
		fi
		last=$now
	done
	SETTLE_S=$(echo "$(date +%s.%N) - $start" | bc)
	BG_CPU_S=$(echo "scale=2; ($(server_ticks) - $t0) / $CLK_TCK" | bc)
}

record() {
	local IFS=$'\t'
	printf '%s\n' "$*" >>"$RESULTS"
}

perf_start() {
	PERF_PID=""
	if [ -n "${HB_PERF:-}" ]; then
		mkdir -p "$OUT/perf"
		perf record -g -F "${HB_PERF_FREQ:-499}" -p "$SERVER_PID" -o "$OUT/perf/$1.data" >/dev/null 2>&1 &
		PERF_PID=$!
		timeout 0.5 tail -f /dev/null || true
	fi
}

perf_stop() {
	if [ -n "${PERF_PID:-}" ]; then
		kill -INT "$PERF_PID" 2>/dev/null || true
		wait "$PERF_PID" 2>/dev/null || true
		PERF_PID=""
	fi
}

run_timed() {
	local name=$1 sql=$2 setup=${3:-} out c0 c1 ms cpu args=()
	if [ -n "$setup" ]; then
		args+=(-c "$setup")
	fi
	args+=(-c '\timing on' -c "$sql")
	perf_start "$name"
	mark
	c0=$(server_ticks)
	if ! out=$("${PSQL[@]}" "${args[@]}" 2>&1); then
		perf_stop
		record "$name" FAIL "$(printf '%s' "$out" | tr '\n\t' '  ' | cut -c1-300)"
		echo "FAIL $name: $out" >&2
		return 0
	fi
	c1=$(server_ticks)
	ms=$(printf '%s\n' "$out" | awk '/^Time: /{s += $2} END{printf "%.1f", s}')
	cpu=$(echo "scale=2; ($c1 - $c0) / $CLK_TCK" | bc)
	settle
	perf_stop
	record "$name" "$ms" "$cpu" "$BG_CPU_S" "$SETTLE_S" "$(peak_rss_mb)" "$(written_mb)"
	echo "$name: ${ms} ms, cpu ${cpu} s, background ${BG_CPU_S} s over ${SETTLE_S} s"
}

index_timed() {
	local name=$1 sql=$2 index=$3 table=$4 out want got t0 ready c0 cpu
	want=$(qa "SELECT count(*) FROM $table")
	perf_start "$name"
	mark
	c0=$(server_ticks)
	t0=$(date +%s%N)
	if ! out=$("${PSQL[@]}" -c "$sql" 2>&1); then
		perf_stop
		record "$name" FAIL "$(printf '%s' "$out" | tr '\n\t' '  ' | cut -c1-300)"
		echo "FAIL $name: $out" >&2
		return 0
	fi
	for _ in $(seq 1 36000); do
		got=$(qa "SELECT count(*) FROM $index")
		[ "$got" = "$want" ] && break
		timeout 0.1 tail -f /dev/null || true
	done
	ready=$(echo "scale=1; ($(date +%s%N) - $t0) / 1000000" | bc)
	cpu=$(echo "scale=2; ($(server_ticks) - $c0) / $CLK_TCK" | bc)
	if [ "$got" != "$want" ]; then
		perf_stop
		record "$name" FAIL "index has $got of $want rows after ${ready} ms"
		echo "FAIL $name: index has $got of $want rows after ${ready} ms" >&2
		return 0
	fi
	settle
	perf_stop
	record "$name" "$ready" "$cpu" "$BG_CPU_S" "$SETTLE_S" "$(peak_rss_mb)" "$(written_mb)"
	echo "$name: ${ready} ms until the index has all $want rows, cpu ${cpu} s, background ${BG_CPU_S} s over ${SETTLE_S} s"
}

metric() {
	qa "SELECT coalesce(max(value), 0)::BIGINT FROM sdb_metrics WHERE relation_id = (SELECT oid FROM pg_class WHERE relname = '$1') AND metric = '$2'"
}

pgb_window() {
	local prefix=$1 t0=$2 t1=$3 files
	files=("$prefix".*)
	if [ ! -e "${files[0]}" ]; then
		echo "NA NA NA NA"
		return 0
	fi
	awk -v t0="$t0" -v t1="$t1" '$3 ~ /^[0-9]+$/ { t = $5 + $6 / 1e6; if (t >= t0 && t <= t1) print $3 / 1000 }' "${files[@]}" | sort -n | awk -v d="$(echo "$t1 - $t0" | bc)" '
    { a[NR] = $1 }
    END {
      if (NR == 0 || d <= 0) { print "NA NA NA NA"; exit }
      printf "%.1f %.2f %.2f %.2f", NR / d, a[int((NR + 1) * 0.50)], a[int((NR + 1) * 0.95)], a[int((NR + 1) * 0.99)]
    }'
}

pgb_field() {
	awk -v k="$2" 'index($0, k) == 1 {sub(k, ""); print $1; exit}' "$1"
}

pgb_failed() {
	local name=$1 log=$2
	record "$name" FAIL "pgbench ran no transaction: $(head -c 300 "$log" | tr '\n\t' '  ')"
	echo "FAIL $name: pgbench ran no transaction, see $log" >&2
	head -5 "$log" >&2
}

q() {
	"${PSQL[@]}" -c "$1"
}

qa() {
	"${PSQL[@]}" -Atc "$1"
}
