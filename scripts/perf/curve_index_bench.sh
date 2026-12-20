#!/usr/bin/env bash

set -euo pipefail

ROOT="$(cd "$(dirname "$0")"/../.. && pwd)"
SERENED_BIN="${CURVE_BENCH_BIN:-${ROOT}/build_perf/bin/serened}"
ROWS="${CURVE_BENCH_ROWS:-1000000}"
BOXES="${CURVE_BENCH_BOXES:-50}"
PASSES="${CURVE_BENCH_PASSES:-3}"
SEED="${CURVE_BENCH_SEED:-1099}"
THREADS="${CURVE_BENCH_THREADS:-0 1}"
TABLES="${CURVE_BENCH_TABLES:-ind cor}"
INDEXES="${CURVE_BENCH_INDEXES:-granular norm32 hnorm32}"
BUILD_THREADS="${CURVE_BENCH_BUILD_THREADS:-4}"
DIMENSIONS="${CURVE_BENCH_DIMENSIONS:-3}"
PORT="${CURVE_BENCH_PORT:-6471}"
SEGMENT_MEMORY_MAX="${CURVE_BENCH_SEGMENT_MEMORY_MAX:-}"
INTERVALS="${CURVE_BENCH_INTERVALS:-64}"
if [[ ! -x "${SERENED_BIN}" ]]; then
	echo "missing ${SERENED_BIN}; set CURVE_BENCH_BIN" >&2
	exit 1
fi
for value in "${BUILD_THREADS}" "${ROWS}" "${BOXES}" "${PASSES}" "${SEED}"; do
	if [[ ! "${value}" =~ ^[1-9][0-9]*$ ]]; then
		echo "CURVE_BENCH_BUILD_THREADS, _ROWS, _BOXES, _PASSES and _SEED must be positive integers" >&2
		exit 1
	fi
done
case "${DIMENSIONS}" in
2 | 3 | 4) ;;
*)
	echo "CURVE_BENCH_DIMENSIONS must be 2, 3 or 4" >&2
	exit 1
	;;
esac
POINT_COLUMNS="x, y, z"
POINT_SCHEMA="x DOUBLE, y DOUBLE, z DOUBLE"
NORMALIZE_LOWER="-1, -1, -1"
NORMALIZE_UPPER="1001, 1001, 1001"
if [[ "${DIMENSIONS}" == 2 ]]; then
	POINT_COLUMNS="x, y"
	POINT_SCHEMA="x DOUBLE, y DOUBLE"
	NORMALIZE_LOWER="-1, -1"
	NORMALIZE_UPPER="1001, 1001"
elif [[ "${DIMENSIONS}" == 4 ]]; then
	POINT_COLUMNS+=", w"
	POINT_SCHEMA+=", w DOUBLE"
	NORMALIZE_LOWER+=", -1"
	NORMALIZE_UPPER+=", 1001"
fi
TABLE_OPTIONS="compaction_interval = 0"
if [[ -n "${SEGMENT_MEMORY_MAX}" ]]; then
	if [[ ! "${SEGMENT_MEMORY_MAX}" =~ ^[1-9][0-9]*$ ]]; then
		echo "CURVE_BENCH_SEGMENT_MEMORY_MAX must be a positive byte count" >&2
		exit 1
	fi
	TABLE_OPTIONS+=", segment_memory_max = ${SEGMENT_MEMORY_MAX}"
fi

curve_call() {
	case "$1" in
	curve) echo "sdb_curve(ROW(${POINT_COLUMNS}))" ;;
	hilbert) echo "sdb_curve(ROW(${POINT_COLUMNS}), kind := 'hilbert')" ;;
	curve32) echo "sdb_curve(ROW(${POINT_COLUMNS}), max_level := 32)" ;;
	hnorm32 | hnorm42 | hnorm64) echo "sdb_curve(ROW(${POINT_COLUMNS}), kind := 'hilbert', max_level := ${1#hnorm}, lower := ROW(${NORMALIZE_LOWER}), upper := ROW(${NORMALIZE_UPPER}))" ;;
	norm32 | norm42 | norm64) echo "sdb_curve(ROW(${POINT_COLUMNS}), max_level := ${1#norm}, lower := ROW(${NORMALIZE_LOWER}), upper := ROW(${NORMALIZE_UPPER}))" ;;
	*)
		echo "unknown index variant: $1" >&2
		return 1
		;;
	esac
}

if [[ ! "${PORT}" =~ ^[0-9]+$ ]] || [[ -n "$(ss -ltnH "sport = :${PORT}")" ]]; then
	echo "port ${PORT} is invalid or in use" >&2
	exit 1
fi

DATA_DIR="$(mktemp -d "${TMPDIR:-/tmp}/curve-bench-XXXXXX")"
LOG="${DATA_DIR}.log"

"${SERENED_BIN}" "${DATA_DIR}" --listen "postgres://127.0.0.1:${PORT}" >"${LOG}" 2>&1 &
SERENED_PID=$!
cleanup() {
	kill "${SERENED_PID}" 2>/dev/null || true
	wait "${SERENED_PID}" 2>/dev/null || true
	rm -rf "${DATA_DIR}"
}
trap cleanup EXIT

PSQL=(psql -h 127.0.0.1 -p "${PORT}" -U postgres -d postgres -X -q -v ON_ERROR_STOP=1)
check_server() {
	kill -0 "${SERENED_PID}" &&
		ss -ltnpH "sport = :${PORT}" | awk -v owner="pid=${SERENED_PID}," '!index($0, owner) {bad = 1} END {exit bad || !NR}'
}

run_sql() {
	check_server || return
	"${PSQL[@]}" -At "$@"
}

READY=false
for _ in $(seq 1 120); do
	if ! kill -0 "${SERENED_PID}" >/dev/null 2>&1; then
		echo "server failed to start; see ${LOG}" >&2
		exit 1
	fi
	if grep -q 'ready for business' "${LOG}" &&
		run_sql -c 'SELECT 1' >/dev/null 2>&1; then
		READY=true
		break
	fi
	sleep 0.5
done
if [[ "${READY}" != true ]]; then
	echo "server did not become ready; see ${LOG}" >&2
	exit 1
fi

sql() {
	run_sql -c "SET threads = ${BUILD_THREADS}" -c "$1"
}

seconds() {
	check_server || return
	python3 -c '
from subprocess import DEVNULL, run
from sys import argv
from time import monotonic

start = monotonic()
run(argv[1:], stdout=DEVNULL, check=True)
print(f"{monotonic() - start:.2f}")
' "${PSQL[@]}" -At -c "SET threads = ${BUILD_THREADS}" -c "$1"
}

coprime_modulus() {
	local modulus a b remainder
	modulus=$((ROWS + $1))
	while true; do
		a=${modulus}
		b=$2
		while ((b != 0)); do
			remainder=$((a % b))
			a=${b}
			b=${remainder}
		done
		if ((a == 1)); then
			echo "${modulus}"
			return
		fi
		modulus=$((modulus + 1))
	done
}

table_metric() {
	sql "SELECT value FROM sdb_metrics WHERE relation_id = '$1'::regclass AND metric = '$2'"
}

compact() {
	sql "VACUUM (COMPACT_TABLE) $1" >/dev/null
	if [[ "$(table_metric "$1" num_segments)" != 1 ]]; then
		echo "could not compact $1 into one segment; see ${LOG}" >&2
		exit 1
	fi
}

boxes() {
	awk -v table="$1" -v half="$2" -v axes="$3" -v seed="$4" -v count="${BOXES}" -v dimensions="${DIMENSIONS}" 'BEGIN {
		srand(seed + 10 * half + (axes == 2 ? 3 : axes))
		for (i = 0; i < count; i++) {
			x = 100 + rand() * 800
			y = table == "cor" ? x : 100 + rand() * 800
			z = table == "cor" ? x : 100 + rand() * 800
			if (axes == 1) {
				printf "%.3f NULL NULL %.3f NULL NULL", x - half, x + half
				if (dimensions == 4) printf " NULL NULL"
			} else {
				printf "%.3f %.3f %.3f %.3f %.3f %.3f", x - half, y - half, z - half, x + half, y + half, z + half
				if (dimensions == 4) {
					w = table == "cor" ? x : 100 + rand() * 800
					printf " %.3f %.3f", w - half, w + half
				}
			}
			printf "\n"
		}
	}'
}

statements() {
	local kind where call lower upper x0 y0 z0 x1 y1 z1 w0 w1
	while read -r x0 y0 z0 x1 y1 z1 w0 w1; do
		where="x BETWEEN ${x0} AND ${x1}"
		if [[ "${y0}" != NULL ]]; then
			where+=" AND y BETWEEN ${y0} AND ${y1}"
		fi
		lower="${x0}, ${y0}"
		upper="${x1}, ${y1}"
		if [[ "${DIMENSIONS}" != 2 ]]; then
			lower+=", ${z0}"
			upper+=", ${z1}"
			if [[ "${z0}" != NULL ]]; then
				where+=" AND z BETWEEN ${z0} AND ${z1}"
			fi
		fi
		if [[ "${DIMENSIONS}" == 4 ]]; then
			lower+=", ${w0}"
			upper+=", ${w1}"
			if [[ "${w0}" != NULL ]]; then
				where+=" AND w BETWEEN ${w0} AND ${w1}"
			fi
		fi
		printf 'table\tSELECT %s FROM %s WHERE %s;\n' "$2" "$1" "${where}"
		for kind in ${INDEXES}; do
			if [[ "${kind}" == granular ]]; then
				printf 'granular\tSELECT %s FROM %s_granular WHERE %s;\n' "$2" "$1" "${where}"
			else
				call=$(curve_call "${kind}") || return
				printf '%s\tSELECT %s FROM %s_%s WHERE %s @@ ts_between(ROW(%s), ROW(%s), true, true);\n' \
					"${kind}" "$2" "$1" "${kind}" "${call}" "${lower}" "${upper}"
			fi
		done
	done <<<"$3"
}

query_settings() {
	if [[ "$1" != 0 ]]; then
		echo "SET threads = $1;"
	fi
	echo "SET sdb_curve_max_intervals = $2;"
}

timed() {
	local shuffled timings
	shuffled=$(python3 -c '
from random import Random
from sys import argv, stdin, stdout

lines = stdin.readlines()
Random(int(argv[1])).shuffle(lines)
stdout.writelines(lines)
	' "$1" <<<"$3") || return
	timings=$({
		query_settings "$2" "$4"
		echo '\timing on'
		cut -f2 <<<"${shuffled}"
	} | run_sql | awk '/^Time: /{print $2}') || return
	if [[ -z "${timings}" || $(wc -l <<<"${shuffled}") -ne $(wc -l <<<"${timings}") ]]; then
		echo "unexpected number of query timings" >&2
		return 1
	fi
	paste <(cut -f1 <<<"${shuffled}") <(printf '%s\n' "${timings}")
}

summary() {
	sort -k1,1 -k2,2g | awk '
		function flush() {
			if (n) {
				printf " %s %.3f/%.3f", kind, sum / n, (v[int((n + 1) / 2)] + v[int(n / 2) + 1]) / 2
			}
		}
		$1 != kind {
			flush()
			kind = $1
			n = 0
			sum = 0
		}
		{
			v[++n] = $2
			sum += $2
		}
		END {
			flush()
		}
	'
}

verify() {
	local list expected kind
	list=$(statements "$1" 'count(*), sum(hash(id)::HUGEINT)' "$3") || return
	expected=$({
		query_settings "$4" "$5"
		awk -F'\t' '$1 == "table" {print $2}' <<<"${list}"
	} | run_sql) || return
	for kind in ${INDEXES}; do
		local actual
		actual=$({
			query_settings "$4" "$5"
			awk -F'\t' -v kind="${kind}" '$1 == kind {print $2}' <<<"${list}"
		} | run_sql) || return
		if [[ "${actual}" != "${expected}" ]]; then
			echo "result mismatch: $1 ${kind} $2" >&2
			exit 1
		fi
	done
	awk -F'|' '{print $1}' <<<"${expected}"
}

profile() {
	local kind
	for kind in ${INDEXES}; do
		{
			query_settings "$2" "$3"
			awk -F'\t' -v kind="${kind}" '$1 == kind {print "EXPLAIN (ANALYZE, FORMAT compact) " $2}' <<<"$1"
		} | run_sql | awk -v kind="${kind}" -v boxes="${BOXES}" '
			function counter(label,    value) {
				if (!match($0, label ": [0-9,]+")) return 0
				value = substr($0, RSTART, RLENGTH)
				gsub(/[^0-9]/, "", value)
				return value + 0
			}
			/Index Filter Prepare:/ {prepared++}
			/Posting Lists:/ {
				lists += counter("Posting Lists")
				postings += counter("Postings")
			}
			END {
				if (!prepared) {
					print "No index preparation profile for " kind > "/dev/stderr"
					exit 1
				}
				printf " %s %.1f/%.1f", kind, lists / boxes, postings / boxes
			}
		' || return
	done
}

measure() {
	local t=$1 half=$2 axes=$3 threads=$4 label=$5 limit=$6 pass list queries times all="" rows=""
	list=$(boxes "${t}" "${half}" "${axes}" "${SEED}")
	queries=$(statements "${t}" 'max(id)' "${list}")
	timed "${SEED}" "${threads}" "${queries}" "${limit}" >/dev/null
	local counters
	counters=$(profile "${queries}" "${threads}" "${limit}")
	echo "profile ${t} ${label} threads ${threads}: mean warm-up lists/postings${counters}"
	for pass in $(seq 1 "${PASSES}"); do
		list=$(boxes "${t}" "${half}" "${axes}" "$((SEED + pass))")
		queries=$(statements "${t}" 'max(id)' "${list}")
		times=$(timed "$((SEED + pass))" "${threads}" "${queries}" "${limit}")
		all+="${times}"$'\n'
		echo "pass ${pass} ${t} ${label} threads ${threads}:$(summary <<<"${times}")"
		rows+="$(verify "${t}" "${label}" "${list}" "${threads}" "${limit}")"$'\n'
	done
	echo "query ${t} ${label} threads ${threads}: mean rows $(awk 'NF {sum += $1; n++} END {printf "%.0f", sum / n}' <<<"${rows}"), mean/median ms$(awk 'NF' <<<"${all}" | summary)"
}

X_MOD=$(coprime_modulus 3 48271)
Y_MOD=$(coprime_modulus 33 69621)
Z_MOD=$(coprime_modulus 37 40699)
SCALE=$((ROWS >= 1000 ? ROWS / 1000 : 1))
INDEPENDENT_Z=""
CORRELATED_Z=""
INDEPENDENT_W=""
CORRELATED_W=""
if [[ "${DIMENSIONS}" != 2 ]]; then
	INDEPENDENT_Z=", ((i*40699+321)%${Z_MOD})::DOUBLE/${SCALE}"
	CORRELATED_Z=", x+(id%11-5)*0.1"
fi
if [[ "${DIMENSIONS}" == 4 ]]; then
	W_MOD=$(coprime_modulus 51 38873)
	INDEPENDENT_W=", ((i*38873+547)%${W_MOD})::DOUBLE/${SCALE}"
	CORRELATED_W=", x+(id%13-6)*0.1"
fi

create_table() {
	sql "CREATE TABLE $1(id BIGINT PRIMARY KEY, ${POINT_SCHEMA}) WITH (${TABLE_OPTIONS})"
}

echo "rows ${ROWS} dimensions ${DIMENSIONS} build threads ${BUILD_THREADS} boxes ${BOXES} passes ${PASSES} seed ${SEED}"
create_table ind
sql "INSERT INTO ind SELECT i, ((i*48271)%${X_MOD})::DOUBLE/${SCALE},
	((i*69621+123)%${Y_MOD})::DOUBLE/${SCALE}${INDEPENDENT_Z}${INDEPENDENT_W}
	FROM generate_series(1::BIGINT, ${ROWS}::BIGINT) g(i)"
if [[ " ${TABLES} " == *" cor "* ]]; then
	create_table cor
	sql "INSERT INTO cor SELECT id, x, x+(id%7-3)*0.1${CORRELATED_Z}${CORRELATED_W} FROM ind"
fi

for t in ${TABLES}; do
	line="build ${t}:"
	for kind in ${INDEXES}; do
		copy="${t}_${kind}_data"
		create_table "${copy}"
		sql "INSERT INTO ${copy} SELECT * FROM ${t}"
		if [[ "${kind}" == granular ]]; then
			keys="id, ${POINT_COLUMNS}"
		else
			call=$(curve_call "${kind}")
			keys="id, (${call})"
		fi
		elapsed=$(seconds "CREATE INDEX ${t}_${kind} ON ${copy} USING inverted(${keys})")
		line+=" ${kind} ${elapsed} s"
	done
	echo "${line}"
done

start=$(date +%s)
for t in ${TABLES}; do
	compact "${t}"
	for kind in ${INDEXES}; do
		compact "${t}_${kind}_data"
	done
done
echo "compact: $(($(date +%s) - start)) s"
for t in ${TABLES}; do
	base_size=$(table_metric "${t}" index_size)
	echo "size ${t}: ${base_size} bytes"
	for kind in ${INDEXES}; do
		size=$(table_metric "${t}_${kind}_data" index_size)
		echo "size ${t}_${kind}: ${size} bytes ($((size - base_size)) bytes above base table)"
	done
done

for limit in ${INTERVALS}; do
	for threads in ${THREADS}; do
		for t in ${TABLES}; do
			for half in 0.5 5 25 50 100; do
				measure "${t}" "${half}" "${DIMENSIONS}" "${threads}" "box ±${half} budget ${limit}" "${limit}"
			done
			measure "${t}" 5 1 "${threads}" "one axis budget ${limit}" "${limit}"
		done
	done
done
