from sqllogic_gen import Test

N = None
CASES = {
    "mixed": ([(5, 2), (N, 1), (1, N), (9, 2), (1, 7)],
              [(N, N), (9, 1), (1, 7), (3, 1), (N, 8)]),
    "keys null in the first half": ([(10, N), (11, N)], [(20, 3), (21, 1)]),
    "keys null in the first half, then negative": ([(10, N), (11, N)], [(20, -3), (21, -1)]),
    "keys null in the second half": ([(10, 3), (11, 1)], [(20, N), (21, N)]),
    "keys null in both halves": ([(10, N), (11, N)], [(20, N), (21, N)]),
    "values null in the first half": ([(N, 1), (N, 2)], [(5, 3), (6, 4)]),
    "values null in the second half": ([(5, 3), (6, 4)], [(N, 1), (N, 9)]),
    "first half empty": ([], [(1, 1), (2, 2)]),
    "second half empty": ([(1, 1), (2, 2)], []),
    "equal keys": ([(1, 5), (2, 5)], [(3, 5), (4, 5)]),
    "second half smaller": ([(8, 8)], [(3, 3)]),
    "second half larger": ([(3, 3)], [(8, 8)]),
    "only nulls": ([(N, N)], [(N, N)]),
}
VALUES = ("v_int", "v_dbl", "v_dec", "v_ts", "v_bool", "v_str", "v_list", "v_struct")
KEYS = ("k_int", "k_dbl", "k_dec", "k_ts", "k_str", "k_list")

ANY_TYPE = ("first", "last", "any_value", "arbitrary", "min", "max", "list", "array_agg", "count",
            "approx_count_distinct", "string_agg")
NUMBERS = ("sum", "avg", "favg", "fsum", "kahan_sum", "product", "median", "mad", "stddev_pop", "stddev_samp", "var_pop",
           "var_samp", "sem", "skewness", "kurtosis", "kurtosis_pop")
PAIRS = ("corr", "covar_pop", "covar_samp", "regr_avgx", "regr_avgy", "regr_count", "regr_intercept", "regr_r2",
         "regr_slope", "regr_sxx", "regr_sxy", "regr_syy")
BY_KEY = [f"arg_{name}{nulls}" for name in ("min", "max") for nulls in ("", "_null", "_nulls_last")]
OTHERS = ["count(*)", "bit_and(v_int)", "bit_or(v_int)", "bit_xor(v_int)", "bool_and(v_bool)", "bool_or(v_bool)",
          "count_if(v_bool)", "string_agg(v_str, '|')", "quantile_disc(v_int, 0.5)", "quantile_disc(v_str, 0.5)",
          "quantile_cont(v_dbl, [0.25, 0.75])", "approx_quantile(v_dbl, 0.5)"]
OTHERS += [f"approx_top_k({value}, 2)" for value in ("v_int", "v_str", "v_list")]
OTHERS += [f"{name}({value} ORDER BY k_int{order}, id)" for name in ("first", "last", "list")
           for value in ("v_int", "v_str") for order in ("", " DESC NULLS LAST")]
OTHERS += ["string_agg(v_str, '|' ORDER BY k_int, id)"]

SIGNED = {"tinyint": "TINYINT", "smallint": "SMALLINT", "integer": "INTEGER", "bigint": "BIGINT", "hugeint": "HUGEINT"}
UNSIGNED = {"utinyint": "UTINYINT", "usmallint": "USMALLINT", "uinteger": "UINTEGER", "ubigint": "UBIGINT",
            "uhugeint": "UHUGEINT"}
FLOATING = {"real": "REAL", "double": "DOUBLE"}
DECIMAL = {"dec4": "DECIMAL(4, 1)", "dec9": "DECIMAL(9, 2)", "dec18": "DECIMAL(18, 3)", "dec38": "DECIMAL(38, 4)"}
NUMERIC = {name: f"(i - 4)::{sql}" for name, sql in {**SIGNED, **FLOATING, **DECIMAL}.items()}
NUMERIC |= {name: f"i::{sql}" for name, sql in UNSIGNED.items()}
TEMPORAL = {
    "date": "DATE '2020-01-01' + i",
    "time": "TIME '01:02:03' + i * INTERVAL 1 MINUTE",
    "timetz": "TIMETZ '01:02:03+02' + i * INTERVAL 1 MINUTE",
    "timestamp": "TIMESTAMP '2020-01-01' + i * INTERVAL 1 HOUR",
    "timestamptz": "TIMESTAMPTZ '2020-01-01' + i * INTERVAL 1 HOUR",
    "timestamp_s": "(TIMESTAMP '2020-01-01' + i * INTERVAL 1 HOUR)::TIMESTAMP_S",
    "timestamp_ms": "(TIMESTAMP '2020-01-01' + i * INTERVAL 1 HOUR)::TIMESTAMP_MS",
    "timestamp_ns": "(TIMESTAMP '2020-01-01' + i * INTERVAL 1 HOUR)::TIMESTAMP_NS",
    "timestamptz_ns": "(TIMESTAMPTZ '2020-01-01' + i * INTERVAL 1 HOUR)::TIMESTAMPTZ_NS",
    "time_ns": "(TIME '01:02:03' + i * INTERVAL 1 MINUTE)::TIME_NS",
    "interval": "(i - 4) * INTERVAL 1 DAY",
}
TYPED = {**NUMERIC, **TEMPORAL, "money": "(i - 4)::MONEY", "boolean": "i % 2 = 0", "text": "'text number ' || i",
         "short": "chr(65 + i)", "list": "CASE WHEN i IS NOT NULL THEN [i, i + 1] END"}
TIMES = ("NULL", 0, 1, 2, 3, 4, 7, 17)
PIECES = 1000
GROUPS = 30

SUMMED = [*NUMERIC, "boolean", "interval", "time", "money"]
AVERAGED = [*NUMERIC, *TEMPORAL]
MULTIPLIED = [f"sum(t_{name})" for name in SUMMED] + [f"avg(t_{name})" for name in AVERAGED]
MULTIPLIED += [f"decimal_average(t_{name})" for name in DECIMAL]
MULTIPLIED += ["sum_no_overflow(t_integer)", "sum_no_overflow(t_bigint)", "sum_no_overflow(t_dec9)", "mean(t_integer)",
               "count(t_text)", "count(*)", "count_star()", "count_if(t_boolean)", "countif(t_boolean)",
               "fsum(t_double)", "kahan_sum(t_double)", "sumkahan(t_double)", "favg(t_double)",
               "product(-(2 ^ t_double))", "product(2 ^ (200 * t_double))"]
ROUNDED = [f"{name}(t_double)" for name in ("stddev", "stddev_pop", "stddev_samp", "variance", "var_pop", "var_samp",
                                            "sem", "skewness", "kurtosis", "kurtosis_pop")]
ROUNDED += [f"{name}(t_double, t_smallint)" for name in PAIRS]
REPEATED = ["first(t_integer)", "last(t_text)", "any_value(t_text)", "arbitrary(t_text)", "min(t_integer)",
            "max(t_text)", "min(t_list)", "bit_and(t_uinteger)", "bit_or(t_hugeint)", "bit_and(t_uinteger::BIT)",
            "bit_or(t_uinteger::BIT)", "bit_xor(t_uinteger::BIT)", "bit_xor((t_text || t_text)::BLOB::BIT)",
            "bool_and(t_boolean)", "bool_or(t_boolean)", "every(t_boolean)", "arg_max_null(t_list, t_text)",
            "arg_min_nulls_last(t_integer, t_double)", "approx_count_distinct(t_text)", "string_agg(t_text, '|')",
            "string_agg(t_short, '')", "string_agg(left(t_text, 0), '')", "string_agg(left(t_text, 0), '|')",
            "group_concat(t_text, '|')", "listagg(t_text, '|')", "list(t_integer)", "list(t_text)", "list(t_list)",
            "array_agg(t_text)",
            "median(t_dec9)", "mad(t_double)", "quantile(t_integer, 0.5)", "quantile_disc(t_text, 0.3)",
            "quantile_cont(t_integer, [0.2, 0.7])", "list(t_text ORDER BY t_integer, id)",
            "string_agg(t_short, '' ORDER BY t_integer DESC, id)", "first(t_short ORDER BY id DESC)",
            "lttb(t_double, t_double, 3 ORDER BY t_double)"]
ESTIMATED = [*SIGNED, *FLOATING, *DECIMAL, *(name for name in TEMPORAL if name != "interval")]
REPEATED += [f"approx_quantile(t_{name}, [0.0, 0.5, 1.0])" for name in ESTIMATED]
REPEATED += [f"bit_xor(t_{name})" for name in (*SIGNED, *UNSIGNED)]
REPEATED += [f"{name}(t_text, t_integer)" for name in (*BY_KEY, "argmin", "argmax", "min_by", "max_by")]
REPEATED += [f"arg_{name}(t_{value}, t_{key})" for name in ("min", "max") for value in DECIMAL
             for key in ("integer", "bigint", "hugeint", "double", "text")]
STATELESS = ("ai_agg", "ai_summarize_agg", "bitstring_agg", "combine_aggr", "entropy", "histogram", "histogram_exact",
             "mode", "range_agg", "range_intersect_agg", "reservoir_quantile", "xmlagg")
STATELESS_PREFIXES = ("otel_", "st_", "ts_dict_")

t = Test("Merging the partial results of two halves gives what one pass over all rows gives, for every aggregate whose "
         "state can be exported: rows with equal keys, NULL keys and NULL values in either half, and an empty half. "
         "Merging a partial result several times gives what as many copies of its rows give.")

rows = []
for name, halves in CASES.items():
    for half, pairs in enumerate(halves):
        for value, key in pairs:
            cells = ("NULL" if cell is None else str(cell) for cell in (value, key))
            rows.append(f"('{name}', {len(rows)}, {half}, {', '.join(cells)})")
t.statement("SET threads = 1")
t.table("am_raw", "c VARCHAR, id INTEGER, half INTEGER, i INTEGER, k INTEGER")
t.insert("am_raw", rows)
t.statement("CREATE TABLE am AS SELECT c, id, half, i AS v_int, i::DOUBLE AS v_dbl, i::DECIMAL(10, 2) AS v_dec, "
            "TIMESTAMP '2020-01-01' + i * INTERVAL 1 DAY AS v_ts, i % 2 = 0 AS v_bool, 'value number ' || i AS v_str, "
            "CASE WHEN i IS NOT NULL THEN [i, i + 1] END AS v_list, "
            "CASE WHEN i IS NOT NULL THEN {'a': i} END AS v_struct, "
            "k AS k_int, k::DOUBLE AS k_dbl, k::DECIMAL(10, 2) AS k_dec, "
            "TIMESTAMP '2020-01-01' + k * INTERVAL 1 DAY AS k_ts, 'key number ' || k AS k_str, "
            "CASE WHEN k IS NOT NULL THEN [k] END AS k_list FROM am_raw ORDER BY id")


def check(call, rounded=False):
    def result(value):
        return f"round({value}, 6)" if rounded else value

    t.expect(f"WITH one_pass AS (SELECT c, {result(call)} AS want FROM am GROUP BY c), "
             f"halves AS (SELECT c, half, {call} EXPORT_STATE AS s FROM am GROUP BY c, half), "
             f"merged AS (SELECT c, {result('finalize(combine_aggr(s ORDER BY half))')} AS got FROM halves GROUP BY c) "
             "SELECT count(*) FILTER (WHERE got IS DISTINCT FROM want) AS mismatches, count(*) AS cases "
             "FROM one_pass JOIN merged USING (c)",
             ["mismatches", "cases"], [[0, len(CASES)]])


t.section("Aggregates of any type.")
for name in ANY_TYPE:
    for value in VALUES:
        check(f"{name}({value})")
t.section("Aggregates of numbers.")
for name in NUMBERS:
    check(f"{name}(v_dbl)", rounded=True)
for name in PAIRS:
    check(f"{name}(v_dbl, k_dbl)", rounded=True)
t.section("The value of the smallest or the largest key.")
for name in BY_KEY:
    for value in ("v_int", "v_str", "v_list"):
        for key in KEYS:
            check(f"{name}({value}, {key})")
t.section("Further arguments and ORDER BY.")
for call in OTHERS:
    check(call)
t.section("combine(a, b) puts the rows of a before those of b.")
for call in [f"{name}({value})" for name in ("first", "last", "any_value", "list", "string_agg")
             for value in ("v_int", "v_str")] + [f"{name}(v_int, k_int)" for name in BY_KEY]:
    t.expect(f"WITH halves AS (SELECT c, {call} AS want, {call} FILTER (WHERE half = 0) EXPORT_STATE AS a, "
             f"{call} FILTER (WHERE half = 1) EXPORT_STATE AS b FROM am GROUP BY c) "
             "SELECT count(*) FILTER (WHERE finalize(combine(a, b)) IS DISTINCT FROM want) AS mismatches, "
             "count(*) AS cases FROM halves", ["mismatches", "cases"], [[0, len(CASES)]])

t.section("combine_aggr(s, n) counts the rows of a state n times: some states not at all, others up to 17 times. The "
          "rows of the first group have no values.")
t.statement("CREATE TABLE typed AS SELECT g, piece, id, n, {} FROM (SELECT piece % {} AS g, piece, id, "
            "([{}]::BIGINT[])[1 + piece * 31 % {}] AS n, "
            "CASE WHEN g > 0 THEN nullif((piece * 7 + id * 3) % 11, 10)::INTEGER END AS i "
            "FROM range({}) p(piece), range(2) r(id) WHERE piece % 13 <> 5 OR id = 1) v ORDER BY g, piece, id".format(
                ", ".join(f"{sql} AS t_{name}" for name, sql in TYPED.items()), GROUPS, ", ".join(map(str, TIMES)),
                len(TIMES), PIECES))
t.statement("CREATE TABLE repeated AS SELECT typed.*, again FROM typed, range(17) r(again) "
            "WHERE again < greatest(n, 3) ORDER BY g, piece, again, id")
MERGES = {"n": "again < n", "3": "again < 3", "(n > 2)::BIGINT": "again = 0 AND n > 2", "0": "false",
          "NULL::BIGINT": "false"}
COUNTED = ("mixed", "thrice", "some", "none", "unknown", "in_order")


def check_times(call, result="{}"):
    merged = [f"finalize(combine_aggr(s, {times}))" for times in MERGES]
    merged.append("finalize(combine_aggr(s, n ORDER BY piece))")
    rows = [f"{call} FILTER (WHERE {rows})" for rows in (*MERGES.values(), MERGES["n"])]
    got = ", ".join(f"{result.format(value)} AS got{at}" for at, value in enumerate(merged))
    want = ", ".join(f"{result.format(value)} AS want{at}" for at, value in enumerate(rows))
    wrong = ", ".join(f"count(*) FILTER (WHERE got{at} IS DISTINCT FROM want{at}) AS {name}"
                      for at, name in enumerate(COUNTED))
    t.expect(f"WITH states AS (SELECT g, piece, any_value(n) AS n, {call} EXPORT_STATE AS s FROM typed "
             "GROUP BY g, piece), "
             f"merged AS (SELECT g, {got} FROM (SELECT * FROM states ORDER BY g, piece) t GROUP BY g), "
             f"one_pass AS (SELECT g, {want} FROM repeated GROUP BY g) "
             f"SELECT {wrong}, count(*) AS groups FROM merged JOIN one_pass USING (g)",
             [*COUNTED, "groups"], [[0] * len(COUNTED) + [GROUPS]])


for call in MULTIPLIED + REPEATED:
    check_times(call)
for call in ROUNDED:
    check_times(call, "round({}, 6)")
check_times("approx_top_k(t_text, 10)", "list_sort({})")
t.section("Joins merge states several times without being asked to, so every aggregate has a repeated merge above or "
          "no state that can be exported. A new aggregate goes into one of the two lists.")
objects = ("SELECT finalize(combine_aggr(s{})) = {{'a': 1}} AS same "
           "FROM (SELECT variant_group_object('a', 1::VARIANT) EXPORT_STATE AS s) q")
t.expect(objects.format(""), ["same"], [["t"]])
t.error(objects.format(", 2"), 'variant_group_object contains duplicate key "a"')
tested = sorted({"approx_top_k", "variant_group_object",
                 *(call.partition("(")[0] for call in MULTIPLIED + REPEATED + ROUNDED)})
t.expect("SELECT DISTINCT function_name AS missing FROM sdb_functions() WHERE function_type = 'aggregate' "
         f"AND function_name NOT IN ({', '.join(repr(name) for name in (*tested, *STATELESS))}) "
         + " ".join(f"AND NOT starts_with(lower(function_name), '{prefix}')" for prefix in STATELESS_PREFIXES)
         + " ORDER BY missing", ["missing"], [])
t.section("A state can't be counted a negative number of times, given as a constant, as a column or as a column with "
          "NULLs.")
for call in ("sum(t_integer)", "min(t_integer)", "list(t_integer)"):
    for times in ("-1", "piece - 20", "n - 20"):
        t.error(f"SELECT finalize(combine_aggr(s, {times})) FROM (SELECT piece, any_value(n) AS n, "
                f"{call} EXPORT_STATE AS s FROM typed GROUP BY piece) q",
                "combine_aggr multiplicity must be non-negative")
t.section("A frame that moves merges digests as well. Their ends stay the smallest and the largest value.")
for name in ESTIMATED:
    value = "timezone('UTC', t_timetz)" if name == "timetz" else f"t_{name}"
    t.expect("SELECT count(*) FILTER (WHERE ends IS DISTINCT FROM [low, high]) AS mismatches, count(*) > 1000 AS many "
             f"FROM (SELECT approx_quantile({value}, [0.0, 1.0]) OVER w AS ends, min({value}) OVER w AS low, "
             f"max({value}) OVER w AS high FROM typed WHERE g > 0 "
             "WINDOW w AS (ORDER BY piece, id ROWS BETWEEN 40 PRECEDING AND 40 FOLLOWING)) q",
             ["mismatches", "many"], [[0, "t"]])
t.section("No list of values holds a NULL, in whichever row it is.")
t.error("SELECT finalize(combine_aggr(to_aggregate_state(l, 'median', ['INTEGER']))) "
        "FROM (VALUES ([1, 2]), (NULL), ([3, NULL])) v(l)",
        "Invalid aggregate state - the list cannot contain NULL values")
t.section("A list without elements stays empty, however many times it is counted.")
for call in ("'list', ['INTEGER']", "'median', ['INTEGER']", "'quantile_disc', ['INTEGER', 'DOUBLE'], [NULL, 0.5]"):
    t.expect(f"SELECT count(merged) AS found, count(*) AS total FROM (SELECT n, "
             f"finalize(combine_aggr(to_aggregate_state([]::INTEGER[], {call}), n)) AS merged "
             "FROM (VALUES (0), (1), (4611686018427387904)) v(n) GROUP BY n) q", ["found", "total"], [[0, 3]])
t.write()
