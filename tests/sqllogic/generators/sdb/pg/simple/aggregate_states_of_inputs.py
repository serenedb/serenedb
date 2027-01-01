from sqllogic_gen import Test

N = None
CASES = {
    "values in both inputs": ([5, N, 1, 9, 5, 7], [5, 3, N, 8, 5, 2]),
    "one row in each input": ([4], [6]),
    "equal values": ([3, 3], [3, 3, 3]),
    "rows in the first input": ([4, 2, 4], []),
    "rows in the second input": ([], [6, 1, 6]),
    "nulls in the first input": ([N, N], [3, 8, 3]),
    "nulls in the second input": ([7, 7, 2], [N, N]),
    "nulls in both inputs": ([N], [N, N]),
}
ORDER = [3, 11, 6, 2, N, 9, 4, 12, 7, 1, 10, 8]
PARTITIONS, PARTITION_ROWS = 2, 6000

SIGNED = {"tinyint": "TINYINT", "smallint": "SMALLINT", "integer": "INTEGER", "bigint": "BIGINT", "hugeint": "HUGEINT"}
UNSIGNED = {"utinyint": "UTINYINT", "usmallint": "USMALLINT", "uinteger": "UINTEGER", "ubigint": "UBIGINT",
            "uhugeint": "UHUGEINT"}
FLOATING = {"real": "REAL", "double": "DOUBLE"}
DECIMAL = {"dec4": "DECIMAL(4, 1)", "dec9": "DECIMAL(9, 2)", "dec18": "DECIMAL(18, 3)", "dec38": "DECIMAL(38, 4)"}
NUMERIC = {name: f"(i - 4)::{sql}" for name, sql in {**SIGNED, **FLOATING, **DECIMAL}.items()}
NUMERIC |= {name: f"i::{sql}" for name, sql in UNSIGNED.items()}
HOUR = "i * INTERVAL 1 HOUR"
TEMPORAL = {
    "date": "DATE '2020-01-01' + i",
    "time": f"TIME '01:02:03' + {HOUR}",
    "timetz": f"TIMETZ '01:02:03+00' + {HOUR}",
    "timestamp": f"TIMESTAMP '2020-01-01' + {HOUR}",
    "timestamptz": f"TIMESTAMPTZ '2020-01-01' + {HOUR}",
    "timestamp_s": f"(TIMESTAMP '2020-01-01' + {HOUR})::TIMESTAMP_S",
    "timestamp_ms": f"(TIMESTAMP '2020-01-01' + {HOUR})::TIMESTAMP_MS",
    "timestamp_ns": f"(TIMESTAMP '2020-01-01' + {HOUR})::TIMESTAMP_NS",
    "timestamptz_ns": f"(TIMESTAMPTZ '2020-01-01' + {HOUR})::TIMESTAMPTZ_NS",
    "time_ns": f"(TIME '01:02:03' + {HOUR})::TIME_NS",
    "interval": "(i - 4) * INTERVAL 1 DAY",
}
ANY = {**NUMERIC, **TEMPORAL, "money": "(i - 4)::MONEY", "boolean": "i > 4", "text": "'text number ' || i",
       "blob": "('blob number ' || i)::BLOB", "list": "CASE WHEN i IS NOT NULL THEN [i, i + 1] END"}
RANGES = {"int4": "int4range(i, i + 9)", "int8": "int8range(i, i + 9)", "num": "numrange(i, i + 9)",
          "date": "daterange('2020-01-01'::DATE + i, '2020-01-10'::DATE + i)",
          "ts": f"tsrange('2020-01-01'::TIMESTAMP + {HOUR}, '2020-01-10'::TIMESTAMP + {HOUR})",
          "tstz": f"tstzrange('2020-01-01'::TIMESTAMPTZ + {HOUR}, '2020-01-10'::TIMESTAMPTZ + {HOUR})"}
KEYS = {"smallint": "k::SMALLINT", "integer": "k", "bigint": "k::BIGINT", "hugeint": "k::HUGEINT",
        "uhugeint": "k::UHUGEINT", "real": "k::REAL", "double": "k::DOUBLE", "interval": "k * INTERVAL 1 DAY",
        "text": "'key number ' || lpad(k::VARCHAR, 2, '0')", "list": "CASE WHEN k IS NOT NULL THEN [k] END"}
HISTOGRAM = ("{'scale': 0, 'zero_count': 1::DOUBLE, 'positive_offset': 0, 'positive_bucket_counts': [i, 2]::DOUBLE[], "
             "'negative_offset': 0, 'negative_bucket_counts': [1, i]::DOUBLE[]}")
MOMENTS = ("stddev_pop", "stddev_samp", "var_pop", "var_samp", "sem", "skewness", "kurtosis", "kurtosis_pop", "fsum",
           "kahan_sum", "favg", "product", "mad", "median")
PAIRS = ("corr", "covar_pop", "covar_samp", "regr_avgx", "regr_avgy", "regr_count", "regr_intercept", "regr_r2",
         "regr_slope", "regr_sxx", "regr_sxy", "regr_syy")
SERIES = ("otel_changes", "otel_delta", "otel_deriv", "otel_idelta", "otel_increase", "otel_irate", "otel_rate",
          "otel_resets")

FRAMES = {"ORDER BY id ROWS BETWEEN 3 PRECEDING AND 1 FOLLOWING": "b.id BETWEEN a.id - 3 AND a.id + 1",
          "ROWS UNBOUNDED PRECEDING": "b.id <= a.id"}

t = Test("Rows aggregated apart, whose states are then merged, give what one pass over all rows gives, whatever the "
         "aggregate and the type. The inputs of a UNION ALL are aggregated apart, also when only one of them has rows or "
         "values. So are the parts of a frame that moves over the rows, and those of a large partition of a window.")


def create(table, columns, source):
    t.statement(f"CREATE TABLE {table} AS SELECT * EXCLUDE (i, k), "
                + ", ".join(f"{sql} AS {name}" for name, sql in columns.items()) + f" FROM {source}")


def select(call, names, result):
    return "SELECT g, " + ", ".join(f"{result.format(call.format(name))} AS {name}" for name in names)


def compare(names, one_pass, merged, rows):
    wrong = ", ".join(f"count(*) FILTER (WHERE a.{name} IS DISTINCT FROM b.{name}) AS {name}" for name in names)
    t.expect(f"WITH a AS ({one_pass}), b AS ({merged}) SELECT {wrong}, count(*) AS compared FROM a JOIN b USING (g)",
             [*names, "compared"], [[0] * len(names) + [rows]])


def check_frames(call, names, result="{}"):
    for frame, inside in FRAMES.items():
        compare(names, f"{select(call[:-1] + ' ORDER BY id)', names, result)} FROM (SELECT b.* REPLACE (a.id AS g) "
                f"FROM typed a JOIN typed b ON {inside}) q GROUP BY g",
                f"{select(f'{call} OVER ({frame})', names, result)} FROM (SELECT * REPLACE (id AS g) FROM typed) q",
                len(rows))


def check(call, names, result="{}"):
    calls = select(call, names, result)
    compare(names, f"{calls} FROM typed GROUP BY g",
            f"{calls} FROM (SELECT * FROM typed WHERE part = 0 UNION ALL SELECT * FROM typed WHERE part = 1) q "
            "GROUP BY g", len(CASES))
    check_frames(call, names, result)


def check_in_order(call, names):
    calls = select(call, names, "{}").replace("g", "1 AS g", 1)
    for case in CASES:
        rows = f"SELECT * FROM typed WHERE g = '{case}'"
        compare(names, f"{calls} FROM ({rows}) q",
                f"{calls} FROM ({rows} AND part = 0 UNION ALL {rows} AND part = 1) q", 1)


def check_partitions(call, names, result="{}"):
    compare(names, f"{select(call, names, result)} FROM partitions GROUP BY g",
            f"{select(call + ' OVER (PARTITION BY g)', names, result)} FROM partitions", PARTITIONS * PARTITION_ROWS)


VALUES = {f"t_{name}": sql for name, sql in ANY.items()}
t.statement("SET SESSION preserve_insertion_order = true")
rows = [[], []]
for case, (name, inputs) in enumerate(CASES.items()):
    keys = (N if key is N else (len(ORDER) * case + key) * 37 % 97 for key in ORDER)
    for part, values in enumerate(inputs):
        rows[part] += [(name, value, next(keys)) for value in values]
rows = [(part, *row) for part in (0, 1) for row in rows[part]]
t.table("raw_rows", "id INTEGER, part INTEGER, g VARCHAR, i INTEGER, k INTEGER")
t.insert("raw_rows", [f"({at}, {part}, '{name}', " + ", ".join("NULL" if cell is None else str(cell) for cell in cells)
                      + ")" for at, (part, name, *cells) in enumerate(rows)])
create("typed",
       VALUES | {f"k_{name}": sql for name, sql in KEYS.items()}
       | {f"r_{name}": f"CASE WHEN i IS NOT NULL THEN {sql} END" for name, sql in RANGES.items()}
       | {"histogram": f"CASE WHEN i IS NOT NULL THEN {HISTOGRAM} END",
          "buckets": "CASE WHEN i IS NOT NULL THEN [i, 2, 1] END"}
       | {f"at_{unit}": f"(TIMESTAMP '2020-01-01' + id * INTERVAL 1 SECOND)::{sql}"
          for unit, sql in {"ns": "TIMESTAMP_NS", "us": "TIMESTAMP", "tz": "TIMESTAMPTZ"}.items()},
       "raw_rows ORDER BY id")

t.section("The rows arrive in the order of the inputs.")
for name in ("first", "last", "any_value", "list"):
    check_in_order(f"{name}(t_{{}})", ANY)
check_in_order("string_agg(t_{}::VARCHAR, '|')", ANY)
check_in_order("lttb(k_{}, t_double, 3)", FLOATING)
check_in_order("lttb(at_{}, t_real, 3)", ["ns", "us", "tz"])
check_in_order("variant_group_object(id::VARCHAR, t_{}::VARIANT)::VARCHAR", ["integer", "text", "list"])
check_in_order("xmlagg(('<a>' || t_{} || '</a>')::XML)::VARCHAR", ["text"])
t.section("In a window, first and last are first_value and last_value; these names are the aggregates.")
for call in ("arbitrary(t_{})", '"Last"(t_{})', "any_value(t_{})", "list(t_{})", "string_agg(t_{}::VARCHAR, '|')"):
    check_frames(call, ANY)

t.section("No aggregate is replaced by others that give the same result.")
t.statement("SET disabled_optimizers = 'aggregate_function_rewriter'")
t.section("Values of any type.")
for name in ("min", "max", "count", "approx_count_distinct"):
    check(f"{name}(t_{{}})", ANY)
for name in ("min", "max"):
    check(f"{name}(t_{{}}, 2)", ANY)
check("quantile_disc(t_{}, 0.3)", ANY)
check("approx_top_k(t_{}, 9)", ANY, "list_sort({})")
t.section("Numbers and times.")
check("sum(t_{})", [*NUMERIC, "boolean", "interval", "time", "money"])
check("sum_no_overflow(t_{})", ["integer", "bigint", *DECIMAL])
check("avg(t_{})", [*NUMERIC, *TEMPORAL])
check("quantile_cont(t_{}, 0.3)", [*NUMERIC, *[name for name in TEMPORAL if name not in ("time_ns", "interval")]])
check("decimal_average(t_{})", DECIMAL)
for name in ("histogram", "histogram_exact"):
    check(name + "(t_{0}, [1, 3]::{0}[])", [*SIGNED, *UNSIGNED, *FLOATING])
    check(name + "(t_{0}, [false, true])", ["boolean"])
for fraction in ("0.5", "[0.25, 0.75]"):
    check(f"reservoir_quantile(t_{{}}, {fraction})", [*SIGNED, *FLOATING, *DECIMAL])
    check(f"approx_quantile(t_{{}}, {fraction})", [*SIGNED, *FLOATING, *DECIMAL])
for name in ("bit_and", "bit_or", "bit_xor"):
    check(f"{name}(t_{{}})", [*SIGNED, *UNSIGNED])
check("bitstring_agg(t_{}, -4, 9)", SIGNED)
check("bitstring_agg(t_{}, 0, 9)", UNSIGNED)
check("{}(t_boolean)", ("bool_and", "bool_or", "count_if"))
check("{}(t_double)", MOMENTS, "round({}, 6)")
check("{}(t_double, k_double)", PAIRS, "round({}, 6)")
t.section("The value of the smallest or the largest key, and the values of the two smallest or largest ones.")
for name in [f"arg_{end}{nulls}" for end in ("min", "max") for nulls in ("", "_null", "_nulls_last")]:
    for value in ("integer", "bigint", "double", "dec4", "dec38", "text", "date", "timestamp", "list"):
        check(f"{name}(t_{value}, k_{{}})", KEYS)
for name in [f"arg_{end}{nulls}" for end in ("min", "max") for nulls in ("", "_nulls_last")]:
    for value in ("integer", "bigint", "real", "double", "text", "list"):
        check(f"{name}(t_{value}, k_{{}}, 2)", KEYS)
t.section("Ranges.")
for name in ("range_agg", "range_intersect_agg"):
    check(f"{name}(r_{{}})", RANGES)
    check(f"{name}({{0}}multirange(r_{{0}}))", RANGES)
t.section("Geometries.")
check("{}(st_point(t_double, k_double))",
      ("st_union_agg", "st_memunion_agg", "st_intersection_agg", "st_envelope_agg", "st_extent_agg"),
      "st_astext(st_normalize({}))")
t.section("Series and histograms of telemetry.")
for unit in ("ns", "us", "tz"):
    check(f"{{}}(t_double, at_{unit})", SERIES, "round({}, 6)")
    check(f"{{}}(t_double, at_{unit}, 5)", ["otel_predict_linear"], "round({}, 6)")
    check(f"{{}}(histogram, at_{unit})", ["otel_increase"])
    check(f"{{}}(buckets, at_{unit})", ["otel_increase"])
for shape in ("histogram", "buckets, [1, 2]"):
    check(f"{{}}(0.5, {shape})", ["otel_histogram_quantile"], "round({}, 6)")
    check(f"{{}}(0, 2, {shape})", ["otel_histogram_fraction"], "round({}, 6)")
    check(f"{{}}({shape})", ["otel_histogram_stddev", "otel_histogram_stdvar"], "round({}, 6)")

t.section("A GROUP BY counts the values first for these three. A window that does not become a join with a GROUP BY "
          "aggregates the rows: each thread a part of the partition, whose most frequent value is not that of the whole "
          "partition.")
t.statement("SET disabled_optimizers = 'window_self_join'")
t.statement("SET threads = 4")
create("partitions", VALUES,
       "(SELECT r // {0} AS g, NULL AS k, (CASE WHEN r % 10 < 3 THEN 5 WHEN r % 10 > 3 THEN [3, 7, 1][1 + r % {0} // 2048] "
       "END)::INTEGER AS i FROM range({1}) s(r)) q".format(PARTITION_ROWS, PARTITIONS * PARTITION_ROWS))
check_partitions("mode(t_{})", ANY)
check_partitions("entropy(t_{})", ANY, "round({}, 6)")
check_partitions("histogram(t_{})", ANY)
t.expect("SELECT g, mode(t_integer) AS mode, count(DISTINCT t_integer) AS different FROM partitions GROUP BY g",
         ["g", "mode", "different"], [[0, 1, 4], [1, 1, 4]])
t.write()
