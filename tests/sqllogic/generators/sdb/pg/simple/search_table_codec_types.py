from sqllogic_gen import Test

t = Test("A question about a column gets the same answer in every codec the "
         "column can be stored in: for every type, over short runs with NULLs, "
         "long runs without, a single value and values that rise like ids, for "
         "every bit width, and after changes.")

ROWS = 130000
INTEGERS = ("uncompressed", "bitpacking", "rle", "dict", "lz4", "rle_lz4",
            "dict_lz4", "zstd", "rle_zstd", "dict_zstd")
FLOATS = ("uncompressed", "alp", "alprd", "bitpacking", "rle", "dict")
TEXTS = ("uncompressed", "dict_fsst", "dict_lz4", "fsst", "lz4")
TYPES = {
    "smallint": (INTEGERS, "{}"),
    "int": (INTEGERS, "{}"),
    "bigint": (INTEGERS, "{} * -1000000000039"),
    "numeric(38, 2)": (INTEGERS, "{} * 0.01"),
    "real": (FLOATS, "{} * 0.125"),
    "double precision": (FLOATS, "{} * 0.125"),
    "boolean": (("uncompressed", "bitpacking", "rle", "roaring"), "{} % 2 = 1"),
    "date": (("uncompressed", "auto"), "date '2000-01-01' + {}::int"),
    "timestamp": (("uncompressed", "auto"),
                  "timestamp '2000-01-01' + {} * interval '1 minute'"),
    "text": (TEXTS, "'row ' || {} || ' of the table'"),
    "varchar": (TEXTS, "'https://example.com/shop/' || {0} % 40 || '/item/' "
                       "|| {0} || repeat('/path', 9)"),
}
VALUES = {
    "short_runs": "CASE WHEN hash(i // 4) % 9 > 0 THEN hash(i // 4) % 5000 END",
    "long_runs": "hash(i // 500) % 200",
    "one_value": "5",
    "rising": "i // 5 + hash(i) % 4",
}
QUESTIONS = (
    "SELECT {c} AS c, count(*) AS n, min(i), max(i), sum(few), avg(i), "
    "min(long) FROM {table} WHERE {c} <> {v} AND few < 4 AND long <> '' "
    "GROUP BY {c} ORDER BY n DESC, c LIMIT 10",
    "SELECT count(*), min({c}), count(DISTINCT {c}), max({c}::text) "
    "FROM {table} WHERE {c} >= {v} OR {c} IS NULL",
    "SELECT * FROM {table} WHERE {c} IN ({v}, {w}) ORDER BY {c} DESC, i LIMIT 3",
    "SELECT i, {c} AS c FROM {table} WHERE {c} = {v} AND few = 1 "
    "ORDER BY {c}, long LIMIT 10",
    "SELECT {c} AS c, i FROM {table} WHERE i < 3000 ORDER BY {c}, i OFFSET 2990",
    "SELECT * FROM (SELECT {c} AS c, few, row_number() OVER (PARTITION BY {c} "
    "ORDER BY max(i)::bigint DESC) AS place FROM {table} GROUP BY {c}, few) "
    "WHERE place < 3 ORDER BY c, place LIMIT 5",
    "SELECT count(*) FROM {table} JOIN (SELECT DISTINCT {c} FROM {table} "
    "WHERE i < 500) USING ({c})",
)
NUMBERS = (
    "SELECT sum({c}), avg({c}), sum({c} + 1), sum({c} + 2) FROM {table}",
    "SELECT few, sum({c}), avg({c}), median({c}), "
    "round((stddev({c}) / avg({c}))::numeric, 4) FROM {table} GROUP BY few",
)
MORE = {
    **dict.fromkeys(("smallint", "int", "bigint", "numeric(38, 2)", "real",
                     "double precision"), NUMBERS),
    "text": (
        "SELECT count(*) FROM {table} WHERE {c} LIKE '%7 of the table%'",
        "SELECT {c} AS c, count(*) AS n FROM {table} WHERE {c} LIKE 'row 1%' "
        "GROUP BY {c} ORDER BY n DESC, c LIMIT 3",
        "SELECT few, length(string_agg(DISTINCT {c}, ',')), avg(length({c})) "
        "FROM {table} WHERE {c} <> '' GROUP BY few",
        "SELECT regexp_replace({c}, '^row ([0-9]).*$', '\\1') AS k, "
        "min(upper({c})), count(*) AS n FROM {table} GROUP BY k "
        "HAVING count(*) > 10 ORDER BY n DESC, k LIMIT 5"),
    "varchar": (
        "SELECT count(*) FROM {table} WHERE {c} LIKE '%/item/7%'",
        "SELECT {c} AS c, count(*) AS n FROM {table} WHERE {c} LIKE "
        "'https://example.com/shop/1%' GROUP BY {c} ORDER BY n DESC, c LIMIT 3",
        "SELECT few, avg(length({c})) FROM {table} WHERE {c} <> '' "
        "GROUP BY few"),
    "timestamp": (
        "SELECT date_trunc('minute', {c}) AS k, count(*) FROM {table} "
        "GROUP BY k ORDER BY k LIMIT 5",
        "SELECT date_trunc('day', {c}) AS k, count(*) FROM {table} GROUP BY k",
        "SELECT extract(hour FROM {c}) AS h, to_char({c}, 'YYYY-MM-DD') AS d, "
        "count(*) FROM {table} WHERE {c} BETWEEN {v} AND {w} GROUP BY h, d"),
}
NAMES = {kind: [f"c{number}_{codec}" for codec in codecs]
         for number, (kind, (codecs, _)) in enumerate(TYPES.items())}


def stored(kind, value):
    return f"({TYPES[kind][1].format(value)})::{kind}"


def create(table, columns):
    definitions = ", ".join(
        f"{name} {kind}" + ("" if codec == "auto"
                            else f" USING COMPRESSION {codec}")
        for name, kind, codec, _ in columns)
    values = ", ".join(value for *_, value in columns)
    t.table(table, definitions)
    t.statement(f"INSERT INTO {table} SELECT {values} FROM (SELECT row_number() "
                f"OVER () AS i FROM generate_series(1, {ROWS}))")
    t.statement("CHECKPOINT")
    return values


def every_type(table, value):
    create(table, [("i", "int", "auto", "i"), ("few", "smallint", "auto", "i % 5"),
                   ("long", "text", "auto", "repeat(md5(i::text), 4)"),
                   *((name, kind, codec, stored(kind, f"({value})::bigint"))
                     for kind, names in NAMES.items()
                     for name, codec in zip(names, TYPES[kind][0]))])


def same_answers(table, kind, question):
    answers = " UNION ALL ".join(
        "SELECT coalesce(string_agg(q::text, ' ' ORDER BY q::text), 'none') "
        "AS answer FROM ("
        + question.format(table=table, c=name, v=stored(kind, 5),
                          w=stored(kind, 77)) + ") q" for name in NAMES[kind])
    t.expect(f"SELECT count(DISTINCT answer) AS answers FROM ({answers})",
             ["answers"], [[1]])


def same_columns(rows, where="true"):
    differs = " OR ".join(f"{name} IS DISTINCT FROM {names[0]}"
                          for names in NAMES.values() for name in names[1:])
    t.expect(f"SELECT count(*) AS mismatches FROM {rows} "
             f"WHERE {where} AND ({differs})", ["mismatches"], [[0]])


t.control("substitution on")
for table, value in VALUES.items():
    t.part()
    every_type(table, value)
    for where in ("true", "few = 3", "i BETWEEN 1000 AND 1100"):
        same_columns(table, where)
    same_columns(f"(SELECT * FROM {table} ORDER BY long LIMIT 20)")
    for kind in TYPES:
        for question in (*QUESTIONS, *MORE.get(kind, ())):
            same_answers(table, kind, question)

t.part()
every_type("changed", VALUES["short_runs"])
changes = ", ".join(f"{name} = {stored(kind, 77)}"
                    for kind, names in NAMES.items() for name in names)
for change in (f"UPDATE changed SET {changes} WHERE i % 100 = 0",
               "DELETE FROM changed WHERE i % 1000 < 3",
               "BEGIN",
               "INSERT INTO changed SELECT * FROM changed WHERE i < 5000",
               "UPDATE changed SET few = 3 WHERE i < 500",
               "DELETE FROM changed WHERE i < 300",
               "COMMIT",
               "VACUUM changed"):
    t.statement(change)
    same_columns("changed", "few < 4")
path = "'${__TEST_DIR__}/changed.parquet'"
t.statement(f"COPY changed TO {path} (FORMAT parquet)")
t.expect("SELECT count(*) AS mismatches FROM (SELECT * FROM changed EXCEPT ALL "
         f"SELECT * FROM {path})", ["mismatches"], [[0]])
for name in ("few", *(names[-1] for names in NAMES.values())):
    t.expect(f"SELECT (SELECT count(DISTINCT {name}) FROM {path}) = "
             f"(SELECT count(DISTINCT {name}) FROM changed) AS same",
             ["same"], [["t"]])

t.part()
widths = create("widths", [
    *((f"{kind}{bits}_{run}", kind, codec,
       f"(hash(i // {run} + {bits}) >> {64 - bits})::{kind}")
      for kind, width in (("smallint", 16), ("int", 32), ("bigint", 64))
      for bits in range(1, width) for run, codec in ((1, "auto"), (9, "rle"))),
    *((f"text{bits}", "text", "auto",
       f"(hash(i + {bits}) >> {64 - bits})::text") for bits in range(1, 18)),
    *((f"run{bits}", "int", "rle",
       f"((i + hash(i >> {bits}) % {1 << bits}) >> {bits})::int")
      for bits in range(1, 18))])
t.expect("SELECT (SELECT bit_xor(hash(w)) FROM widths w) = (SELECT "
         f"bit_xor(hash(w)) FROM (SELECT {widths} FROM generate_series(1, {ROWS}) "
         "g(i)) w) AS same", ["same"], [["t"]])
t.write()
