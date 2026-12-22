from itertools import product

from sqllogic_gen import RECORDED, Test

t = Test("Conditions on the text of a path and on casts of a path, over keys "
         "that hold one kind of value and over keys that hold them all, "
         "through an index with a keyword dictionary and one that splits "
         "words, against the same conditions on a copy of the table without "
         "an index, over four segments and again after deletes and a merge: "
         "no condition ever differs.", seed=53)
rng = t.rng

NUMBERS = ["15", "15.0", "1.5e1", "15.5", "14.5", "15.4999999999999999",
           "1", "0", "-0.0", "0.5", "-0.5", "-5", "2.5", "3.5", "0.25",
           "0.05", "100", "99.95"]
WIDE_NUMBERS = ["1e-400", "9007199254740993", "18446744073709551615",
                "-9223372036854775808", "1e20", "1e30", "3.5e38", "Infinity",
                "-Infinity", "NaN", "1e400", "123456789012345678901234567890"]
WHOLE_NUMBERS = ["15", "15.0", "1", "0", "-0.0", "-5", "2.5", "3.5", "-0.5",
                 "15.4999999999999999", "100"]
WHOLE_STRINGS = ['"15"', '"-5"', '"1"', '"0"', '"3"', '" 15"', r'"\u0031"']
NUMBER_STRINGS = ['"15"', '"15.0"', '"15.5"', '"1e2"', '"-5"', '".5"',
                  '"2.5"', '"1"', '"0"', '"-0"', r'"\u0031"', '"0.25"']
ODD_NUMBER_STRINGS = ['" 15"', '"15 "', '"+5"', '"1_000"', '"0x10"',
                      '"0b11"', '"5."', '"inf"', '"nan"', '"1e400"']
BOOLEANS = ["true", "false"]
BOOLEAN_STRINGS = ['"true"', '"TRUE"', '"t"', '"F"', '"yes"', '"No"']
WORDS = ['"ant"', '"Ant"', '"ant bee"', '"bee ant"', '"anthill"', '"bee"',
         '"truth"', '"nano"', '"infinite"', '"info"', '"a_b"', '"a%b"',
         r'"a\\b"', r'"\u00e9t\u00e9"', '"{}"', '"[1]"', '"-"', '"null"']
EMPTY = ['""', '" "', '"!?"']
COMPOSITES = ["{}", "[]", '{"ant": 1}', '["ant"]', "[15]"]
MISSING = ["null", None]

TEXT_CONSTANTS = ["ant", "ANT", "ant bee", "bee ant", "truth", "true", "TRUE",
                  "t", "false", "15", "15.0", "1.5e1", "-5", "+5", "0", "-0.0",
                  "NaN", "nan", "Infinity", "1e400", " 15", "", " ", "!?",
                  "null", "{}", "[]", '{"ant": 1}', '["ant"]', "-", "été",
                  "a_b", "nope"]
TEXT_CONDITIONS = [f"$v {op} '{c}'" for c in TEXT_CONSTANTS
                   for op in ("=", "<>")] + [
    f"$v {op} '{c}'" for c in ("ant", "15", "b", "true", "")
    for op in ("<", "<=", ">", ">=")] + [
    "$v IN ('ant', 'bee')",
    "$v IN ('ant', 'true', '15')",
    "$v IN ('15', '-5', 'NaN')",
    "$v IN ('true', 'false')",
    "$v IN ('ant', NULL)",
    "$v IN ('15', NULL)",
    "$v NOT IN ('ant', 'bee')",
    "$v NOT IN ('ant', '15')",
    "$v NOT IN ('ant', NULL)",
    "$v BETWEEN 'a' AND 'b'",
    "$v BETWEEN 'b' AND 'a'",
    "$v NOT BETWEEN 'a' AND 'b'",
    "$v >= 'a' AND $v < 'b'",
    "$v = 'ant' OR $v = 'bee'",
    "$v = 'ant' OR $v = '15'",
    "$v = '15' AND id < 100",
    "$v = '15' OR id < 20",
    "($v = '15' AND id < 100) OR $v = 'bee'",
    "($v = '15' OR doc->>'w' = 'x') AND $v <> 'ant'",
    "NOT ($v = 'ant')",
    "NOT ($v = '15')",
    "NOT ($v = 'ant' OR $v LIKE 'be%')",
    "NOT ($v = 'ant' OR $v = '15')",
    "NOT ($v = 'ant' AND id < 100)",
    "NOT ($v = 'ant' OR id < 20)",
    "($v = 'ant') IS NOT TRUE",
    "($v = 'ant') IS NULL",
    "$v IS DISTINCT FROM 'ant'",
    "$v = doc->>'w'",
    "upper($v) = 'ANT'",
    "length($v) = 3",
] + [f"$v {op} '{p}'" for op in ("LIKE", "NOT LIKE", "ILIKE")
     for p in ("ant%", "a%", "%ant", "%n%", "_nt", "t%", "f%", "n%", "in%",
               "inf%", "info%", "1%", "-%", "{%", "[%", "%5", "15%", "%",
               r"a\_b%", r"a\%b", "ant", "é%", "")] + [
    "$v LIKE 'a$_b' ESCAPE '$'",
    "starts_with($v, 'an')",
    "starts_with($v, 'tr')",
    "starts_with($v, '1')",
    "starts_with($v, '')",
    "$v ^@ 'be'",
    "suffix($v, '5')",
    "contains($v, 'n')",
    "regexp_matches($v, '^an')",
    "regexp_matches($v, 'e$')",
    "regexp_matches($v, 'ANT', 'i')",
    "regexp_full_match($v, '[0-9.]+')",
]

INTEGERS = ["TINYINT", "INTEGER", "HUGEINT", "UINTEGER"]
FRACTIONS = ["DECIMAL(9,0)", "DECIMAL(10,1)", "DECIMAL(38,5)", "REAL",
             "DOUBLE"]
INTEGER_CONDITIONS = [f"$v {op} {c}" for op, c in (
    ("=", "15"), ("<>", "15"), ("<", "15"), (">=", "15"), ("=", "0"),
    (">", "0"), ("=", "3"), ("<=", "3"), ("=", "-5"), (">", "-5"))] + [
    "$v = 15.0",
    "$v > 2.5",
    "$v IN (1, 15, 16)",
    "$v IN (15, NULL)",
    "$v NOT IN (1, 15)",
    "$v BETWEEN 1 AND 15",
    "$v BETWEEN 15 AND 1",
    "$v >= 1 AND $v <= 15",
    "$v = 15 OR $v = 1",
    "$v = 15 OR doc->>'v' = 'ant'",
    "NOT ($v = 15)",
    "($v > 1) IS NOT TRUE",
    "$v IS NULL",
    "$v + 1 = 16",
]
FRACTION_CONDITIONS = INTEGER_CONDITIONS + [
    "$v = 15.5",
    "$v = 0.3",
    "$v = 0.1",
    "$v = 2.5",
    "$v >= 99.95",
    "$v < 0.5",
    "$v BETWEEN 0.05 AND 0.25",
]
WIDE_CONDITIONS = [f"$v {op} {c}"
                   for c in ("9007199254740993", "18446744073709551615",
                             "-9223372036854775808",
                             "123456789012345678901234567890", "1e20",
                             "'inf'::DOUBLE", "'nan'::DOUBLE")
                   for op in ("=", "<", ">=")]
BOOLEAN_CONDITIONS = ["$v", "NOT $v", "$v = true", "$v = false", "$v <> true",
                      "$v IN (true, false)", "$v IS NOT TRUE",
                      "$v = true OR doc->>'v' = '15'"]


def casts(types, conditions, function="CAST"):
    return [condition.replace("$v", f"{function}({path} AS {type_})")
            for type_, path, condition
            in product(types, ("doc->>'v'", "doc->'v'"), conditions)]


TEXT = [condition.replace("$v", "(doc->>'v')")
        for condition in TEXT_CONDITIONS]
SETS = [
    ("jtx_words", [WORDS, WORDS + ["null"], WORDS + EMPTY + MISSING,
                   WORDS + NUMBER_STRINGS],
     TEXT),
    ("jtx_whole", [WHOLE_NUMBERS, WHOLE_NUMBERS + ["null"], WHOLE_STRINGS,
                   WHOLE_NUMBERS + WHOLE_STRINGS + MISSING],
     casts(["SMALLINT", "INTEGER"], INTEGER_CONDITIONS)),
    ("jtx_numbers", [NUMBERS, NUMBERS + ["null"], NUMBER_STRINGS,
                     NUMBERS + NUMBER_STRINGS + MISSING],
     casts(["DECIMAL(10,1)", "REAL"], FRACTION_CONDITIONS)),
    ("jtx_any", [NUMBERS + WIDE_NUMBERS, BOOLEANS + BOOLEAN_STRINGS,
                 ODD_NUMBER_STRINGS + NUMBER_STRINGS,
                 NUMBERS + WIDE_NUMBERS + NUMBER_STRINGS + ODD_NUMBER_STRINGS
                 + BOOLEANS + BOOLEAN_STRINGS + WORDS + EMPTY + COMPOSITES
                 + MISSING],
     TEXT
     + casts(INTEGERS, INTEGER_CONDITIONS, "TRY_CAST")
     + casts(FRACTIONS, FRACTION_CONDITIONS, "TRY_CAST")
     + casts(["BIGINT", "DECIMAL(38,5)", "REAL", "DOUBLE"], WIDE_CONDITIONS,
             "TRY_CAST")
     + casts(["BOOLEAN"], BOOLEAN_CONDITIONS, "TRY_CAST")),
]
DICTIONARIES = ["jtx_kw", "jtx_split"]


def document(value):
    other = rng.choice(['"x"', '"ant"', "15"])
    if value is None:
        return rng.choice([f"'{{\"w\": {other}}}'", "'{}'", "NULL"])
    return f"'{{\"v\": {value}, \"w\": {other}}}'"


def check(conditions):
    for name, where in conditions:
        ids = "SELECT array_agg(id ORDER BY id)"
        differences = " + ".join(
            f"(ids IS DISTINCT FROM ({ids} FROM {name}_{key}{suffix} "
            f"WHERE {where}))::INTEGER"
            for key in DICTIONARIES for suffix in ("_idx", ""))
        t.query(f"SELECT matches, {differences} AS differences "
                f"FROM (SELECT count(*) AS matches, "
                f"array_agg(id ORDER BY id) AS ids "
                f"FROM {name}_plain WHERE {where})",
                ["matches", "differences"], [[RECORDED, 0]])


t.dictionary("jtx_kw", "keyword() WITH (frequency)")
t.dictionary("jtx_split", "split_text(case := 'lower') "
             "WITH (frequency, position)")
for name, segments, _ in SETS:
    for table in (*DICTIONARIES, "plain"):
        t.table(f"{name}_{table}", "id INTEGER PRIMARY KEY, doc JSON")
    for key in DICTIONARIES:
        t.index(f"{name}_{key}_idx", f"{name}_{key}", f"id, doc {key}")
    first = 0
    for values in segments:
        values = values + rng.choices(values, k=max(0, 30 - len(values)))
        rng.shuffle(values)
        rows = [f"({first + i}, {document(value)})"
                for i, value in enumerate(values)]
        first += len(rows)
        for table in (*DICTIONARIES, "plain"):
            t.insert(f"{name}_{table}", rows)
        for key in DICTIONARIES:
            t.statement(f"VACUUM (FLUSH_INDEX) {name}_{key}_idx")

for chunk in t.parts([(name, condition) for name, _, conditions in SETS
                      for condition in conditions], 160):
    t.section("Four segments.")
    check(chunk)
    t.section("After deletes and a merge.")
    names = list(dict.fromkeys(name for name, _ in chunk))
    for name, table in product(names, (*DICTIONARIES, "plain")):
        t.statement(f"DELETE FROM {name}_{table} WHERE id % 5 = 1")
    for name, key in product(names, DICTIONARIES):
        t.statement(f"VACUUM (COMPACT_INDEX) {name}_{key}_idx")
    check(chunk)
t.write()
