from itertools import product

from sqllogic_gen import RECORDED, Test

t = Test("Casts to DOUBLE and BOOLEAN of JSON values of every kind, numbers "
         "and booleans written as strings included, through an index on every "
         "path and an index on the key, against the same conditions on a copy "
         "of the table without an index, over three segments and again after "
         "deletes and a merge: no condition ever differs.", seed=47)
rng = t.rng

NUMBERS = ["15", "15.0", "1.5e1", "15.5", "1", "0", "-0.0", "0.5", "-5",
           "1e-400", "9007199254740993", "18446744073709551615",
           "-9223372036854775808", "1e20", "Infinity", "-Infinity", "NaN"]
WIDE_NUMBERS = ["1e400", "-1e400", "18446744073709551616",
                "-9223372036854775809", "123456789012345678901234567890"]
NUMBER_STRINGS = ['"15"', '"15"', '"15.5"', '"1e3"', '"-5"', '".5"', '"5."',
                  '"1"', '"0"', '"-0"', '"inf"', '"-Infinity"', '"NaN"',
                  '"1e400"', '"9007199254740993"', r'"\u0031"', '" 15"',
                  r'"\t-5"', '"  inf"', '"nan(undefined)"']
BOOLEANS = ["true", "false"]
BOOLEAN_STRINGS = ['"true"', '"TRUE"', '"t"', '"F"', '"yes"', '"No"',
                   '"False"', r'"\u0074"']
TEXTS = ['" 15 "', '"15 "', '" true"', '"+5"', '"1_000"', '"0x10"', '""',
         '"abc"', '"on"', '"2026-12-01"', '"nano"', '"infinite"', '"truth"',
         '"-"', '"."', '"nan(1"', '"network (new)"']
MISSING = ["null", None]

DOUBLE_CONSTANTS = ["15", "15.5", "1", "0", "0.5", "-5", "1000",
                    "9007199254740992", "1e20", "18446744073709551616",
                    "'inf'::DOUBLE", "'-inf'::DOUBLE",
                    "'nan'::DOUBLE"]
DOUBLE_CONDITIONS = [f"{{}} {op} {c}" for c in DOUBLE_CONSTANTS
                     for op in ("=", "<>", "<", "<=", ">", ">=")] + [
    "{} IN (1, 15)",
    "{} IN (0, 1, 1000, 77)",
    "{} NOT IN (1, 15)",
    "{} BETWEEN 0 AND 15",
    "{} NOT BETWEEN 0 AND 15",
    "{0} >= 0 AND {0} < 15",
    "({0} >= 0.5 AND {0} < 15) OR {0} = 1000",
    "{0} = 15 OR {0} = 1",
    "NOT ({} = 15)",
    "NOT ({0} >= 1 AND {0} <= 15)",
    "NOT ({} = 1 OR id < 20)",
    "{} = 1 AND id < 60",
    "({} > 1) IS NOT TRUE",
    "{} IS DISTINCT FROM 15",
    "{} IS NULL",
    "{} IS NOT NULL",
]
BOOLEAN_CONDITIONS = [
    "{}",
    "NOT {}",
    "{} = true",
    "{} = false",
    "{} <> true",
    "{} <> false",
    "{} < true",
    "{} <= false",
    "{} > false",
    "{} >= false",
    "{} IN (true)",
    "{} IN (false, true)",
    "{} NOT IN (false)",
    "{} BETWEEN false AND true",
    "{} = true AND id < 60",
    "{} = true OR id < 10",
    "NOT ({} = false OR id < 20)",
    "{} IS TRUE",
    "{} IS NOT TRUE",
    "{} IS FALSE",
    "{} IS NOT FALSE",
    "{} IS NULL",
    "{} IS NOT NULL",
]
SETS = [
    ("jck_double", [NUMBERS, NUMBER_STRINGS + WIDE_NUMBERS,
                    NUMBERS + WIDE_NUMBERS + NUMBER_STRINGS + BOOLEANS
                    + MISSING],
     [("(doc->'v')::DOUBLE", DOUBLE_CONDITIONS)]),
    ("jck_boolean", [BOOLEANS + ["0", "1", "15"], BOOLEAN_STRINGS,
                     BOOLEANS + BOOLEAN_STRINGS + NUMBERS + MISSING],
     [("(doc->'v')::BOOLEAN", BOOLEAN_CONDITIONS)]),
    ("jck_any", [NUMBERS + BOOLEANS + TEXTS,
                 NUMBER_STRINGS + BOOLEAN_STRINGS + TEXTS + WIDE_NUMBERS,
                 NUMBERS + WIDE_NUMBERS + NUMBER_STRINGS + BOOLEANS
                 + BOOLEAN_STRINGS + TEXTS + MISSING],
     [("TRY_CAST(doc->'v' AS DOUBLE)", DOUBLE_CONDITIONS),
      ("TRY_CAST(doc->'v' AS BOOLEAN)", BOOLEAN_CONDITIONS)]),
]


def document(value):
    if value is None:
        return rng.choice(["'{\"w\": 1}'", "'{}'", "NULL"])
    return f"'{{\"v\": {value}}}'"


def check_all():
    for name, _, casts in SETS:
        relations = [f"{name}_{keys}{suffix}"
                     for keys in ("paths", "key") for suffix in ("_idx", "")]
        for cast, conditions in casts:
            for condition in conditions:
                where = condition.format(cast)
                plain = f"SELECT id FROM {name}_plain WHERE {where}"
                matches = f"(SELECT count(*) FROM ({plain}))"
                differences = []
                miscounts = []
                for relation in relations:
                    found = f"SELECT id FROM {relation} WHERE {where}"
                    differences.append(
                        f"(SELECT count(*) FROM (({found} EXCEPT {plain}) "
                        f"UNION ALL ({plain} EXCEPT {found})))")
                    miscounts.append(
                        f"abs((SELECT count(*) FROM {relation} WHERE {where}) "
                        f"- {matches})")
                t.query(f"SELECT {matches} AS matches, "
                        f"{' + '.join(differences)} AS differences, "
                        f"{' + '.join(miscounts)} AS miscounted",
                        ["matches", "differences", "miscounted"],
                        [[RECORDED, 0, 0]])


t.dictionary("jck_kw", "keyword() WITH (frequency)")
for name, segments, _ in SETS:
    for table in ("paths", "key", "plain"):
        t.table(f"{name}_{table}", "id INTEGER PRIMARY KEY, doc JSON")
    t.index(f"{name}_paths_idx", f"{name}_paths", "id, doc jck_kw")
    t.index(f"{name}_key_idx", f"{name}_key", "id, (doc->'v') jck_kw")
    first = 0
    for values in segments:
        values = values + rng.choices(values, k=max(0, 30 - len(values)))
        rng.shuffle(values)
        rows = [f"({first + i}, {document(value)})"
                for i, value in enumerate(values)]
        first += len(rows)
        for table in ("paths", "key", "plain"):
            t.insert(f"{name}_{table}", rows)
        for keys in ("paths", "key"):
            t.statement(f"VACUUM (FLUSH_INDEX) {name}_{keys}_idx")

t.section("Three segments.")
check_all()

t.section("After deletes and a merge.")
for (name, _, _), table in product(SETS, ("paths", "key", "plain")):
    t.statement(f"DELETE FROM {name}_{table} WHERE id % 5 = 1")
for (name, _, _), keys in product(SETS, ("paths", "key")):
    t.statement(f"VACUUM (COMPACT_INDEX) {name}_{keys}_idx")
check_all()

t.section("The elements of an array: one that satisfies the condition is "
          "enough.")
ELEMENTS = (NUMBERS + WIDE_NUMBERS + NUMBER_STRINGS + BOOLEANS
            + BOOLEAN_STRINGS + TEXTS)
ELEMENT_CONDITIONS = [
    ("DOUBLE", "ts_ge(15)", "x >= 15"),
    ("DOUBLE", "ts_gt(15)", "x > 15"),
    ("DOUBLE", "ts_le(0)", "x <= 0"),
    ("DOUBLE", "ts_lt(0)", "x < 0"),
    ("DOUBLE", "ts_between(1, 15, true, true)", "x BETWEEN 1 AND 15"),
    ("DOUBLE", "ts_between(0, 1, true, false)", "x >= 0 AND x < 1"),
    ("DOUBLE", "ts_between(0, 1, false, true)", "x > 0 AND x <= 1"),
    ("BOOLEAN", "ts_between(true, true, true, true)", "x = true"),
    ("BOOLEAN", "ts_between(false, false, true, true)", "x = false"),
    ("BOOLEAN", "ts_between(false, true, true, true)", "x IS NOT NULL"),
]
for table in ("jck_list", "jck_list_plain"):
    t.table(table, "id INTEGER PRIMARY KEY, doc JSON")
t.index("jck_list_idx", "jck_list", "id, doc jck_kw")
t.index("jck_list_key_idx", "jck_list", "id, ((doc->'v')::JSON[]) jck_kw")
rows = [f"({i}, '{{\"v\": [{', '.join(rng.choices(ELEMENTS, k=i % 4))}]}}')"
        for i in range(120)]
for table in ("jck_list", "jck_list_plain"):
    t.insert(table, rows)
for index in ("jck_list_idx", "jck_list_key_idx"):
    t.statement(f"VACUUM (FLUSH_INDEX) {index}")
for kind, query, condition in ELEMENT_CONDITIONS:
    truth = (f"SELECT DISTINCT id FROM (SELECT id, TRY_CAST(unnest("
             f"(doc->'v')::JSON[]) AS {kind}) AS x FROM jck_list_plain) "
             f"WHERE {condition}")
    for index in ("jck_list_idx", "jck_list_key_idx"):
        t.same_rows(f"SELECT id FROM {index} WHERE "
                    f"((doc->'v')::JSON[])::{kind}[] @@ {query}", truth)
t.write()
