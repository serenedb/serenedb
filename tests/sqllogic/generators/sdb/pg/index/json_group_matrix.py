import itertools

from sqllogic_gen import Test, lit

t = Test("Rows grouped by the text of a path, through an index with a keyword "
         "dictionary and on a copy of the table without an index: over keys "
         "that hold only strings, strings, booleans and nulls, a value of "
         "another kind in some rows, or nothing in some rows, under "
         "conditions on the rows, also on a column that is only included, and "
         "on the groups, over several segments, after deletes and updates and "
         "after a merge: no group comes twice and no count ever differs.",
         seed=61)
rng = t.rng

ROWS = 3000
KEYS = {
    "s": ["'\"s' || (i * 7 % 13) || '\"'"],
    "o": ["'\"o' || (i % 5) || '\"'", None, None],
    "m": ['"a"', "true", "false", "null", '"true"', '"false"', None],
    "e": ['""', '"é"', r'"\u0041b"', '"null"', '" "', r'"a\"b\\c"', '"{}"'],
    "u": ["'\"u' || i || '\"'"],
    "n": ["'\"x' || (i % 3) || '\"'", "'\"y' || (i % 3) || '\"'",
          "(i % 3)::VARCHAR"],
    "g": ['"g"', '"g"', '["g"]'],
    "q": ["'\"' || (i % 4) || '\"'", "(i % 4)::VARCHAR",
          "'\"' || (i % 4) || '\"'"],
    "b": ["true", "false"],
    "z": [None],
}
LATE = {"n", "g"}
PATHS = {**{key: f"doc->>'{key}'" for key in KEYS},
         "d": "doc->'d'->>'b'", "h": "doc#>>'{d,b}'"}


def piece(key, value):
    if value is None:
        return "''"
    if not value.startswith(("'", "(")):
        value = f"'{lit(value)}'"
    return f"',\"{key}\":' || {value}"


def document(part):
    pieces = []
    for key, values in KEYS.items():
        if key in LATE:
            values = [values[part]]
        choices = ", ".join(piece(key, value) for value in values)
        pieces.append(f"(ARRAY[{choices}])[1 + i % {len(values)}]")
    nested = ("CASE WHEN i % 11 = 0 THEN ',\"d\":\"flat\"' "
              "ELSE ',\"d\":{\"b\":\"d' || (i % 4) || '\"}' END")
    return ("CASE WHEN i % 97 = 0 THEN NULL WHEN i % 89 = 0 THEN '{}' "
            "WHEN i % 83 = 0 THEN '\"s1\"' ELSE '{\"id\":' || i || "
            + " || ".join([*pieces, nested]) + " || '}' END::JSON")


INCLUDED = ["x < 5", "x <> 3", "x < 5 AND w > 2",
            "x > 2 AND doc->>'s' IN ('s1', 's5')"]
CONDITIONS = [
    (None, None), (None, None),
    ("w < 5", None), ("w = 3", None), ("name = 'n1'", None),
    ("w < 5 AND name <> 'n2'", None), ("w = 77", None),
    *((where, None) for where in INCLUDED),
    ("doc->>'s' = 's1'", None), ("doc->>'s' <> 's1'", None),
    ("doc->>'s' IN ('s1', 's5')", None), ("doc->>'s' LIKE 's1%'", None),
    ("doc->>'m' IS NULL", None), ("doc->>'m' IS NOT NULL", None),
    ("doc->>'m' = 'true'", None), ("doc->>'o' IS NULL AND w > 2", None),
    ("doc->>'u' = 'u77'", None), ("doc->>'z' IS NOT NULL", None),
    ("(doc->'s') @@ 's1'", "doc->>'s' = 's1'"),
    ("NOT ((doc->'s') @@ 's1')", "doc->>'s' <> 's1'"),
    ("id % 2 = 0", None), ("w < 5 AND id % 3 = 1", None),
    ("doc IS NULL", None), ("doc IS NOT NULL", None),
]
KEPT = ["(doc->>'q')::INTEGER = 2", "doc->>'q' = '2'", "doc->>'u' LIKE '%77'",
        "(doc->>'id')::INTEGER < 100 AND x < 5"]
FEW = ["k = '1'", "k IN ('x1', '1', '2')", "k LIKE '1%'"]
GROUPS = [None, None, None, *FEW, "k = 'true'", "k = 's1'", "k IS NULL",
          "k IS NOT NULL", "k LIKE 's1%'", "k > 'n'", "k <> 'a'",
          "k IN ('false', 'a', 's3')", "length(k) = 2", "n > 400",
          "k = 'false' OR n < 100", "k IS NULL OR k = 'd1'"]


def rows(sql):
    return f"SELECT *, count(*) AS times FROM ({sql}) GROUP BY ALL"


def grouped(relation, path, where, having, counted):
    condition = f" WHERE {where}" if where else ""
    count = ", count(*) AS n" if counted else ""
    sql = (f"SELECT {path} AS k{count} FROM {relation}{condition} GROUP BY 1")
    return rows(f"SELECT * FROM ({sql}) WHERE {having}" if having else sql)


def sets(relation, path, where):
    condition = f" WHERE {where}" if where else ""
    return rows(f"SELECT {path} AS k, name, count(*) AS n FROM {relation}"
                f"{condition} GROUP BY GROUPING SETS (({path}), (name))")


def check(count):
    for key, path in PATHS.items():
        t.same_rows(grouped("jgm_idx", path, None, None, True),
                    grouped("jgm_plain", path, None, None, True))
        for _ in range(count):
            where, plain = rng.choice(CONDITIONS)
            having = rng.choice(GROUPS)
            counted = rng.random() < 0.8 or (having and "n " in having)
            relation = rng.choice(["jgm_idx", "jgm_idx", "jgm"])
            t.same_rows(
                grouped(relation, path, where, having, counted),
                grouped("jgm_plain", path, plain or where, having, counted))
        where, plain = rng.choice(CONDITIONS)
        t.same_rows(sets("jgm_idx", path, where),
                    sets("jgm_plain", path, plain or where))
    for key, where, having in itertools.product("qn", INCLUDED, FEW):
        t.same_rows(grouped("jgm_idx", PATHS[key], where, having, True),
                    grouped("jgm_plain", PATHS[key], where, having, True))


def check_kept():
    for key, where, having in itertools.product("suod", KEPT,
                                                (None, "k LIKE '%1'")):
        t.same_rows(grouped("jgm_kept_idx", PATHS[key], where, having, True),
                    grouped("jgm_plain", PATHS[key], where, having, True))


t.dictionary("jgm_whole", "keyword()")
for name in ("jgm", "jgm_plain"):
    t.statement(f"CREATE TABLE {name} (id INTEGER PRIMARY KEY, w INTEGER, "
                "x INTEGER, name VARCHAR NOT NULL, doc JSON) "
                "WITH (compaction_interval = 0, row_group_size = 2048)")
t.index("jgm_idx", "jgm", "id, w, name, doc jgm_whole", include="x")
for part in range(3):
    t.statement("INSERT INTO jgm_plain "
                "SELECT i, i % 10, i * 7 % 10, 'n' || (i % 4), "
                f"{document(part)} FROM generate_series("
                f"{part * ROWS + 1}, {(part + 1) * ROWS}) s(i)")
    t.statement("INSERT INTO jgm SELECT * FROM jgm_plain "
                f"WHERE id > {part * ROWS}")
    t.statement("VACUUM (FLUSH_TABLE) jgm")

t.section("Three segments: the last one holds numbers and arrays under keys "
          "that hold strings in the others.")
check(12)

t.section("Deleted and updated rows; the third segment is gone.")
for name in ("jgm", "jgm_plain"):
    t.statement(f"DELETE FROM {name} WHERE id % 7 = 0")
    t.statement(f"UPDATE {name} SET doc = '{{\"s\":\"new\",\"m\":\"new\"}}' "
                "WHERE id % 100 = 1")
    t.statement(f"DELETE FROM {name} WHERE id > {2 * ROWS}")
check(12)

t.section("One segment, read by several threads.")
t.statement("VACUUM (COMPACT_TABLE) jgm")
check(12)

t.section("An index that keeps the documents: a condition that has to read them "
          "is checked on the rows the index finds for it.")
t.index("jgm_kept_idx", "jgm", "id, doc jgm_whole", include="x, doc")
check_kept()

t.section("The same with deleted rows.")
for name in ("jgm", "jgm_plain"):
    t.statement(f"DELETE FROM {name} WHERE id % 13 = 5")
check_kept()

t.write()
