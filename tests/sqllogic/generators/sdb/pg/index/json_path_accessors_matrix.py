from itertools import product

from sqllogic_gen import RECORDED, Test

t = Test("Conditions on what an accessor returns for a JSON column indexed "
         "with a dictionary, through the index and on the indexed table, "
         "against the same conditions on a copy of the table without an "
         "index, over three segments and again after deletes and a merge: "
         "no condition ever differs.", seed=31)
rng = t.rng

VALUES = ['"ant"', '"ant"', '"bee"', '"7"', '"true"', '""', "7", "7", "2.5",
          "true", "false", "null", "[]", "{}", '["ant", 7]', '[["ant"]]',
          '{"c": "ant"}', '{"c": 7, "d": ["ant"]}', '{"c": null}']
ACCESSORS = [
    "doc->>'a'",
    "doc #>> '{a}'",
    "json_extract_path_text(doc, 'a')",
    "json_extract_string(doc::VARCHAR, '$.a')",
    "json_extract_string(doc::VARCHAR, 'a')",
    "json_extract_string(doc::VARCHAR, '/a')",
    "doc->'a'->>'c'",
    "doc #>> '{a,c}'",
    "(doc->'a')::VARCHAR->>'$.c'",
    "json_extract_path_text(doc, 'a', 'c')",
    "json_extract_path_text(doc, 'a', '0')",
    "json_extract_path(doc)->>'a'",
    "doc #>> ARRAY['a', NULL]",
    "json_extract_string(doc::VARCHAR, '')",
    "raw::JSON->>'a'",
    "json_extract_string(doc::VARCHAR, '$')",
    "doc #>> '{}'",
    "json_extract_path_text(doc)",
    "doc->>name",
    "doc #>> names",
    "json_extract_path_text(doc, name)",
    "doc->>'0'",
    "doc->>0",
    "doc->'a'->>0",
    "doc #>> '{a,0}'",
    "json_extract_string(doc::VARCHAR, '$.a[0]')",
    "(doc->'a')::VARCHAR",
    "(doc #> '{}')::VARCHAR",
    "(doc->name)::VARCHAR",
    "doc::VARCHAR",
    "other->>'a'",
]
CONDITIONS = [
    "{} = 'ant'",
    "{} = '7'",
    "{} <> '7'",
    "NOT ({} = 'ant')",
    "{} IN ('ant', '7', '\"ant\"')",
    "{} NOT IN ('ant', 'true', '\"ant\"')",
    "{} LIKE '%an%'",
    "{} NOT LIKE '%an%'",
    "{} BETWEEN 'a' AND 'c'",
    "{} < 'b'",
    "{} >= 'b'",
    "{} IS NULL",
    "{} IS NOT NULL",
    "{} IS DISTINCT FROM 'ant'",
    "({} = 'ant') IS NULL",
    "({} = 'ant') IS NOT TRUE",
    "{0} = 'ant' OR {0} = 'true'",
    "NOT ({} = 'ant' OR id < 20)",
    "NOT ({} = 'ant' AND id IN (1, 2, 3, 30, 31, 70))",
    "{} >= 'a' AND id < 60",
    "upper({}) = 'ANT'",
    "coalesce({}, 'none') = 'none'",
]
NULLABLE = [
    "doc->'a'",
    "doc #> '{a}'",
    "json_extract_path(doc, 'a')",
    "json_extract(doc::VARCHAR, '$.a')",
    "doc->'a'->'c'",
    "doc #> '{a,c}'",
    "json_extract(doc::VARCHAR, '$.a.c')",
    "json_extract(doc::VARCHAR, '$.a[*]')",
    "json_extract(doc::VARCHAR, '$.a[*].c')",
    "json_extract_string(doc::VARCHAR, '$.a[*]')",
    "json_extract((doc->'a')::VARCHAR, '$.d[*]')",
    "json_extract(doc::VARCHAR, '$[*]')",
    "doc->'0'",
    "doc->0",
    "doc->'a'->0",
    "doc->name",
    "doc",
    "other->'a'",
    "TRY_CAST(doc->'a' AS DOUBLE)",
    "TRY_CAST(doc->'a' AS BOOLEAN)",
    "TRY_CAST(doc->'a' AS JSON[])",
    "TRY_CAST(TRY_CAST(doc->'a' AS JSON[]) AS DOUBLE[])",
]
NULL_CONDITIONS = [
    "{} IS NULL",
    "{} IS NOT NULL",
    "NOT ({} IS NULL)",
    "{} IS NULL OR id < 20",
    "NOT ({} IS NULL OR id < 20)",
    "NOT ({} IS NULL AND id < 60)",
    "NOT ({} IS NOT NULL AND id < 60)",
    "{} IS NOT NULL AND (doc->'b') IS NULL",
    "NOT ({} IS NULL OR (doc->'b') IS NULL)",
    "NOT ({} IS NULL AND (doc->'b') IS NOT NULL)",
    "({} IS NULL) IS NOT TRUE",
]
TRY_CASTS = ["TRY_CAST(doc->'a' AS DOUBLE)", "TRY_CAST(doc->>'a' AS DOUBLE)",
             "TRY_CAST(doc->'a'->'c' AS DOUBLE)",
             "TRY_CAST(doc #> '{a}' AS BOOLEAN)"]
TRY_CAST_NEGATIONS = [
    "{} <> 1",
    "NOT ({} = 1)",
    "{} NOT IN (0, 1)",
    "{} IS DISTINCT FROM 1",
    "NOT ({} = 1 OR id < 20)",
    "NOT ({} = 1 AND upper(name) = 'A')",
    "NOT ({} IN (0, 1) OR name LIKE 'b%')",
]
CHECKS = [(ACCESSORS, CONDITIONS), (NULLABLE, NULL_CONDITIONS),
          (TRY_CASTS, TRY_CAST_NEGATIONS)]


def document():
    kind = rng.random()
    if kind < 0.05:
        return "NULL"
    if kind < 0.3:
        return f"'{rng.choice(VALUES)}'"
    keys = [k for k in ("a", "b", "0", "c") if rng.random() < 0.7]
    rng.shuffle(keys)
    return "'{" + ", ".join(f'"{k}": {rng.choice(VALUES)}'
                            for k in keys) + "}'"


def check_all():
    for accessors, conditions in CHECKS:
        for accessor, condition in product(accessors, conditions):
            where = condition.format(f"({accessor})")
            plain = f"SELECT id FROM jpc_plain WHERE {where}"

            def differs(relation):
                found = f"SELECT id FROM {relation} WHERE {where}"
                return (f"(SELECT count(*) FROM (({found} EXCEPT {plain}) "
                        f"UNION ALL ({plain} EXCEPT {found})))")

            t.query(f"SELECT (SELECT count(*) FROM ({plain})) AS matches, "
                    f"{differs('jpc_idx')} AS index_differs, "
                    f"{differs('jpc')} AS table_differs",
                    ["matches", "index_differs", "table_differs"],
                    [[RECORDED, 0, 0]])


COLUMNS = ("id INTEGER PRIMARY KEY, doc JSON, name VARCHAR, names VARCHAR[], "
           "other JSON, raw VARCHAR")
t.dictionary("jpc_kw", "keyword() WITH (frequency)")
t.table("jpc", COLUMNS)
t.table("jpc_plain", COLUMNS)
t.index("jpc_idx", "jpc", "id, doc jpc_kw")
for batch in range(3):
    rows = []
    for i in range(30):
        name = rng.choice(["'a'", "'b'", "'0'", "NULL"])
        names = rng.choice(["ARRAY['a']", "ARRAY['a', 'c']", "ARRAY['b']",
                            "NULL"])
        doc = document()
        rows.append(f"({batch * 30 + i}, {doc}, {name}, {names}, "
                    f"{document()}, {doc})")
    t.insert("jpc", rows)
    t.insert("jpc_plain", rows)
    t.statement("VACUUM (FLUSH_INDEX) jpc_idx")

t.section("Three segments.")
check_all()

t.section("After deletes and a merge.")
for table in ("jpc", "jpc_plain"):
    t.statement(f"DELETE FROM {table} WHERE id % 4 = 1")
t.statement("VACUUM (COMPACT_INDEX) jpc_idx")
check_all()
t.write()
