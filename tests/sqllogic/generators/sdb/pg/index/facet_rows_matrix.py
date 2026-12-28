from sqllogic_gen import Test

t = Test("Rows grouped by a column, an expression or a path with few or with "
         "many different values, through an index and on a copy of the table "
         "without an index: under conditions on indexed and on included "
         "columns that leave one row, a few rows, the rows of one part of a "
         "segment or most rows, for one key and for several at once, over "
         "several segments, after deletes, with rows of the transaction "
         "itself, after a merge and in parts of a segment that differ in how "
         "many rows are found: no group comes twice, and no count and no "
         "smallest or greatest value ever differs.", seed=67)
rng = t.rng

ROWS = 6000
KEYS = ["kind", "title", "url", "lower(title)", "doc->>'url'", "doc->>'v'"]
SETS = [
    ["kind", "title"], ["title", "url"], ["title", "lower(title)"],
    ["kind", "title", "url"], ["title", "doc->>'url'"],
    ["kind", "doc->>'v'"], ["url", "doc->>'url'"],
]
CONDITIONS = [
    None, "w = 3", "w = 3", "w < 10", "w < 10", "w < 100", "w < 900",
    "id = 77", "id = 77000", "id BETWEEN 2040 AND 2055",
    "id BETWEEN 2100 AND 4000", "id < 6200", "kind = 'k3'",
    "kind = 'k3' AND w < 50", "w < 20 OR kind = 'k1' AND w < 90",
    "url = 'http://site7/page/91'", "url LIKE 'http://site7/%'",
    "url IS NULL", "url IS NOT NULL AND w < 40", "title = 'Title 7'",
    "title < 'Title 11'", "lower(title) = 'title 7'",
    "doc->>'url' = 'http://site7/page/91'", "doc->>'v' IS NULL",
    "id % 500 = 5", "w < 300 AND id % 100 = 5",
    "r = 3", "r < 10", "r < 10", "r < 100", "r < 900", "r % 200 = 7",
    "r < 200 AND w < 100", "r < 500 AND kind = 'k3'",
    "r >= 990 AND url IS NOT NULL", "r IS NULL", "r < 50 AND id < 6200",
]
GROUPS = [None, None, None, None, "k LIKE '%7'", "k LIKE '%7'",
          "k LIKE '%/page/1%7'", "k NOT LIKE '%1%'", "k LIKE '%zz%'",
          "k = 'Title 7'", "k = 'k3'", "k IN ('k3', 'Title 11', 'v7')",
          "k <> 'Title 7'", "k IS NULL", "k IS NOT NULL",
          "k < 'http://site2'", "n > 1", "length(k) = 7"]
MATCHES = [
    ("title", "kind @@ 'k3'", "kind = 'k3'"),
    ("title", "kind @@ 'k3' AND title LIKE '%7'",
     "kind = 'k3' AND title LIKE '%7'"),
    ("title", "url @@ ts_starts_with('http://site7/')",
     "url LIKE 'http://site7/%'"),
    ("kind", "url @@ ts_starts_with('http://site7/')",
     "url LIKE 'http://site7/%'"),
    ("url", "kind @@ ts_any(['k1', 'k3'])", "kind IN ('k1', 'k3')"),
]
OWN_CONDITIONS = [None, "w = 3", "w < 10", "w < 900", "kind = 'k3'",
                  "kind = 'k3' AND w < 50", "id BETWEEN 17900 AND 18100",
                  "w < 20 OR kind = 'k1' AND w < 90"]


def rows(sql):
    return f"SELECT *, count(*) AS times FROM ({sql}) GROUP BY ALL"


def grouped(relation, key, where, having, counted):
    condition = f" WHERE {where}" if where else ""
    count = ", count(*) AS n" if counted else ""
    sql = f"SELECT {key} AS k{count} FROM {relation}{condition} GROUP BY 1"
    return rows(f"SELECT * FROM ({sql}) WHERE {having}" if having else sql)


def sets(relation, keys, where):
    condition = f" WHERE {where}" if where else ""
    listed = ", ".join(f"{key} AS k{i}" for i, key in enumerate(keys))
    grouping = ", ".join(f"({key})" for key in keys)
    return rows(f"SELECT {listed}, count(*) AS n FROM {relation}{condition} "
                f"GROUP BY GROUPING SETS ({grouping})")


def extremes(relation, key, where):
    condition = f" WHERE {where}" if where else ""
    return f"SELECT min({key}), max({key}) FROM {relation}{condition}"


def distinct(relation, key, where):
    condition = f" WHERE {where}" if where else ""
    listed = "" if key == "url" else f", list_sort(array_agg(DISTINCT {key}))"
    return (f"SELECT count(DISTINCT {key}), max({key}){listed} "
            f"FROM {relation}{condition}")


def check(count):
    for key in KEYS[:3]:
        for where in rng.sample(CONDITIONS, count // 2):
            t.same_rows(extremes("frm_idx", key, where),
                        extremes("frm_plain", key, where))
    for key in KEYS:
        for where in rng.sample(CONDITIONS, count):
            having = rng.choice(GROUPS)
            counted = rng.random() < 0.8 or (having and "n " in having)
            relation = rng.choice(["frm_idx", "frm_idx", "frm"])
            t.same_rows(grouped(relation, key, where, having, counted),
                        grouped("frm_plain", key, where, having, counted))
    for keys in SETS:
        for where in rng.sample(CONDITIONS, 3):
            t.same_rows(sets("frm_idx", keys, where),
                        sets("frm_plain", keys, where))
    for key, match, where in MATCHES:
        t.same_rows(distinct("frm_idx", key, match),
                    distinct("frm_plain", key, where))


def insert(first, last, value):
    url = "'http://site' || (i * 7 % 40) || '/page/' || (i * 13 % 3000)"
    t.statement(
        "INSERT INTO frm_plain SELECT i, i * 31 % 1000, "
        "CASE WHEN i % 23 <> 0 THEN i * 37 % 1000 END, 'k' || (i % 7), "
        "'Title ' || (i * 11 % 900), "
        f"CASE WHEN i % 17 = 0 THEN NULL ELSE {url} END, "
        f"CASE WHEN i % 19 = 0 THEN '{{}}' ELSE '{{\"url\":\"' || {url} || "
        f"'\",\"v\":' || {value} || '}}' END::JSON "
        f"FROM generate_series({first}, {last}) s(i)")
    t.statement("INSERT INTO frm SELECT * FROM frm_plain "
                f"WHERE id BETWEEN {first} AND {last}")


t.dictionary("frm_whole", "keyword()")
for name in ("frm", "frm_plain"):
    t.statement(f"CREATE TABLE {name} (id INTEGER PRIMARY KEY, w INTEGER, "
                "r INTEGER, kind VARCHAR NOT NULL, title VARCHAR NOT NULL, "
                "url VARCHAR, doc JSON) WITH (compaction_interval = 0, "
                "row_group_size = 2048)")
t.index("frm_idx", "frm", "id, w, kind, title, url, (lower(title)), "
                          "doc frm_whole", include="r")
t.statement("SET threads = 1")
for part, value in enumerate(("'\"v' || (i % 1500) || '\"'",
                              "'\"v' || (i % 1500) || '\"'",
                              "(i % 1500)")):
    insert(part * ROWS + 1, (part + 1) * ROWS, value)
    t.statement("VACUUM (FLUSH_TABLE) frm")
t.statement("RESET threads")

t.section("Three segments of three parts each; the last one holds numbers "
          "under a key that holds strings in the others.")
check(16)

t.section("Deleted rows.")
for name in ("frm", "frm_plain"):
    t.statement(f"DELETE FROM {name} WHERE id % 7 = 0 "
                "OR id BETWEEN 2049 AND 4096")
check(16)

t.section("Rows of the transaction itself.")
t.statement("CREATE TABLE frm_own (id INTEGER, w INTEGER, kind VARCHAR, "
            "title VARCHAR, PRIMARY KEY (w, kind, title, id)) "
            "WITH (compaction_interval = 0, row_group_size = 2048)")
t.statement("INSERT INTO frm_own SELECT id, w, kind, title FROM frm_plain")
t.statement("BEGIN")
insert(3 * ROWS + 1, 3 * ROWS + 300, "'\"v' || (i % 1500) || '\"'")
check(6)

t.section("The same rows in a table with no index but its primary key.")
t.statement("INSERT INTO frm_own SELECT id, w, kind, title FROM frm_plain "
            f"WHERE id > {3 * ROWS}")
for key in KEYS[:2]:
    for where in OWN_CONDITIONS:
        for having in (None, "k LIKE '%3'"):
            t.same_rows(grouped("frm_own", key, where, having, True),
                        grouped("frm_plain", key, where, having, True))
    for where in (None, f"{key} LIKE '%3'"):
        t.same_rows(distinct("frm_own", key, where),
                    distinct("frm_plain", key, where))
for where in OWN_CONDITIONS[:6]:
    t.same_rows(sets("frm_own", KEYS[:2], where),
                sets("frm_plain", KEYS[:2], where))
t.statement("ROLLBACK")

t.section("One segment, read by several threads.")
t.statement("VACUUM (COMPACT_TABLE) frm")
check(16)

t.section("Parts of one segment that differ in how many rows are found, read by "
          "threads that take over parts of each other.")
PARTS = 48
PLACES = ["true", "true", "row % 40 = 7", "row % 30 = 1", "row % 400 = 9",
          "row BETWEEN 500 AND 580", "row = 1000", "false"]


def found(finished):
    """where rows are found in each part; a finished part has none"""
    parts = {}
    for part in range(PARTS):
        place = "false" if part in finished else rng.choice(PLACES)
        parts.setdefault(place, []).append(str(part))
    return "CASE CASE " + " ".join(
        f"WHEN part IN ({', '.join(where)}) THEN {place}"
        for place, where in parts.items()) + " END WHEN true THEN 'yes' END"


late = range(PARTS // 2 + 1, PARTS)
t.statement(
    "CREATE TABLE frm_parts_plain AS SELECT id, 'k' || (id % 7) AS kind, "
    "'Title ' || (id // 3 % 900) AS title, "
    f"{found(late)} AS early, {found(late)} AS first, {found(())} AS mixed "
    f"FROM (SELECT i AS id, i // 2048 AS part, i % 2048 AS row "
    f"FROM range({PARTS * 2048}) s(i))")
t.statement("CREATE TABLE frm_parts (id INTEGER PRIMARY KEY, "
            "kind VARCHAR NOT NULL, title VARCHAR NOT NULL, early VARCHAR, "
            "first VARCHAR, mixed VARCHAR) "
            "WITH (compaction_interval = 0, row_group_size = 2048)")
t.index("frm_parts_idx", "frm_parts", "id, kind, title, early, first, mixed")
t.statement("INSERT INTO frm_parts SELECT * FROM frm_parts_plain")
t.statement("VACUUM (COMPACT_TABLE) frm_parts")
for threads in (2, 4):
    t.statement(f"SET threads = {threads}")
    for where in ("early = 'yes'", "first = 'yes'", "mixed = 'yes'",
                  "early = 'yes' AND mixed = 'yes'",
                  "first = 'yes' OR mixed = 'yes' AND id % 3 = 0"):
        for having in (None, "k LIKE '%7%'"):
            t.same_rows(grouped("frm_parts_idx", "title", where, having, True),
                        grouped("frm_parts_plain", "title", where, having,
                                True))
        t.same_rows(sets("frm_parts_idx", ["kind", "title"], where),
                    sets("frm_parts_plain", ["kind", "title"], where))

t.write()
