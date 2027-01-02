from sqllogic_gen import Test

ROWS = 40000
BLOCK = 20480

GOALS = ("default", "compact")

VALUES = {
    "few": "CASE WHEN i % 17 = 0 THEN NULL WHEN i % 600 = 1 THEN '' "
           "ELSE 'слово ' || i * 7 % 600 || repeat(' ещё', (i * 7 % 600 % 6)::INT) END",
    "many": "CASE WHEN i % 23 = 0 THEN NULL "
            "ELSE 'https://пример.рф/' || i * 7919 % 30011 || repeat('ё', (i % 5)::INT) END",
    "ascii": "'https://example.com/' || i * 7919 % 30011 || repeat('/x', (i % 9)::INT)",
    "shaped": "CASE WHEN i % 19 = 0 THEN NULL WHEN i % 31 = 0 THEN '' WHEN i % 37 = 0 THEN 'другое ' || i "
              "ELSE 'trace-' || md5((i * 7919 % 9001)::TEXT) END",
}

FORMS = ["{}", "octet_length({})", "length({})", "left({}, 7)", "left({}, 21)", "substr({}, 5, 9)"]

SHAPES = [
    ("a range inside one window", "i BETWEEN 9000 AND 9700"),
    ("a range over several windows", "i BETWEEN 15000 AND 19500"),
    ("one row of a hundred and one", "i % 101 = 0"),
    ("an irregular quarter of the rows", "i % 13 = 5 OR i % 4 = 1"),
    ("two rows of three", "i % 3 <> 1"),
    ("every row", "TRUE"),
]

HITS = [("a few hits of an index", "few", "i % 5000 = 7"), ("hits in every fifth row", "some", "i % 5 = 0")]

LONG = "repeat(md5((i * 7919 % 5003)::TEXT) || 'ё', 20)"
LONG_SHAPES = [("a row of eleven", "i % 11 = 3"), ("a row of three", "i % 3 = 1"), ("a range", "i BETWEEN 1400 AND 1700")]

READS = [
    ("The object cache has no room, so every read starts from the encoded dictionaries.",
     "SET GLOBAL sdb_object_cache_size = 1"),
    ("The cache has room: a dictionary enters it once a query has decoded it whole.",
     "RESET GLOBAL sdb_object_cache_size"),
    ("The dictionaries come from the cache.", None),
]


def agree(names, of):
    differs = [f"({of(name, f'encoded_{goal}')} IS DISTINCT FROM {of(name, 'plain')})::INT" for goal in GOALS for name in names]
    t.expect(f"SELECT {' + '.join(differs)} AS mismatches", ["mismatches"], [[0]])


t = Test(
    "Texts that repeat, and the lengths and slices of them that a scan computes for the entries its rows need and "
    "keeps, for entries one by one and for the whole dictionary, agree with the same functions of the values, in "
    "both choices of compression.")
t.statement("CREATE TEMP TABLE plain AS SELECT i::INT AS i, "
            + ", ".join(f"{value} AS {name}" for name, value in VALUES.items()) + f" FROM range({ROWS}) r(i)")
t.statement(f"CREATE TEMP TABLE plain_long AS SELECT i::INT AS i, {LONG} AS long FROM range(6000) r(i)")
t.statement("CREATE TEXT SEARCH DICTIONARY hit_words AS split_text(case := 'lower') WITH (frequency)")
for goal in GOALS:
    options = f"compression = '{goal}', compaction_interval = 0"
    t.statement(f"CREATE TABLE encoded_{goal} (i INT, {', '.join(f'{name} TEXT' for name in VALUES)}) "
                f"WITH (row_group_size = {BLOCK}, {options})")
    t.statement(f"INSERT INTO encoded_{goal} SELECT * FROM plain")
    t.statement(f"VACUUM (FLUSH_TABLE) encoded_{goal}")
    t.statement(f"CREATE TABLE hits_{goal} (i INT PRIMARY KEY, tag TEXT, {', '.join(f'{name} TEXT' for name in VALUES)}) "
                f"WITH ({options})")
    t.statement(f"CREATE INDEX hits_{goal}_idx ON hits_{goal} USING inverted (i, tag hit_words) INCLUDE ({', '.join(VALUES)})")
    t.statement(f"INSERT INTO hits_{goal} SELECT i, 'all' || "
                + " || ".join(f"CASE WHEN {where} THEN ' {word}' ELSE '' END" for _, word, where in HITS)
                + f", {', '.join(VALUES)} FROM plain")
    t.statement(f"VACUUM (FLUSH_TABLE) hits_{goal}")
    t.statement(f"CREATE TABLE encoded_{goal}_long (i INT, long TEXT) WITH ({options})")
    t.statement(f"INSERT INTO encoded_{goal}_long SELECT * FROM plain_long")
    t.statement(f"VACUUM (FLUSH_TABLE) encoded_{goal}_long")
for about, setting in READS:
    t.section(about)
    if setting:
        t.statement(setting)
    for shape, where in SHAPES:
        t.section(f"{shape[0].upper()}{shape[1:]}.")
        for form in FORMS:
            agree(VALUES, lambda name, table: f"(SELECT sum(hash(i, {form.format(name)})) FROM {table} WHERE {where})")
    for shape, word, where in HITS:
        t.section(f"{shape[0].upper()}{shape[1:]}, read one by one.")
        rows = {f"encoded_{goal}": f"hits_{goal}_idx WHERE tag @@ '{word}'" for goal in GOALS} | {"plain": f"plain WHERE {where}"}
        for form in FORMS:
            agree(VALUES, lambda name, table: f"(SELECT sum(hash(i, {form.format(name)})) FROM {rows[table]})")
    for shape, where in LONG_SHAPES:
        t.section(f"{shape[0].upper()}{shape[1:]} of long strings.")
        for form in FORMS:
            agree(["long"], lambda name, table: f"(SELECT sum(hash(i, {form.format(name)})) FROM {table}_long WHERE {where})")
    t.section("The first rows in the order of a column with empty strings, found with a bound that ends at them.")
    agree(["few", "shaped"], lambda name, table:
          f"(SELECT string_agg(i || ':' || {name}, ',' ORDER BY i) FROM (SELECT i, {name} FROM {table} "
          f"ORDER BY {name}, i LIMIT 40) k)")
t.write()
