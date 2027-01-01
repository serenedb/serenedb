from sqllogic_gen import Test

ROWS = 40000
BLOCK = 20480

CODECS = ["dict_fsst", "dict_fsst12", "dict_fsst_plus", "dict_onpair", "dict_lz4", "dict_zstd"]

VALUES = {
    "few": "CASE WHEN i % 17 = 0 THEN NULL WHEN i % 600 = 1 THEN '' "
           "ELSE 'слово ' || i * 7 % 600 || repeat(' ещё', (i * 7 % 600 % 6)::INT) END",
    "many": "CASE WHEN i % 23 = 0 THEN NULL "
            "ELSE 'https://пример.рф/' || i * 7919 % 30011 || repeat('ё', (i % 5)::INT) END",
    "ascii": "'https://example.com/' || i * 7919 % 30011 || repeat('/x', (i % 9)::INT)",
}

FORMS = ["octet_length({})", "length({})", "left({}, 7)", "left({}, 21)", "substr({}, 5, 9)"]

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


def agree(columns, of):
    differs = [f"({of(column, 'encoded')} IS DISTINCT FROM {of(name, 'plain')})::INT" for column, _, name in columns]
    t.expect(f"SELECT {' + '.join(differs)} AS mismatches", ["mismatches"], [[0]])


t = Test(
    "Lengths and slices of dictionary columns that a scan computes for the entries its rows need and keeps, for "
    "entries one by one and for the whole dictionary, agree with the same functions of the values.")
columns = [(f"{codec}_{name}", codec, name) for codec in CODECS for name in VALUES]
t.statement("CREATE TEMP TABLE plain AS SELECT i::INT AS i, "
            + ", ".join(f"{value} AS {name}" for name, value in VALUES.items()) + f" FROM range({ROWS}) r(i)")
t.statement("CREATE TABLE encoded (i INT, "
            + ", ".join(f"{column} TEXT USING COMPRESSION {codec}" for column, codec, _ in columns)
            + f") WITH (row_group_size = {BLOCK}, compaction_interval = 0)")
t.statement("INSERT INTO encoded SELECT i, " + ", ".join(name for _, _, name in columns) + " FROM plain")
t.statement("VACUUM (FLUSH_TABLE) encoded")
t.statement("CREATE TEXT SEARCH DICTIONARY hit_words AS split_text(case := 'lower') WITH (frequency)")
t.statement("CREATE TABLE hits (i INT PRIMARY KEY, tag TEXT, " + ", ".join(f"{column} TEXT" for column, _, _ in columns)
            + ") WITH (compaction_interval = 0)")
t.statement("CREATE INDEX hits_idx ON hits USING inverted (i, tag hit_words) INCLUDE ("
            + ", ".join(f"{column} included (compression = '{codec}')" for column, codec, _ in columns) + ")")
t.statement("INSERT INTO hits SELECT i, 'all' || "
            + " || ".join(f"CASE WHEN {where} THEN ' {word}' ELSE '' END" for _, word, where in HITS) + ", "
            + ", ".join(name for _, _, name in columns) + " FROM plain")
t.statement("VACUUM (FLUSH_TABLE) hits")
long_columns = [(codec, codec, "long") for codec in CODECS]
t.statement(f"CREATE TEMP TABLE plain_long AS SELECT i::INT AS i, {LONG} AS long FROM range(6000) r(i)")
t.statement("CREATE TABLE encoded_long (i INT, " + ", ".join(f"{codec} TEXT USING COMPRESSION {codec}" for codec in CODECS)
            + ") WITH (compaction_interval = 0)")
t.statement("INSERT INTO encoded_long SELECT i, " + ", ".join("long" for _ in CODECS) + " FROM plain_long")
t.statement("VACUUM (FLUSH_TABLE) encoded_long")
for about, setting in READS:
    t.section(about)
    if setting:
        t.statement(setting)
    for shape, where in SHAPES:
        t.section(f"{shape[0].upper()}{shape[1:]}.")
        for form in FORMS:
            agree(columns, lambda name, table: f"(SELECT sum(hash(i, {form.format(name)})) FROM {table} WHERE {where})")
    for shape, word, where in HITS:
        t.section(f"{shape[0].upper()}{shape[1:]}, read one by one.")
        rows = {"encoded": f"hits_idx WHERE tag @@ '{word}'", "plain": f"plain WHERE {where}"}
        for form in FORMS:
            agree(columns, lambda name, table: f"(SELECT sum(hash(i, {form.format(name)})) FROM {rows[table]})")
    for shape, where in LONG_SHAPES:
        t.section(f"{shape[0].upper()}{shape[1:]} of long strings, whose blocks end inside the windows a scan reads.")
        for form in FORMS:
            agree(long_columns, lambda name, table: f"(SELECT sum(hash(i, {form.format(name)})) FROM {table}_long WHERE {where})")
    t.section("The first rows in the order of a column with empty strings, found with a bound that ends at them.")
    agree([column for column in columns if column[2] == "few"], lambda name, table:
          f"(SELECT string_agg(i || ':' || {name}, ',' ORDER BY i) FROM (SELECT i, {name} FROM {table} "
          f"ORDER BY {name}, i LIMIT 40) k)")
t.write()
