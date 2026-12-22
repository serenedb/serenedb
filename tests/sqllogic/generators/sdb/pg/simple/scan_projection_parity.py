from sqllogic_gen import Test

ROWS = 30000

CODECS = [
    ("d", "dict_fsst"),
    ("f", "dict_fsst12"),
    ("q", "dict_fsst_plus"),
    ("o", "dict_onpair"),
    ("l", "dict_lz4"),
    ("z", "dict_zstd"),
    ("p", "fsst"),
    ("t", "fsst12"),
    ("u", "fsst_plus"),
    ("n", "onpair"),
    ("pl", "lz4"),
    ("pz", "zstd"),
    ("un", "uncompressed"),
]

URLS = (
    "CASE WHEN i % 17 = 0 OR i BETWEEN 4096 AND 6143 THEN NULL "
    "WHEN i % 19 = 0 THEN '' "
    "WHEN i % 5 = 0 THEN 'ab' "
    "WHEN i % 3 = 0 THEN 'https://пример.рф/путь/' || lpad((i / 7)::TEXT, 5, '0') "
    "|| repeat('🦆', i % 4) || repeat('ё', i % 6) "
    "ELSE 'https://example.com/path/' || lpad((i / 11)::TEXT, 5, '0') || repeat('z', i % 29) END"
)
FEW_URLS = (
    "CASE WHEN i % 23 = 0 THEN NULL "
    "ELSE 'https://example.com/a/' || lpad((i % 997)::TEXT, 4, '0') || repeat('/x', i % 9) END"
)
CHARS = (
    "CASE WHEN i % 17 = 0 THEN NULL WHEN i % 19 = 0 THEN '' "
    "ELSE repeat('ёжик и ', 3 + i % 11) || lpad((i / 7)::TEXT, 5, '0') || repeat('🦆', i % 3) "
    "|| chr((1 + i % 120)::INT) END"
)
CONSTANT = "'константа-🦆'"


def urls_empty(i):
    if i % 17 == 0 or 4096 <= i <= 6143:
        return None
    return i % 19 == 0


def few_urls_empty(i):
    return None if i % 23 == 0 else False


def chars_empty(i):
    return None if i % 17 == 0 else i % 19 == 0


DATASETS = [
    ("urls", [(name, codec, URLS, urls_empty) for name, codec in CODECS]
     + [("a", "dict_fsst", FEW_URLS, few_urls_empty), ("pa", "fsst", FEW_URLS, few_urls_empty),
        ("c", None, CONSTANT, lambda i: False)]),
    ("chars", [(name, codec, CHARS, chars_empty) for name, codec in CODECS]),
]

FORMS = [
    "length({})",
    "char_length({})",
    "character_length({})",
    "len({})",
    "octet_length({})",
    "strlen({})",
    "left({}, 0)",
    "left({}, 1)",
    "left({}, 20)",
    "left({}, 29)",
    "left({}, 31)",
    "left({}, 200)",
    "substring({}, 1, 12)",
    "substring({}, 24, 6)",
    "substring({}, 26, 9)",
    "substr({}, 100, 5)",
    "substr({}, 13, 1)",
    "substr({}, 40, 3)",
    "substr({}, 26, 4)",
]

SHAPES = [
    ("every row", "", None),
    ("two rows of three", " WHERE i % 3 <> 1", lambda i: i % 3 != 1),
    ("an irregular quarter of the rows", " WHERE i % 13 = 5 OR i % 4 = 1", lambda i: i % 13 == 5 or i % 4 == 1),
    ("one row of a hundred and one", " WHERE i % 101 = 0", lambda i: i % 101 == 0),
    ("the last 60 rows, fetched after a sort", " ORDER BY i DESC LIMIT 60", None),
    ("the last 1200 rows, fetched after a sort", " ORDER BY i DESC LIMIT 1200", None),
]

FILTERS = [
    ("i", "{} <> ''"),
    ("i", "octet_length({}) > 20"),
    ("i, length({})", "length({}) > 20"),
    ("i, length({})", "octet_length({}) > 20"),
    ("i, octet_length({})", "{} <> ''"),
    ("i, {}", "length({}) > 20"),
    ("i, left({}, 3)", "octet_length({}) > 20"),
]

def mismatches(pushed, computed):
    return f"(SELECT count(*) FROM (({pushed} EXCEPT {computed}) UNION ALL ({computed} EXCEPT {pushed})))"


t = Test(
    "Lengths and slices that the columnstore scan computes from the encoded strings, and the emptiness and length "
    "tests it answers from them, agree with the same functions of the values over every text codec: for every row, "
    "for selections of several densities and for rows fetched after a sort.")
for dataset, columns in DATASETS:
    table = f"spp_{dataset}"
    names = [name for name, _, _, _ in columns]
    for about, shape, selected in SHAPES:
        t.part()
        t.section(f"The {dataset} table, {about}.")
        definitions = ", ".join(f"{name} TEXT" + (f" USING COMPRESSION {codec}" if codec else "")
                                for name, codec, _, _ in columns)
        t.statement(f"CREATE TABLE {table} (i INT, {definitions}) WITH (compaction_interval = 0)")
        values = ", ".join(value for _, _, value, _ in columns)
        t.statement(f"INSERT INTO {table} SELECT i, {values} FROM range({ROWS}) r(i)")
        t.statement(f"VACUUM (FLUSH_TABLE) {table}")
        for form in FORMS:
            computed = ", ".join(f"{form.format(name)} AS {name}" for name in names)
            differs = " OR ".join(f"k.{name} IS DISTINCT FROM " + form.format(f"s.{name} || ''") for name in names)
            t.expect(f"SELECT count(*) AS mismatches FROM (SELECT i, {computed} FROM {table}{shape}) k "
                     f"JOIN {table} s USING (i) WHERE {differs}", ["mismatches"], [[0]])
        if selected:
            condition = shape.removeprefix(" WHERE ")
            for name, _, _, empty_of in columns:
                concatenated = f"{name} || ''"
                pairs = [(f"SELECT {listed.format(name)} FROM {table} WHERE ({condition}) AND {test.format(name)}",
                          f"SELECT {listed.format(concatenated)} FROM {table} "
                          f"WHERE ({condition}) AND {test.format(concatenated)}")
                         for listed, test in FILTERS]
                matches = sum(1 for i in range(ROWS) if selected(i) and empty_of(i) is False)
                t.expect(f"SELECT (SELECT count(*) FROM ({pairs[0][0]})) AS matches, "
                         + " + ".join(mismatches(pushed, computed) for pushed, computed in pairs)
                         + " AS mismatches",
                         ["matches", "mismatches"], [[matches, 0]])
        if shape:
            continue
        for name, _, _, empty_of in columns:
            for op, wanted in (("<>", False), ("=", True)):
                matches = sum(1 for i in range(ROWS) if empty_of(i) is wanted)
                pushed = f"SELECT i FROM {table} WHERE {name} {op} ''"
                computed = f"SELECT i FROM {table} WHERE {name} || '' {op} ''"
                t.expect(f"SELECT (SELECT count(*) FROM ({pushed})) AS matches, "
                         f"{mismatches(pushed, computed)} AS mismatches",
                         ["matches", "mismatches"], [[matches, 0]])
t.write()
