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
    "WHEN i % 29 = 0 THEN repeat(md5(i::TEXT), 5) "
    "ELSE repeat('ёжик и ', 3 + i % 11) || lpad((i / 7)::TEXT, 5, '0') || repeat('🦆', i % 3) "
    "|| chr((1 + i % 120)::INT) END"
)

DATASETS = [
    ("urls", [(name, codec, URLS) for name, codec in CODECS]
     + [("a", "dict_fsst", FEW_URLS), ("pa", "fsst", FEW_URLS), ("c", None, "'константа-🦆'"), ("v", None, "NULL")]),
    ("chars", [(name, codec, CHARS) for name, codec in CODECS]),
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

FILTERS = [
    ("i", "{} <> ''"),
    ("i", "{} = ''"),
    ("i", "{0} <> '' AND {0} < 'https://example.com/path/01'"),
    ("i", "({0} = '' OR {0} >= 'https://example.com/path/01')"),
    ("i", "{} LIKE '%01%'"),
    ("i", "{} LIKE '%0h%'"),
    ("i", "{} NOT LIKE '%zz%'"),
    ("i", "12 <= length({})"),
    ("i, length({})", "{} IS NOT NULL"),
    ("i, length({})", "{} <> ''"),
    ("i, length({})", "length({}) > 20"),
    ("i, length({})", "octet_length({}) > 20"),
    ("i, octet_length({})", "{} <> ''"),
    ("i, octet_length({})", "{} > 'https://example.com/path/01'"),
    ("i, left({}, 3)", "{} <> ''"),
    ("i, left({}, 3)", "octet_length({}) > 20"),
    ("i, left({}, 28)", "{} LIKE '%и%'"),
    ("i, substring({}, 9, 11)", "{} <> ''"),
    ("i, substring({}, 9, 11)", "{} IN ('ab', '')"),
    ("i, length({})", "length({}) < i % 40"),
    ("i, length({})", "{} = ''"),
    ("i, left({}, 3)", "{} = ''"),
    ("i, octet_length({})", "{} IS NULL"),
    ("i, left({}, 3)", "{} < 'https://example.com/path/' || i"),
    ("i, {}", "length({}) > 20"),
    ("i, {}", "{} = ''"),
    ("i, {}", "{} IS NULL"),
]

COMPARISONS = [
    ("i", f"{function}({{}}) {comparison} {length}")
    for function in ("octet_length", "length")
    for comparison in ("=", "<>", "<", "<=", ">", ">=")
    for length in (0, 1, 12)
]

SHAPES = [
    ("every row", "", FILTERS + COMPARISONS),
    ("two rows of three", " WHERE i % 3 <> 1", FILTERS),
    ("an irregular quarter of the rows", " WHERE (i % 13 = 5 OR i % 4 = 1)", FILTERS),
    ("an irregular tenth of the rows", " WHERE (i % 13 = 5 OR i % 29 = 1)", []),
    ("one row of a hundred and one", " WHERE i % 101 = 0", FILTERS + COMPARISONS),
    ("a range inside one window", " WHERE i BETWEEN 9000 AND 9700", []),
    ("the last 60 rows, fetched after a sort", " ORDER BY i DESC LIMIT 60", []),
    ("the last 1200 rows, fetched after a sort", " ORDER BY i DESC LIMIT 1200", []),
]

LONG_CODECS = [("un", "uncompressed"), ("pl", "lz4"), ("p", "fsst"), ("d", "dict_fsst")]
LONG = (
    "CASE WHEN i % 7 = 3 THEN NULL WHEN i % 11 = 0 THEN '' WHEN i % 5 = 0 THEN repeat('ж', 2047 + i % 3) "
    "WHEN i % 13 = 0 THEN repeat('ab', 2500) ELSE repeat('xyz', i % 40) END"
)

HALVES = {
    "few": ("CASE WHEN i % 7 = 3 THEN NULL WHEN i % 7 = 5 THEN '' ELSE 'слово ' || i % 5 END", "DICT_LZ4"),
    "own": ("CASE WHEN i % 7 = 3 THEN NULL WHEN i % 11 = 5 THEN '' ELSE 'строка ' || i * 7919 END", "FSST"),
    "same": ("'константа'", "Constant"),
    "none": ("NULL", "Constant"),
}
SPLIT = 700
SPANNED = 1500


def in_full(column):
    return f"replace({column}, '~none~', '')"


def differs(table, where, listed, test, name):
    pushed, computed = (f"(SELECT sum(hash({listed.format(value)})) FROM {table}{where}{test.format(value)})"
                        for value in (name, in_full(name)))
    return f"({pushed} IS DISTINCT FROM {computed})::INT"


t = Test(
    "Lengths and slices that the columnstore scan computes from the encoded strings, and the filters it answers from "
    "them, agree with the same functions of the values over every text codec: for every row, for selections of "
    "several densities and for rows fetched after a sort.")
for dataset, columns in DATASETS:
    table = f"spp_{dataset}"
    definitions = ", ".join(f"{name} TEXT" + (f" USING COMPRESSION {codec}" if codec else "")
                            for name, codec, _ in columns)
    values = ", ".join(value for _, _, value in columns)
    for about, shape, filters in SHAPES:
        t.part()
        t.section(f"The {dataset} table, {about}.")
        t.statement(f"CREATE TABLE {table} (i INT, {definitions}) WITH (compaction_interval = 0)")
        t.statement(f"INSERT INTO {table} SELECT i, {values} FROM range({ROWS}) r(i)")
        t.statement(f"VACUUM (FLUSH_TABLE) {table}")
        t.expect(f"SELECT column_name, string_agg(DISTINCT lower(compression), ',') AS codecs "
                 f"FROM pragma_storage_info('{table}') WHERE segment_type = 'VARCHAR' AND compression <> 'Constant' "
                 "GROUP BY column_name ORDER BY column_name",
                 ["column_name", "codecs"], sorted((name, codec) for name, codec, _ in columns if codec))
        for form in FORMS:
            computed = ", ".join(f"{form.format(name)} AS {name}" for name, _, _ in columns)
            wrong = " OR ".join(f"k.{name} IS DISTINCT FROM " + form.format(in_full(f"s.{name}"))
                                for name, _, _ in columns)
            t.expect(f"SELECT count(*) AS mismatches FROM (SELECT i, {computed} FROM {table}{shape}) k "
                     f"JOIN {table} s USING (i) WHERE {wrong}", ["mismatches"], [[0]])
        where = f"{shape} AND " if shape else " WHERE "
        for name, _, _ in columns:
            for first in range(0, len(filters), 16):
                wrong = [differs(table, where, listed, test, name) for listed, test in filters[first:first + 16]]
                t.expect(f"SELECT {' + '.join(wrong)} AS mismatches", ["mismatches"], [[0]])

t.part()
t.section("Strings of 4096 bytes and more: an uncompressed block keeps them outside, so their length is not in it.")
t.statement("CREATE TABLE spp_long (i INT, " + ", ".join(f"{name} TEXT USING COMPRESSION {codec}"
                                                         for name, codec in LONG_CODECS)
            + ") WITH (compaction_interval = 0)")
t.statement(f"INSERT INTO spp_long SELECT i, {', '.join([LONG] * len(LONG_CODECS))} FROM range(3000) r(i)")
t.statement("VACUUM (FLUSH_TABLE) spp_long")
for shape in ("", " WHERE i % 3 <> 1", " WHERE i % 101 = 5", " WHERE un <> ''", " ORDER BY i DESC LIMIT 60"):
    for form in ("octet_length({})", "length({})", "left({}, 3)", "substr({}, 4090, 12)"):
        computed = ", ".join(f"{form.format(name)} AS {name}" for name, _ in LONG_CODECS)
        wrong = " OR ".join(f"k.{name} IS DISTINCT FROM " + form.format(in_full(f"s.{name}")) for name, _ in LONG_CODECS)
        t.expect(f"SELECT count(*) AS mismatches FROM (SELECT i, {computed} FROM spp_long{shape}) k "
                 f"JOIN spp_long s USING (i) WHERE {wrong}", ["mismatches"], [[0]])

t.part()
t.section("An index that names a codec writes all rows anew, so two segments merge into one with a block for each and the "
          "rows of one vector come from two blocks: of different codecs, with NULLs inside the codes or in a mask of "
          "their own.")
halves = {f"{first}_{second}": (HALVES[first], HALVES[second]) for first in HALVES for second in HALVES}
t.statement("CREATE TABLE spp_halves (i INT, " + ", ".join(f"{name} TEXT" for name in halves)
            + ") WITH (compaction_interval = 0)")
for half, rows in enumerate((f"range({SPLIT})", f"range({SPLIT}, {SPANNED})")):
    t.statement("INSERT INTO spp_halves SELECT i, " + ", ".join(pair[half][0] for pair in halves.values())
                + f" FROM {rows} r(i)")
    t.statement("VACUUM (FLUSH_TABLE) spp_halves")
t.statement("CREATE INDEX spp_halves_idx ON spp_halves USING inverted (i) "
            f"INCLUDE (i included (compression = 'bitpacking'), {', '.join(halves)})")
t.expect("SELECT column_name, count(DISTINCT row_group_id) AS segments, "
         "string_agg(start || '+' || count || ' ' || compression, ', ' ORDER BY start) AS blocks "
         "FROM pragma_storage_info('spp_halves_idx') WHERE column_name <> 'i' AND segment_type <> 'VALIDITY' "
         "GROUP BY column_name ORDER BY column_name",
         ["column_name", "segments", "blocks"],
         sorted((name, 1, f"0+{SPLIT} {first}, {SPLIT}+{SPANNED - SPLIT} {second}")
                for name, ((_, first), (_, second)) in halves.items()))
for where in ("i % 9 = 1", "i % 40 = 4", "i % 3 = 0", "i BETWEEN 650 AND 760", "i % 3 <> 1", "TRUE"):
    for form in ("octet_length({})", "length({})", "left({}, 3)", "left({}, 9)", "substr({}, 4, 6)"):
        computed = ", ".join(f"{form.format(name)} AS {name}" for name in halves)
        wrong = " OR ".join(f"k.{name} IS DISTINCT FROM " + form.format(in_full(f"s.{name}")) for name in halves)
        t.expect(f"SELECT count(*) AS mismatches FROM (SELECT i, {computed} FROM spp_halves_idx WHERE {where}) k "
                 f"JOIN spp_halves s USING (i) WHERE {wrong}", ["mismatches"], [[0]])
t.write()
