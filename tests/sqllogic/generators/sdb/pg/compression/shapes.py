from sqllogic_gen import Test

GOALS = ("default", "compact")

LETTERS = "'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789'"

DIGEST = "substr(md5(ord::VARCHAR), 1, 12)"
FIRST_DIGEST = "substr(md5('0'), 1, 12)"
GROUPED = f"'c' || lpad((ord // 8)::VARCHAR, 7, '0') || chr(31) || {DIGEST}"
GROUPED_FIRST = f"'c' || lpad('0', 7, '0') || chr(31) || {FIRST_DIGEST}"
FAMILY = f"'c' || lpad((ord % 3000)::VARCHAR, 7, '0') || chr(31) || {DIGEST}"


def printable(expression):
    return f"chr((32 + ({expression}) % 95)::INT)"


def crafted(n):
    group = f"(({n}) % 2600)"
    single = f"((({n}) - 5200) // 95 * 7919 % 857375)"
    pair = f"((({n}) - 34000) // 2)"
    return (
        f"CASE WHEN ({n}) < 5200 THEN chr((65 + ({n}) // 2600)::INT) || 'QWERTYUIOPASDFGHJKLZXCVBNM0123456789QWERTYUIOPA' "
        f"|| chr((48 + {group} % 3)::INT) || "
        + " || ".join(printable(f"{group} * {step} % 857375 // {power}") for step in (7919, 104729) for power in (1, 95, 9025))
        + f" || {printable(f'{group} * 31')} "
        f"WHEN ({n}) < 34000 THEN {printable(f'({n}) - 5200')} || "
        + " || ".join(printable(f"{single} // {power}") for power in (1, 95, 9025))
        + f" ELSE chr((97 + {pair} % 26)::INT) || chr((97 + {pair} // 26 % 26)::INT) "
        f"|| substr({LETTERS}, (2 * ({pair} // 676) + (({n}) - 34000) % 2 + 1)::INT, 1) END")


TEXTS = {
    "one row": ("'only'", 1),
    "one NULL": ("NULL::VARCHAR", 1),
    "only NULLs": ("NULL::VARCHAR", 40000),
    "only empty texts": ("''", 40000),
    "one value everywhere": ("'the/same/value/every/time'", 40000),
    "one huge value": ("repeat('H', 60000)", 40),
    "one shared beginning": (f"'one/shared/prefix/for/absolutely/everything/' || {DIGEST}", 40000),
    "NULLs, empty texts and paths": (
        "CASE WHEN ord % 7 = 0 THEN NULL WHEN ord % 7 = 1 THEN '' "
        f"ELSE 'p/' || lpad((ord // 8)::VARCHAR, 7, '0') || '/' || {DIGEST} END", 40000),
    "three values": ("'v' || ord % 3", 40000),
    "a letter in front of a digest": ("chr((65 + ord // 2 % 26)::INT) || md5(ord::VARCHAR)", 60000),

    "one longer text late": (f"CASE WHEN ord = 33000 THEN repeat('L', 160) ELSE {DIGEST} END", 34600),
    "longer texts in steps": (
        "CASE ord WHEN 20000 THEN repeat('a', 130) WHEN 24000 THEN repeat('b', 260) WHEN 28000 THEN repeat('c', 520) "
        f"WHEN 32000 THEN repeat('d', 1040) ELSE {DIGEST} END", 34600),
    "the longest text first": (f"CASE WHEN ord = 0 THEN repeat('L', 160) ELSE {DIGEST} END", 34600),
    "texts that grow": (f"repeat('x', (8 + ord // 400)::INT) || {DIGEST}", 20000),
    "a longer text, then one value": (
        f"CASE WHEN ord = 32000 THEN repeat('L', 160) WHEN ord >= 33000 THEN {FIRST_DIGEST} ELSE {DIGEST} END", 34600),
    "a long text among short pairs": (
        "CASE WHEN ord = 48000 THEN (SELECT n.s FROM noise n WHERE n.seed = 48000) ELSE "
        + " || ".join(f"substr({LETTERS}, (1 + hash((ord // 2) * 6 + {k}) % 62)::INT, 1)" for k in range(6)) + " END", 50001),
    "long noise among short texts": ("coalesce((SELECT n.s FROM noise n WHERE n.seed = ord), 'v' || ord)", 2000),
    "noise among short texts": ("coalesce((SELECT left(n.s, 6000) FROM noise n WHERE n.seed = ord), 'v' || ord)", 2000),
    "one long value": ("repeat('x', 20000)", 100),

    **{f"{unique} digests, then one value": (f"CASE WHEN ord < {unique} THEN {DIGEST} ELSE {FIRST_DIGEST} END", unique + 1600)
       for unique in (29000, 31000, 33000, 35000, 37000)},
    "digests, then NULLs": (f"CASE WHEN ord < 33000 THEN {DIGEST} END", 34600),
    "one NULL among digests": (f"CASE WHEN ord <> 16000 THEN {DIGEST} END", 34600),
    "digests, a longer one, one value": (
        f"CASE WHEN ord < 33000 THEN {DIGEST} WHEN ord = 33000 "
        "THEN substr(md5('b1') || md5('b2') || md5('b3') || md5('b4') || md5('b5') || md5('b6'), 1, 160) "
        f"ELSE {FIRST_DIGEST} END", 34601),
    "groups of eight": (GROUPED, 34600),
    "groups of eight, a longer text, one value": (
        f"CASE WHEN ord = 32000 THEN repeat('L', 160) WHEN ord >= 33000 THEN {GROUPED_FIRST} ELSE {GROUPED} END", 34600),
    "the first text again at the end": (f"CASE WHEN ord = 25000 THEN {GROUPED_FIRST} ELSE {GROUPED} END", 25001),
    "a NULL at the end": (f"CASE WHEN ord <> 25000 THEN {GROUPED} END", 25001),
    "the first text again in the middle": (f"CASE WHEN ord = 12000 THEN {GROUPED_FIRST} ELSE {GROUPED} END", 25001),
    "shuffled families, the first text again": (f"CASE WHEN ord = 25000 THEN {GROUPED_FIRST} ELSE {FAMILY} END", 25001),
    "shuffled families and a NULL": (f"CASE WHEN ord <> 25000 THEN {FAMILY} END", 25001),

    "runs of 143 texts": ("'k' || lpad((ord // 2100)::VARCHAR, 3, '0') || repeat('x', 36) || substr(md5((ord // 2100)::VARCHAR), 1, 8)", 300000),
    "the 16th value late": ("'b' || lpad((ord % CASE WHEN ord < 215000 THEN 15 ELSE 16 END)::VARCHAR, 2, '0')", 220000),
    "the 64th value halfway": ("'n' || lpad((ord % CASE WHEN ord < 75000 THEN 63 ELSE 64 END)::VARCHAR, 2, '0')", 100000),
    "the 128th value late": ("'w' || lpad((ord % CASE WHEN ord < 192000 THEN 127 ELSE 128 END)::VARCHAR, 3, '0')", 200000),
    "the 128th value late, with NULLs": (
        "CASE WHEN ord % 10 <> 3 THEN 'w' || lpad((ord % CASE WHEN ord < 192000 THEN 127 ELSE 128 END)::VARCHAR, 3, '0') END", 210000),

    **{f"groups of {size}, then a digest": (f"'g' || lpad((ord // {size})::VARCHAR, 7, '0') || '|' || md5(ord::VARCHAR)", 60000)
       for size in (2, 3, 12, 24, 48, 96, 194, 1024)},
    "two digests": ("md5(ord::VARCHAR) || md5((ord * 7)::VARCHAR)", 60000),
    "two large groups, then thousands of pairs": (crafted("ord"), 43750),
    "the same after a full part": (f"CASE WHEN ord < 122880 THEN 'f' || ord ELSE {crafted('ord - 122880')} END", 122880 + 43750),
    "five hundred beginnings": ("'prefix_' || ord % 500 || '_body_' || ord", 1000000),
    "four thousand URLs": ("'https://example.com/path/segment/subpath/page/' || ord % 4000", 200000),
    "URLs that never repeat": ("'https://u.example/' || ord", 20000),
    "NULLs, empty texts, other alphabets and URLs": (
        "CASE ord % 5 WHEN 0 THEN NULL WHEN 1 THEN '' WHEN 2 THEN 'café ☕ 日本 /' || ord % 3000 "
        "ELSE 'https://example.com/article/category/' || ord % 3000 END", 200000),

    "more and more values": ("'r' || hash(ord) % (4 * (1 << LEAST(ord // 25000, 7)::INT))", 200000),
    "blocks of digests and of few values": ("CASE WHEN ord // 15000 % 2 = 0 THEN 'u' || md5(ord::VARCHAR) ELSE 'd' || hash(ord) % 97 END", 180000),
    "holes and lengths": (
        "CASE WHEN hash(ord * 3) % 100 < 12 THEN NULL WHEN hash(ord * 3) % 100 < 18 THEN '' "
        "WHEN hash(ord * 5) % 1000 = 7 THEN repeat('L', 800) || ord % 71 "
        "ELSE repeat('x', (1 + hash(ord * 7) % 90)::INT) || ord % 331 END", 150000),
    "paths, numbers and cut digests": (
        "CASE WHEN hash(ord * 11) % 100 < 10 THEN NULL "
        "WHEN ord // 15000 % 3 = 0 THEN 'p/' || lpad((ord // 8)::VARCHAR, 7, '0') || '/' || md5(ord::VARCHAR) "
        "WHEN ord // 15000 % 3 = 1 THEN 'p/' || hash(ord) % (16 * (1 + ord // 30000)) "
        "ELSE 'q/' || substr(md5((ord % 20000)::VARCHAR), 1, (1 + hash(ord * 13) % 24)::INT) END", 150000),
    "any bytes and other alphabets": (
        "CASE WHEN ord >= 60000 THEN repeat('long/', 3000) || ord WHEN ord % 17 = 0 THEN NULL WHEN ord % 17 = 1 THEN '' "
        "ELSE (ARRAY['https://example.com/', 'ftp://host/path/', 'shared/prefix/family/', 'café/☕/', '日本語/テスト/', 'x'])[(hash(ord) % 6 + 1)::INT] "
        "|| repeat(chr((32 + hash(ord * 3) % 94)::INT), (hash(ord * 7) % 60)::INT) || repeat('日', (hash(ord * 11) % 8)::INT) || ord % 2000 END", 60020),
}

SHUFFLED = ("shuffled families, the first text again", "shuffled families and a NULL")

WIDE_CODE = "(hash(ord % 100) >> 2)::BIGINT"

NUMBERS = {
    "runs of forty": ("INTEGER", "(ord // 40)::INTEGER", 200000),
    "runs of forty with missing runs": ("SMALLINT", "CASE WHEN ord // 40 % 11 <> 5 THEN (ord // 40)::SMALLINT END", 200000),
    "runs of forty quarters": ("DOUBLE", "((ord // 40) / 4.0)::DOUBLE", 200000),
    "runs of a hundred eighths": ("REAL", "((ord // 100) / 8.0)::REAL", 120000),
    "narrow runs": ("TINYINT", "(ord // 100 % 100)::TINYINT", 120000),
    "runs of 128 bits": ("HUGEINT", "(ord // 100)::HUGEINT", 120000),
    "unsigned runs": ("UBIGINT", "(ord // 100)::UBIGINT", 120000),
    "missing runs of fifty": ("INTEGER", "CASE WHEN ord // 50 % 7 <> 3 THEN (ord // 50)::INTEGER END", 120000),
    "runs longer than a part": ("INTEGER", "(ord // 150000)::INTEGER", 450000),
    "32 runs": ("INTEGER", "(ord // 100)::INTEGER", 3200),
    "33 runs": ("INTEGER", "(ord // 100)::INTEGER", 3300),
    "runs of two": ("INTEGER", "(ord // 2 % 100)::INTEGER", 300000),
    "one number": ("INTEGER", "7", 1),
    "only missing numbers": ("INTEGER", "NULL::INTEGER", 5000),
    "every third number missing": ("BIGINT", "CASE WHEN ord % 3 <> 0 THEN ord END", 20000),
    "the least and the greatest by turns": ("BIGINT", "CASE WHEN ord % 2 = 0 THEN -9223372036854775807 - 1 ELSE 9223372036854775807 END", 120000),
    "numbers that never repeat": ("INTEGER", "(ord * 100003 % 2000000000)::INTEGER", 300000),
    "a permutation": ("BIGINT", "ord * 7919 % 100003", 20000),
    "steps of three": ("BIGINT", "1000000 + ord * 3", 20000),
    "a hundred wide codes": ("BIGINT", WIDE_CODE, 20000),
    "a thousand small codes": ("INTEGER", "(ord % 1009)::INTEGER", 20000),
    "sevenths": ("DOUBLE", "ord / 7.0", 20000),
    "three hundred UUIDs": ("UUID", "md5((ord % 300)::VARCHAR)::UUID", 20000),
    "lists of a number and a small one": ("BIGINT[]", "[ord, ord % 7]", 20000),
    "lists of a run": ("INTEGER[]", "[(ord // 1000)::INTEGER, 7]", 20000),
    "empty lists, then lists": ("DOUBLE[]", "CASE WHEN ord < 5000 THEN [] ELSE [ord / 10.0, ord * 0.1234567891] END", 10000),
    "maps of thirteen keys": ("MAP(TEXT, INTEGER)", "MAP {'key-' || ord % 13: (ord % 7)::INTEGER}", 20000),
}

SHAPES = [(name, "TEXT", expression, rows) for name, (expression, rows) in TEXTS.items()]
SHAPES += [(name, column, expression, rows) for name, (column, expression, rows) in NUMBERS.items()]


def check(t, expression, rows, places):
    compared = f"SELECT count(*) AS rows, count(*) FILTER (WHERE v IS DISTINCT FROM expected) AS wrong FROM (SELECT v, {expression} AS expected FROM shape"
    t.expect(f"{compared}) q", ["rows", "wrong"], [[rows, 0]])
    t.expect(f"{compared} WHERE ord IN ({', '.join(map(str, places))}) ORDER BY hash(ord) LIMIT 10) q", ["rows", "wrong"], [[len(places), 0]])
    same = {
        "equal": "count(*) FROM {} WHERE v = (SELECT v FROM some_row)",
        "less": "count(*) FROM {} WHERE v < (SELECT v FROM some_row)",
        "distinct_values": "count(DISTINCT v) FROM {}",
        "not_null": "count(v) FROM {}",
    }
    t.expect(f"WITH expected AS (SELECT {expression} AS v FROM range({rows}) t(ord)), "
             f"some_row AS (SELECT {expression} AS v FROM (SELECT {rows // 2}::BIGINT AS ord) t) SELECT "
             + ", ".join(f"(SELECT {form.format('shape')}) = (SELECT {form.format('expected')}) AS {name}" for name, form in same.items()),
             list(same), [["t"] * len(same)])


t = Test("Columns of every shape come back as they were written, in both choices, stored at once and after a merge of "
         "two parts: texts that stop being unique, that grow, that share their beginnings, runs, steps and codes of "
         "numbers, and pseudo-random mixes of all that. Every value is computed from its row number.")
t.statement("SET client_min_messages = error")
t.statement("SET threads = 1")
for shapes in t.parts(SHAPES, 9):
    t.statement("CREATE TEMP TABLE noise AS SELECT seed, string_agg(chr((32 + hash(seed * 16384 + i) % 95)::INT), '' ORDER BY i) AS s "
                "FROM (SELECT 48000 AS seed, 16000 AS size UNION ALL SELECT o, 16200 FROM range(7, 2000, 50) r(o)) n, range(16200) c(i) "
                "WHERE i < size GROUP BY seed")
    for name, column, expression, rows in shapes:
        order = " ORDER BY hash(ord)" if name in SHUFFLED else ""
        for goal in GOALS:
            t.section(f"{name[0].upper()}{name[1:]}, {goal}.")
            table = f"CREATE TABLE shape (ord BIGINT, v {column}) WITH (compression = '{goal}', compaction_interval = 0)"
            cut = rows * 2 // 3
            for parts in ([(0, rows)], [(0, cut), (cut, rows)]):
                if len(parts) > 1 and not 1 < rows <= 200000:
                    continue
                t.statement(table)
                for first, last in parts:
                    t.statement(f"INSERT INTO shape SELECT ord, {expression} FROM range({first}, {last}) t(ord){order}")
                    t.statement("VACUUM (FLUSH_TABLE) shape")
                if len(parts) > 1:
                    t.statement("VACUUM (COMPACT_TABLE) shape")
                    t.expect("SELECT count(DISTINCT row_group_id) AS segments FROM pragma_storage_info('shape')", ["segments"], [[1]])
                check(t, expression, rows, sorted({0, max(cut - 1, 0), cut, rows - 1}))
                t.statement("DROP TABLE shape")
t.write()
