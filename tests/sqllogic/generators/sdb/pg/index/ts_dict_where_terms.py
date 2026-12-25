from sqllogic_gen import Test

ROWS = 6000
TABLES = {"wt_whole": "", "wt_units": ", row_group_size = 2048"}

TERM_SQL = ("CASE WHEN i % 1000 = 7 THEN 'one' || i "
            "WHEN (i - 1) % 900 < 200 THEN 'run' "
            "WHEN (i * 7919) % 13 < 6 THEN 'dense' "
            "WHEN i % 37 = 0 THEN 'sparse' ELSE 'other' END")


def term(i):
    if i % 1000 == 7:
        return f"one{i}"
    if (i - 1) % 900 < 200:
        return "run"
    if (i * 7919) % 13 < 6:
        return "dense"
    return "sparse" if i % 37 == 0 else "other"


def spread(i):
    return (i * i + 7 * i) % 41


def between(first, last):
    return (f"p BETWEEN {first} AND {last}", lambda i: first <= i <= last)


def either(a, b):
    return (f"p IN ({a}, {b})", lambda i: i in (a, b))


def spread_is(value):
    return (f"w = {value}", lambda i: spread(i) == value)


FILTERS = [
    *(between(first, first + first % 5) for first in range(1, ROWS, 149)),
    *(between(word - 1, word + 1) for word in range(64, ROWS, 64 * 5)),
    *(between(word, word) for word in range(65, ROWS, 64 * 7)),
    *(either(a, ROWS - a) for a in range(3, 600, 61)),
    *(spread_is(value) for value in range(0, 41, 5)),
    between(1, 1),
    between(ROWS, ROWS),
    between(1, ROWS),
]

t = Test("ts_dict_agg under a WHERE lists a term only when a matched row holds "
         "it, whatever lies between the matched rows: terms stored as runs, "
         "dense, sparse and in a single row, matched rows on both sides of a "
         "64-row word, on a segment scanned whole and on one split into units, "
         "before and after deletions. The generator works every list out from "
         "the rows it inserts.")


def check(live):
    for table in TABLES:
        for sql, matches in FILTERS:
            terms = sorted({term(i) for i in live if matches(i)})
            if terms:
                t.expect(f"SELECT list_sort(ts_dict_agg(s)) AS terms "
                         f"FROM {table}_idx WHERE {sql}",
                         ["terms"], [["{" + ",".join(terms) + "}"]])


t.statement("SET threads = 1")
for table, options in TABLES.items():
    t.statement(f"CREATE TABLE {table} (p INT PRIMARY KEY, s VARCHAR, w INT) "
                f"WITH (compaction_interval = 0{options})")
    t.index(f"{table}_idx", table, "p, s, w")
    t.statement(f"INSERT INTO {table} SELECT i, {TERM_SQL}, "
                f"(i * i + 7 * i) % 41 FROM generate_series(1, {ROWS}) g(i)")
    t.statement(f"VACUUM (FLUSH_TABLE) {table}")
t.statement("RESET threads")

t.section("Every row live.")
check(range(1, ROWS + 1))

t.section("After deletions.")
for table in TABLES:
    t.statement(f"DELETE FROM {table} WHERE p % 11 = 0")
    t.statement(f"VACUUM (FLUSH_TABLE) {table}")
check([i for i in range(1, ROWS + 1) if i % 11 != 0])
t.write()
