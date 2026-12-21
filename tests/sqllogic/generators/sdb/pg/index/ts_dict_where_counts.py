import collections

from sqllogic_gen import Test

ROWS = 20000
UNIT = 2048

TERM_SQL = ("CASE WHEN i % 97 = 0 THEN NULL "
            "WHEN i % 1000 = 7 THEN 'one' || i "
            "WHEN i BETWEEN 4500 AND 4700 THEN 'local' "
            "WHEN (i - 1) % 4000 < 1500 THEN 'run' "
            "WHEN (i * 7919) % 13 < 6 THEN 'dense' "
            "WHEN i % 37 = 0 THEN 'sparse' ELSE 'other' END")


def term(i):
    if i % 97 == 0:
        return None
    if i % 1000 == 7:
        return f"one{i}"
    if 4500 <= i <= 4700:
        return "local"
    if (i - 1) % 4000 < 1500:
        return "run"
    if (i * 7919) % 13 < 6:
        return "dense"
    return "sparse" if i % 37 == 0 else "other"


def few(i):
    return f"g{i % 3}"


def spread(i):
    return (i * i + 7 * i) % 41


def between(first, last):
    return (f"p BETWEEN {first} AND {last}", lambda i: first <= i <= last)


def ends(size):
    return (f"p <= {size} OR p > {ROWS - size}",
            lambda i: i <= size or i > ROWS - size)


def spread_is(value):
    return (f"w = {value}", lambda i: spread(i) == value)


FILTERS = [
    between(1, 1),
    between(ROWS, ROWS),
    between(1, ROWS),
    *(between(edge - 1, edge + 2) for edge in range(UNIT, ROWS, UNIT)),
    between(UNIT + 100, UNIT + 163),
    between(UNIT * 2, UNIT * 3),
    between(UNIT * 2 + 1, UNIT * 5 + 77),
    between(4600, 4600),
    between(5007, 5007),
    ends(1),
    ends(70),
    *(spread_is(value) for value in range(0, 41, 8)),
]

t = Test("Grouped counts under a WHERE on a segment split into units: each "
         "unit counts its own matched rows, with matched rows at the edges of "
         "units, in one unit only, at both ends of the table or everywhere, "
         "for terms stored as runs, dense, sparse, in a single row and in one "
         "unit only, and for NULLs, with one worker and with several, before "
         "and after deletions. The generator works every count out from the "
         "rows it inserts.")


def check(live):
    for threads in (1, 4):
        t.statement(f"SET threads = {threads}")
        for sql, matches in FILTERS:
            for column, value in (("s", term), ("g", few)):
                counts = collections.Counter(
                    value(i) for i in live if matches(i))
                rows = sorted(counts.items(),
                              key=lambda row: (row[0] is None, row[0] or ""))
                if rows:
                    t.expect(f"SELECT {column}, count(*) AS c FROM wc "
                             f"WHERE {sql} GROUP BY {column} ORDER BY {column}",
                             [column, "c"],
                             [["NULL" if name is None else name, count]
                              for name, count in rows])
        t.expect("SELECT count(*) AS groups FROM "
                 "(SELECT s, count(*) FROM wc WHERE p < 0 GROUP BY s)",
                 ["groups"], [[0]])
    t.statement("RESET threads")


t.statement("SET threads = 1")
t.statement("CREATE TABLE wc (p INT PRIMARY KEY, s VARCHAR, g VARCHAR, w INT) "
            f"WITH (compaction_interval = 0, row_group_size = {UNIT})")
t.index("wc_idx", "wc", "p, s, g, w")
t.statement(f"INSERT INTO wc SELECT i, {TERM_SQL}, 'g' || (i % 3), "
            f"(i * i + 7 * i) % 41 FROM generate_series(1, {ROWS}) g(i)")
t.statement("VACUUM (FLUSH_TABLE) wc")

t.section("Every row live.")
check(range(1, ROWS + 1))

t.section("After deletions.")
t.statement("DELETE FROM wc WHERE p % 11 = 0")
t.statement("VACUUM (FLUSH_TABLE) wc")
check([i for i in range(1, ROWS + 1) if i % 11 != 0])
t.write()
