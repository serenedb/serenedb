from sqllogic_gen import Test

t = Test("Statements far larger than usual. A pass quadratic in their size "
         "runs into the timeout on the 3000-term AND chain, the 48 EXISTS "
         "subqueries, the 2000-column table and the 4000-branch UNION ALL, and "
         "into the time limit on the sum of 500 scalar subqueries. "
         "The sums and concatenations of 500 terms, the 200 alternating "
         "levels of AND and OR and the select list that repeats its grouping "
         "keys check that such statements are answered right.")

t.part()
t.statement("CREATE TABLE ps_t AS SELECT range::INT AS a, (range % 7)::INT AS b FROM range(10000)")
t.query("SELECT count(*) AS c FROM ps_t WHERE " + " AND ".join(f"a <> {i}" for i in range(3000)), ["c"])
t.query("SELECT count(*) AS c FROM ps_t t WHERE " + " AND ".join(
    f"EXISTS (SELECT 1 FROM ps_t s WHERE s.a = t.a + {k})" for k in range(48)), ["c"])
t.statement("DROP TABLE ps_t")

t.part()
t.statement("CREATE TABLE ps_w(" + ", ".join(f"c{i} INT" for i in range(2000)) + ")")
t.statement("INSERT INTO ps_w SELECT " + ", ".join(f"range + {i}" for i in range(2000)) + " FROM range(3)")
t.query("SELECT sum(" + " + ".join(f"c{i}" for i in range(0, 2000, 10)) + ") AS s FROM ps_w", ["s"])
t.query("SELECT count(*) AS c FROM (SELECT * FROM ps_w WHERE c0 >= 1)", ["c"])
t.statement("DROP TABLE ps_w")

t.part()
t.statement("CREATE TABLE ps_d AS SELECT range::INT AS x FROM range(10)")
t.query("SELECT count(*) AS c FROM (" + " UNION ALL ".join(
    f"SELECT DISTINCT x + {i} AS x FROM ps_d" for i in range(4000)) + ") t", ["c"])
t.statement("DROP TABLE ps_d")

LEVELS = 200


def alternating(flipped):
    condition = "a = 3"
    for i in range(LEVELS):
        term, operator = (f"a <> {i % 7}", "AND") if i % 2 == 0 else (f"a = {i % 11}", "OR")
        sides = (f"({condition})", term) if flipped else (term, f"({condition})")
        condition = f" {operator} ".join(sides)
    return condition


def alternating_holds(a):
    holds = a == 3
    for i in range(LEVELS):
        holds = holds and a != i % 7 if i % 2 == 0 else holds or a == i % 11
    return holds


t.part()
t.statement("CREATE TABLE ps_e AS SELECT range::INT AS a, 'x' AS c FROM range(10)")
total = " + ".join(["a"] * 500)
text = " || ".join(["c"] * 500)
t.expect(f"SELECT sum({total}) AS s FROM ps_e", ["s"], [[500 * 45]])
t.expect(f"SELECT sum({total}) AS s, sum(CASE WHEN a > 4 THEN {total} END) AS big, sum({total} + 1) AS more FROM ps_e",
         ["s", "big", "more"], [[500 * 45, 500 * 35, 500 * 45 + 10]])
t.expect(f"SELECT sum(length({text})) AS s FROM ps_e", ["s"], [[500 * 10]])
t.expect(f"SELECT length({text}) AS n, count(*) AS c FROM ps_e GROUP BY {text}", ["n", "c"], [[500, 10]])
matches = sum(map(alternating_holds, range(10)))
for flipped in (False, True):
    t.expect(f"SELECT count(*) AS c FROM ps_e WHERE {alternating(flipped)}", ["c"], [[matches]])
t.expect(f"SELECT count(*) AS c FROM ps_e WHERE ({alternating(False)}) = ({alternating(True)})", ["c"], [[10]])
keys = ["(a % 3)", "(a + 1)", "((a + 1) * 2)"]
t.expect(f"SELECT sum(v) AS s FROM (SELECT {' + '.join(keys * 150)} AS v FROM ps_e GROUP BY {', '.join(keys)}) t",
         ["s"], [[150 * sum(a % 3 + (a + 1) + (a + 1) * 2 for a in range(10))]])
t.statement("DROP TABLE ps_e")

t.part()
t.control("substitution on")
t.statement("CREATE TABLE ps_s AS SELECT range::INT AS a FROM range(10)")
t.statement("SET max_execution_time = 30000 * ${SDB_SLOWDOWN}")
t.expect("SELECT " + " + ".join(f"(SELECT count(*) FROM ps_s WHERE a > {i % 10})" for i in range(500)) + " AS s",
         ["s"], [[sum(9 - i % 10 for i in range(500))]])
t.statement("RESET max_execution_time")
t.statement("DROP TABLE ps_s")

t.write()
