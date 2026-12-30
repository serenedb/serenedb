from sqllogic_gen import Test

t = Test("Wide IN lists, unions, joins and nested predicates retain their results.")
t.statement("CREATE TEMP TABLE dates AS SELECT i AS a, i % 7 AS b, "
            "DATE '2000-01-01' + i::INTEGER AS d FROM range(100000) r(i)")
years = ", ".join(map(str, range(1, 20001)))
t.expect(f"SELECT count(*) AS n FROM dates WHERE year(d) IN ({years})", ["n"], [(100000,)])

tables = ", ".join(f"range(10) r{i}(c)" for i in range(64))
joins = " AND ".join(f"r{i - 1}.c = r{i}.c" for i in range(1, 64))
t.expect(f"SELECT count(*) AS n FROM {tables} WHERE {joins}", ["n"], [(10,)])

t.statement("CREATE TEMP TABLE pairs AS SELECT i AS a, i % 7 AS b FROM range(1000) r(i)")
predicate = "a > 0"
for level in range(200, 0, -1):
    op = "AND" if level % 2 else "OR"
    predicate = f"(a > {level} {op} ({predicate}) {op} b < {level % 7})"
query = f"SELECT count(*) AS n FROM pairs WHERE {predicate}"
t.expect(query, ["n"], [(142,)])
t.statement("SET disabled_optimizers = 'expression_rewriter'")
t.expect(query, ["n"], [(142,)])
t.statement("RESET disabled_optimizers")

t.statement("SET SESSION preserve_insertion_order = true")
branches = " UNION ALL\n".join(f"SELECT {i} AS v" for i in range(20000))
t.expect("SELECT count(*) AS n, count(*) FILTER (WHERE v IS DISTINCT FROM pos - 1) AS misplaced "
         f"FROM (SELECT v, row_number() OVER () AS pos FROM ({branches}) u) ordered_rows",
         ["n", "misplaced"], [(20000, 0)])
t.write()
