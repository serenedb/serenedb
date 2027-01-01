from sqllogic_gen import Test

t = Test("SQL export preserves the multiplicity and NULLs of each lateral "
         "VALUES row through filters, ordering, aggregates and joins.")
t.statement("SET threads=1;")
t.statement("SET sdb_faults='verify_statement_explain_sql_strict';")
source = ("FROM (VALUES (2),(NULL),(2),(1)) t(i), "
          "LATERAL (VALUES (i,0),(i,1),(i,2)) v(x,r)")
rows = [(x, r) for x in (1, 2, "NULL") for r in range(3)
        for _ in range(2 if x == 2 else 1)]
t.expect(f"SELECT x,r {source} ORDER BY x,r;", ["x", "r"], rows)
t.expect(f"SELECT x,r {source} WHERE x=0;", ["x", "r"], [])
t.expect(f"SELECT x,r {source} ORDER BY x,r LIMIT 2;", ["x", "r"], rows[:2])

ascending = "{1,1,1,2,2,2,2,2,2,NULL,NULL,NULL}"
descending = "{NULL,NULL,NULL,2,2,2,2,2,2,1,1,1}"
for expr, expected in (
    ("list_sort(list(x))", ascending),
    ("array_sort(list(x))", ascending),
    ("list_sort(list(x), 'DESC', 'NULLS FIRST')", descending),
    ("length(list_sort(list(x)))", 12),
):
    t.expect(f"SELECT {expr} AS result {source};", ["result"], [(expected,)])

for disabled in ("aggregate_function_rewriter", ""):
    t.statement(f"SET disabled_optimizers='{disabled}';")
    t.expect(f"SELECT list(x ORDER BY x) AS result {source};",
             ["result"], [(ascending,)])

t.expect(f"SELECT min(x) AS smallest,count(x) AS n {source};",
         ["smallest", "n"], [(1, 9)])
for expr, expected in (("min(x)", 1), ("list_sort(list(x))", "{1,2,2,NULL}")):
    t.expect(f"SELECT r,{expr} AS result {source} GROUP BY r ORDER BY r;",
             ["r", "result"], [(i, expected) for i in range(3)])
t.expect(f"SELECT DISTINCT x,r {source} ORDER BY x,r;", ["x", "r"],
         [(x, r) for x in (1, 2, "NULL") for r in range(3)])
t.expect(f"SELECT x,r {source} UNION ALL SELECT 2,3 ORDER BY x,r;",
         ["x", "r"], rows[:9] + [(2, 3)] + rows[9:])
for join, total in (("JOIN", 9), ("LEFT JOIN", 12)):
    t.expect(f"SELECT sum(x) AS sx,sum(r) AS sr {source} "
             f"{join} (VALUES (1),(2)) u(y) ON x=y;",
             ["sx", "sr"], [(15, total)])

t.statement("RESET sdb_faults;")
t.write()
