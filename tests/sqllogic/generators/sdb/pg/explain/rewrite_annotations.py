from sqllogic_gen import Test

t = Test("Simplifying an expression preserves its collation and decimal precision.")
t.statement("CREATE TEMP TABLE rewrite_values(v VARCHAR)")
t.statement("INSERT INTO rewrite_values VALUES ('A'), ('a'), (NULL)")


def check(expression, rewritten):
    t.expect(f"EXPLAIN (SQL) SELECT {expression} AS result FROM rewrite_values",
             ["QUERY PLAN"], [(rewritten,)])


for expression in ("(v || '')", "('' || v)", "replace(v, 'x', 'x')",
                   "CASE WHEN true THEN v ELSE NULL END",
                   "CASE WHEN false THEN NULL ELSE v END",
                   "coalesce(v, NULL)", "least(v, v)", "greatest(v, v)"):
    check(f"{expression} COLLATE nocase",
          "SELECT r0.column0 COLLATE nocase AS result FROM pg_temp.rewrite_values AS r0(column0)")

check("('A' || '') COLLATE nocase",
      "SELECT CAST('A' COLLATE nocase AS varchar) AS result "
      "FROM (SELECT 1 FROM pg_temp.rewrite_values AS r0(column0)) AS r0(c0)")
check("CASE WHEN true THEN [[v]] ELSE [['A' COLLATE nocase]] END",
      "SELECT cast_to_type(list_value(CAST(list_value(r0.column0) AS varchar[])), "
      "CASE  WHEN (false) THEN (list_value(list_value(CAST(NULL AS varchar) COLLATE nocase))) "
      "ELSE NULL END) AS result FROM pg_temp.rewrite_values AS r0(column0)")
check("CAST(12.5 AS DECIMAL(9,2)) + CAST(0 AS DECIMAL(9,2))",
      "SELECT CAST(12.50 AS decimal(10, 2)) AS result "
      "FROM (SELECT 1 FROM pg_temp.rewrite_values AS r0(column0)) AS r0(c0)")
t.write()
