from sqllogic_gen import Test

t = Test("A 5000-term disjunction keeps every matching row.")
t.statement("CREATE TEMP TABLE dates AS SELECT i AS a, i % 7 AS b, "
            "DATE '2000-01-01' + i::INTEGER AS d FROM range(100000) r(i)")
terms = " OR\n".join(f"(a = {i} AND b = {i % 7})" for i in range(5000))
t.expect(f"SELECT count(*) AS n FROM dates WHERE {terms}", ["n"], [(5000,)])
t.write()
