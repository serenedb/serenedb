from sqllogic_gen import Test

t = Test("Growing UNION ALL chains keep every row.")
terms = 0
while terms < 500:
    terms = int(terms * 1.1) + 1
    sql = " UNION ALL ".join(["SELECT 1 AS num"] * terms)
    t.expect(sql, ["num"], [(1,)] * terms)
t.write()
