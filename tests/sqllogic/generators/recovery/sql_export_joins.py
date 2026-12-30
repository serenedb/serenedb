from sqllogic_gen import Test

t = Test("Exported joins preserve projected column order, duplicate matches "
         "and unmatched rows when either input is empty.")
t.statement("SET disabled_optimizers='empty_result_pullup,statistics_propagation';")
t.statement("SET sdb_faults='verify_statement_explain_sql_strict';")

for empty_left in (False, True):
    for empty_right in (False, True):
        left = "(VALUES (1,10),(2,20),(2,21)) l(a,x)"
        right = "(VALUES (2,100),(3,200)) r(b,y)"
        if empty_left:
            left = f"(SELECT * FROM {left} WHERE false) l"
        if empty_right:
            right = f"(SELECT * FROM {right} WHERE false) r"

        matches = [] if empty_left or empty_right else [(20, 100, 2),
                                                         (21, 100, 2)]
        unmatched_left = [] if empty_left else [(10, "NULL", "NULL")]
        unmatched_right = [] if empty_right else [("NULL", 200, 3)]
        if empty_right and not empty_left:
            unmatched_left += [(20, "NULL", "NULL"), (21, "NULL", "NULL")]
        if empty_left and not empty_right:
            unmatched_right.insert(0, ("NULL", 100, 2))

        def check(kind, columns, rows):
            names = ", ".join(columns)
            t.expect(f"SELECT {names} FROM {left} {kind} {right} ON a=b "
                     f"ORDER BY {names};", columns, rows)

        for kind in ("INNER JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN",
                     "JOIN BY (TYPE single)"):
            rows = list(matches)
            if kind in ("LEFT JOIN", "FULL JOIN", "JOIN BY (TYPE single)"):
                rows = unmatched_left + rows
            if kind in ("RIGHT JOIN", "FULL JOIN"):
                rows += unmatched_right
            check(kind, ["x", "y", "b"], rows)

        check("SEMI JOIN", ["x"], [(x,) for x, _, _ in matches])
        check("ANTI JOIN", ["x"], [(x,) for x, _, _ in unmatched_left])
        check("JOIN BY (TYPE right_semi)", ["y", "b"],
              [(100, 2)] if matches else [])
        check("JOIN BY (TYPE right_anti)", ["y", "b"],
              [(y, b) for _, y, b in unmatched_right])
        marked = [(x, "f") for x, _, _ in unmatched_left]
        marked += [(x, "t") for x, _, _ in matches]
        t.expect(f"SELECT x, matched FROM (SELECT * FROM {left} "
                 f"JOIN BY (TYPE mark) {right} ON a=b) m(a,x,matched) "
                 "ORDER BY x;", ["x", "matched"], marked)

t.statement("RESET sdb_faults;")
t.write()
