from sqllogic_gen import Test, lit

WINDOW_FRAME = "SELECT sum(a) OVER (ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING)"
CASE = "SELECT CASE WHEN a THEN b ELSE c END"
MATCH_RECOGNIZE = ("SELECT * FROM t MATCH_RECOGNIZE (ORDER BY a MEASURES 1 AS m PATTERN (r) "
                   "DEFINE r AS a > 0)")

PARTS = [
    ("select_list[0].left", "SELECT a = 1"),
    ("select_list[0].right", "SELECT a = 1"),
    ("select_list[0].child", "SELECT a::INT"),
    ("select_list[0].type_expr", "SELECT a::INT"),
    ("select_list[0].child", 'SELECT a COLLATE "C"'),
    ("select_list[0].else_expr", CASE),
    ("select_list[0].case_checks[0].when_expr", CASE),
    ("select_list[0].case_checks[0].then_expr", CASE),
    ("select_list[0].input", "SELECT a BETWEEN b AND c"),
    ("select_list[0].lower", "SELECT a BETWEEN b AND c"),
    ("select_list[0].upper", "SELECT a BETWEEN b AND c"),
    ("select_list[0].subquery", "SELECT (SELECT 1)"),
    ("select_list[0].subquery.node", "SELECT (SELECT 1)"),
    ("select_list[0].child", "SELECT a = ANY (SELECT 1)"),
    ("select_list[0].arguments[0].expression", "SELECT f(a)"),
    ("select_list[0].arguments[1].expression.lhs", "SELECT f(a, lambda x: x)"),
    ("select_list[0].arguments[1].expression.expr", "SELECT f(a, lambda x: x)"),
    ("select_list[0].start_expr", WINDOW_FRAME),
    ("select_list[0].end_expr", WINDOW_FRAME),
    ("select_list[0].orders[0].expression", "SELECT sum(a) OVER (ORDER BY b)"),
    ("modifiers[0].orders[0].expression", "SELECT a ORDER BY a"),
    ("from_table.left", "SELECT * FROM a JOIN b ON true"),
    ("from_table.right", "SELECT * FROM a JOIN b ON true"),
    ("from_table.subquery", "SELECT * FROM (SELECT 1)"),
    ("from_table.function", "SELECT * FROM f(1)"),
    ("from_table.source", "SELECT * FROM t UNPIVOT (v FOR n IN (a, b))"),
    ("from_table.input", MATCH_RECOGNIZE),
    ("from_table.config", MATCH_RECOGNIZE),
    ("from_table.config.pattern", MATCH_RECOGNIZE),
    ("cte_map.map[0].value.query_node", "WITH q AS (SELECT 1) SELECT * FROM q"),
]

ELEMENTS = [
    ("select_list[0]", "SELECT a"),
    ("select_list[0].children[0]", "SELECT a IS NULL"),
    ("select_list[0].children[1]", "SELECT a[b]"),
    ("select_list[0].children[0]", "SELECT a AND b"),
    ("select_list[0].partitions[0]", "SELECT sum(a) OVER (PARTITION BY b)"),
    ("modifiers[0]", "SELECT a ORDER BY a"),
    ("group_expressions[0]", "SELECT a GROUP BY a"),
    ("from_table.subquery.node.from_table.values[0][0]", "SELECT * FROM (VALUES (1))"),
]


def document(sql):
    return f"json_serialize_sql('{lit(sql)}')"


def path(part):
    return f"'$.statements[0].node.{part}'"


def missing(part):
    name = part.split(".")[-1].split("[")[0]
    return f"Required part '{name}' is missing"


t = Test("json_deserialize_sql refuses a statement that lacks a part it needs, whether the part is "
         "null or not there at all, and names the part.")
for part, sql in PARTS + ELEMENTS:
    t.expect(f"SELECT json_deserialize_sql({document(sql)}) IS NOT NULL AS whole, "
             f"json_exists({document(sql)}, {path(part)}) AS present",
             ["whole", "present"], [["t", "t"]])
    t.error(f"SELECT json_deserialize_sql(json_set({document(sql)}, {path(part)}, 'null'))",
            missing(part))
for part, sql in PARTS:
    t.error(f"SELECT json_deserialize_sql(json_remove({document(sql)}, {path(part)}))",
            missing(part))
t.write()
