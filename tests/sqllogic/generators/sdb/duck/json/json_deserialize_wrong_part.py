import json

from sqllogic_gen import Test, lit

INTEGER = {"id": "INTEGER"}
FIELDS = {"type": "STRUCT_TYPE_INFO", "child_types": [{"first": "a", "second": INTEGER}]}
STRUCT = {"id": "STRUCT", "type_info": FIELDS}
ARRAY = {"id": "ARRAY",
         "type_info": {"type": "ARRAY_TYPE_INFO", "child_type": INTEGER, "size": 2}}
LIST = {"id": "LIST", "type_info": {"type": "LIST_TYPE_INFO", "child_type": INTEGER}}
ENUM = {"id": "ENUM",
        "type_info": {"type": "ENUM_TYPE_INFO", "values_count": 2, "values": ["x", "y"]}}


def value(content, type=None):
    typed = {} if type is None else {"type": type}
    return typed | {"is_null": False, "value": content}


def nested(type, *children):
    return value({"children": list(children)}, type)


def collection(types, columns, names=()):
    return {"type": "COLUMN_DATA", "alias": "c", "expected_names": list(names),
            "collection": {"types": types, "values": columns}}


ONE = value(1)
NUMBER = value(1, INTEGER)
TEXT = value("s", {"id": "VARCHAR"})
COLUMN = {"class": "COLUMN_REF", "type": "COLUMN_REF", "column_names": ["a"]}

SAMPLE = ("SELECT * FROM t USING SAMPLE 3 ROWS", "sample.sample_size")
TABLE = ("SELECT * FROM t", "from_table")
OPERATOR = "SELECT a + 1"
LITERAL = ("SELECT 1", "select_list[0].literal")
PIVOT = "SELECT * FROM (SELECT 1 AS a, 2 AS b) PIVOT (sum(a) FOR b IN (1, 2))"
UNPIVOT = "SELECT * FROM t UNPIVOT (v FOR n IN (a, b))"
PIVOTS = "from_table.pivots[0]"
SHOWN = "from_table.subquery.node.from_table.query"

STRUCT_COUNT = r"A value of type STRUCT\(a INTEGER\) can't have {} children"
ARRAY_COUNT = r"A value of type INTEGER\[2\] can't have {} children"
MISFIT = "The values of a collection don't fit its types"
NO_PIVOT = "PIVOT can't have these columns to pivot"
NO_UNPIVOT = "UNPIVOT can't have these columns to pivot"

WRONG = [
    (*SAMPLE, ONE, "Required part 'type' is missing"),
    (*SAMPLE, nested(STRUCT), STRUCT_COUNT.format(0)),
    (*SAMPLE, nested(STRUCT, ONE, ONE), STRUCT_COUNT.format(2)),
    (*SAMPLE, nested(ARRAY, ONE), ARRAY_COUNT.format(1)),
    (*SAMPLE, nested(ARRAY, ONE, ONE, ONE), ARRAY_COUNT.format(3)),
    (*SAMPLE, nested(LIST, ONE, TEXT), r"A child of type VARCHAR can't be in a INTEGER\[\]"),
    (*SAMPLE, value(2, ENUM), "An enum of 2 values has no value 2"),
    (*SAMPLE, value(1, {"id": "VARIANT", "type_info": FIELDS}),
     "VARIANT can't have other fields"),
    (*TABLE, collection([INTEGER], [[NUMBER], [NUMBER]]), MISFIT),
    (*TABLE, collection([INTEGER, INTEGER], [[NUMBER], []]), MISFIT),
    (*TABLE, collection([INTEGER], [[TEXT]]), MISFIT),
    (*TABLE, collection([INTEGER], [[NUMBER]], ["a", "b"]),
     "A collection has more names than columns"),
    (OPERATOR, "select_list[0].distinct", True, r"Operator \+ can't have DISTINCT"),
    (OPERATOR, "select_list[0].arguments", [], r"Operator \+ can't have 0 operands"),
    (*LITERAL, {"kind": "INTEGER", "text": "1x"}, "Could not convert string '1x' to Bignum"),
    (*LITERAL, {"kind": "NUMERIC", "text": "x"}, "'x' can't be a literal of kind NUMERIC"),
    (*LITERAL, {"kind": "BOOLEAN", "text": "TRUE"}, "'TRUE' can't be a literal of kind BOOLEAN"),
    (*LITERAL, {"kind": "BOOLEAN"}, "'' can't be a literal of kind BOOLEAN"),
    (*LITERAL, {"kind": "POINTER", "text": "1"}, "'1' can't be a literal of kind POINTER"),
    (*LITERAL, {"kind": "INVALID", "text": "1"}, "'1' can't be a literal of kind INVALID"),
    (PIVOT, f"{PIVOTS}.pivot_expressions", [], NO_PIVOT),
    (PIVOT, f"{PIVOTS}.unpivot_names", ["n"], NO_PIVOT),
    (PIVOT, f"{PIVOTS}.entries[0]", {"values": []}, NO_PIVOT),
    (PIVOT, f"{PIVOTS}.entries[0]", {"values": [NUMBER], "star_expr": COLUMN}, NO_PIVOT),
    (PIVOT, "from_table.aggregates", [], NO_UNPIVOT),
    (UNPIVOT, f"{PIVOTS}.pivot_expressions", [COLUMN], NO_UNPIVOT),
    (UNPIVOT, f"{PIVOTS}.unpivot_names", ["n", "m"], NO_UNPIVOT),
    (UNPIVOT, f"{PIVOTS}.entries[0]", {"values": [NUMBER]}, NO_UNPIVOT),
    (UNPIVOT, "from_table.groups", ["g"], NO_UNPIVOT),
    ("SELECT * FROM (DESCRIBE SELECT 1)", SHOWN, None, "Required part 'query' is missing"),
    ("SELECT * FROM (SUMMARIZE SELECT 1)", SHOWN, None, "Required part 'query' is missing"),
]

RIGHT = [
    (*SAMPLE, nested(STRUCT, ONE), "SELECT * FROM t USING SAMPLE {'a': 1} (Reservoir)"),
    (*SAMPLE, nested(ARRAY, ONE, ONE), "SELECT * FROM t USING SAMPLE [1, 1] (Reservoir)"),
    (*SAMPLE, nested(LIST, ONE, NUMBER), "SELECT * FROM t USING SAMPLE [1, 1] (Reservoir)"),
    (*SAMPLE, value(1, ENUM), "SELECT * FROM t USING SAMPLE y (Reservoir)"),
    (*LITERAL, {"kind": "BOOLEAN", "text": "false"}, "SELECT false"),
    (*LITERAL, {"kind": "BOOLEAN", "text": "true"}, "SELECT true"),
]


def changed(sql, path, part):
    return (f"json_set(json_serialize_sql('{lit(sql)}'), '$.statements[0].node.{path}', "
            f"'{lit(json.dumps(part))}')")


t = Test("json_deserialize_sql refuses a statement with a part that doesn't fit the rest of it, "
         "and says what is wrong.")
for sql, path, part, message in WRONG:
    t.error(f"SELECT json_deserialize_sql({changed(sql, path, part)})", message)
for sql, path, part, text in RIGHT:
    t.expect(f"SELECT json_deserialize_sql({changed(sql, path, part)}) AS sql", ["sql"], [[text]])
t.write()
