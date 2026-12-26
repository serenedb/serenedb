from sqllogic_gen import Test, lit

TEXTS = ["", "NULL", "null", " ", " a", "a ", '"', '""', "'", "''", "\\", "\\\\", "a\\", "\\a", "a\\b", "a,b", ",", "{", "}", "{}",
         "[a]", "(", ")", "(a,b)", "a=b", ":", "\n", "\r\n", "\t", "\\N", "\\.", "\\\"", "\\'", "\\,", "{a\\}", "日本語", ";", "it's", "'a'"]

BYTES = ["", "5c", "5c5c", "6162", "0a0d", "2c7b7d22", "00ff"]

TYPES = {
    "TEXT[]": ["[{x}, 'z']", "['z', {x}]", "[NULL, {x}]"],
    "TEXT[][]": ["[[{x}, 'z'], ['z', {x}]]", "[[NULL, {x}]]"],
    "TEXT[2]": ["[{x}, 'z']", "['z', {x}]", "[NULL, {x}]"],
    "TEXT[2][]": ["[[{x}, 'z'], ['z', {x}]]", "[[NULL, {x}]]"],
    "TEXT[][2]": ["[[{x}, 'z'], ['z', {x}]]", "[[NULL], [{x}]]"],
    "TEXT[2][2]": ["[[{x}, 'z'], ['z', {x}]]", "[[NULL, {x}], [{x}, NULL]]"],
    "STRUCT(a TEXT, b INT)": ["{{'a': {x}, 'b': 1}}"],
    "STRUCT(a TEXT, b INT)[]": ["[{{'a': {x}, 'b': 1}}, NULL]"],
    "STRUCT(a TEXT, b INT)[2]": ["[{{'a': {x}, 'b': 1}}, NULL]"],
    "STRUCT(a TEXT[2], b TEXT[])": ["{{'a': [{x}, NULL], 'b': [{x}]}}"],
    "MAP(TEXT, TEXT)": ["MAP {{{x}: {x}}}", "MAP {{'k': NULL, {x}: 'v'}}"],
    "MAP(TEXT, TEXT)[]": ["[MAP {{{x}: {x}}}]", "[MAP {{'k': {x}, 'l': NULL}}]"],
    "MAP(TEXT, TEXT)[2]": ["[MAP {{{x}: {x}}}, MAP {{'k': {x}}}]"],
    "MAP(TEXT, TEXT[2])": ["MAP {{{x}: [{x}, 'z']}}"],
    "MAP(TEXT, MAP(TEXT, TEXT))": ["MAP {{{x}: MAP {{{x}: {x}}}}}"],
}

NOT_RECTANGULAR = {
    "TEXT[][]": ["[[{x}], ['z', {x}]]", "[NULL, [{x}, NULL]]", "[[], [{x}]]"],
    "TEXT[2][]": ["[NULL, [{x}, NULL]]"],
    "TEXT[][2]": ["[[{x}], ['z', {x}]]", "[NULL, [{x}, NULL]]"],
    "TEXT[2][2]": ["[NULL, [{x}, NULL]]"],
    "MAP(TEXT, TEXT)[]": ["[MAP {{{x}: {x}}}, NULL]", "[MAP {{}}, MAP {{{x}: {x}}}]"],
    "MAP(TEXT, TEXT)[2]": ["[MAP {{{x}: {x}}}, NULL]"],
}

BYTE_TYPES = {
    "BYTEA[2]": ["[{x}, {x}]"],
    "BYTEA[2][]": ["[[{x}, {x}]]"],
    "MAP(TEXT, BYTEA)[]": ["[MAP {{'k': {x}}}]"],
}

SIZED = {
    "INET[2]": "['10.0.0.1', '::1/128']",
    "CIDR[1]": "['10.0.0.0/8']",
    "MACADDR[1]": "['08:00:2b:01:02:03']",
    "PG_LSN[1]": "['16/B374D848']",
    "MONEY[1]": "['12.34']",
    "BOX[2]": "['(3,4),(1,2)', '(7,8),(5,6)']",
    "PATH[1]": "['[(1,2),(3,4)]']",
    "INT4RANGE[2]": "['[1,5)', 'empty']",
    "INT4MULTIRANGE[1]": "['{[1,3), [5,7)}']",
    "INT2VECTOR[1]": "['3 4']",
    "REGTYPE[1]": "['int4']",
    "JSON[1]": "['{\"a\": 1}']",
    "INTERVAL[1]": "['1 day 2 hours']",
    "TIMESTAMP[2]": "['2024-01-02 03:04:05', 'infinity']",
}

t = Test("COPY FROM reads back what COPY TO wrote for arrays, fixed-size arrays, records and maps inside each "
         "other, with every text that the array and record syntax has to quote. The binary format has no NULL "
         "and no shorter array inside an array, so those rows go through text and csv only.")


def filled(sql_type, templates, values):
    return [f"{template.format(x=value)}::{sql_type}" for value in values for template in templates]


def round_trip(name, sql_type, rows, formats=("text", "csv", "binary")):
    rows = [*rows, "NULL"]
    t.statement(f"CREATE TABLE {name} (id INT, v {sql_type})")
    t.statement(f"INSERT INTO {name} VALUES\n    " + ",\n    ".join(f"({i}, {row})" for i, row in enumerate(rows)))
    for fmt in formats:
        path = f"${{__TEST_DIR__}}/{name}.{fmt}"
        t.statement(f"COPY {name} TO '{path}' (FORMAT {fmt})")
        t.statement(f"CREATE TABLE {name}_{fmt} (id INT, v {sql_type})")
        t.statement(f"COPY {name}_{fmt} FROM '{path}' (FORMAT {fmt})")
        t.expect(f"SELECT count(*) AS rows, count(*) FILTER (WHERE a.v IS DISTINCT FROM b.v) AS changed "
                 f"FROM {name} a JOIN {name}_{fmt} b USING (id)",
                 ["rows", "changed"], [[len(rows), 0]])
        t.statement(f"DROP TABLE {name}_{fmt}")
    t.statement(f"DROP TABLE {name}")


TEXT_VALUES = [f"'{lit(text)}'" for text in TEXTS]
BYTE_VALUES = [f"'\\x{data}'::BYTEA" for data in BYTES]

t.control("substitution on")
for k, (sql_type, templates) in enumerate(TYPES.items()):
    t.section(f"{sql_type}.")
    round_trip(f"cnr_t{k}", sql_type, filled(sql_type, templates, TEXT_VALUES))
    if sql_type in NOT_RECTANGULAR:
        round_trip(f"cnr_n{k}", sql_type, filled(sql_type, NOT_RECTANGULAR[sql_type], TEXT_VALUES), ("text", "csv"))
for k, (sql_type, templates) in enumerate(BYTE_TYPES.items()):
    t.section(f"{sql_type}.")
    round_trip(f"cnr_b{k}", sql_type, filled(sql_type, templates, BYTE_VALUES))
for k, (sql_type, value) in enumerate(SIZED.items()):
    t.section(f"{sql_type}.")
    round_trip(f"cnr_s{k}", sql_type, [f"{value}::{sql_type}"])
t.write()
