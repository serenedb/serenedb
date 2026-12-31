from sqllogic_gen import Test

GOALS = ("default", "compact")

TYPES = {
    "BOOLEAN": "{n} % 2 = 0",
    "TINYINT": "({n} % 200 - 100)::TINYINT",
    "SMALLINT": "({n} % 60000 - 30000)::SMALLINT",
    "INTEGER": "({n} % 4000000000 - 2000000000)::INTEGER",
    "BIGINT": "{n}",
    "HUGEINT": "{n}::HUGEINT * 100000000003 - 5",
    "UTINYINT": "({n} % 256)::UTINYINT",
    "USMALLINT": "({n} % 65536)::USMALLINT",
    "UINTEGER": "({n} % 4294967296)::UINTEGER",
    "UBIGINT": "{n}::UBIGINT",
    "UHUGEINT": "{n}::UHUGEINT * 100000000003",
    "BIGNUM": "({n}::HUGEINT * 1000000007)::BIGNUM",
    "REAL": "({n} % 100000 / 7.0)::REAL",
    "DOUBLE": "sqrt({n}::DOUBLE)",
    "DOUBLE of prices": "{n} % 1000000 / 100.0::DOUBLE",
    "DECIMAL(4,1)": "({n} % 9000 / 10.0)::DECIMAL(4,1)",
    "DECIMAL(9,2)": "({n} % 1000000 / 100.0)::DECIMAL(9,2)",
    "DECIMAL(18,3)": "({n} % 1000000000)::DECIMAL(18,3)",
    "DECIMAL(38,6)": "({n}::HUGEINT * 1000003)::DECIMAL(38,6)",
    "DATE": "DATE '1990-01-01' + ({n} % 20000)::INTEGER",
    "TIME": "TIME '00:00:00' + to_seconds(({n} % 86400)::BIGINT)",
    "TIMETZ": "(TIME '00:00:00' + to_seconds(({n} % 86400)::BIGINT))::TIMETZ",
    "TIMESTAMP": "TIMESTAMP '2020-01-01' + to_microseconds(({n} % 100000000000000)::BIGINT)",
    "TIMESTAMP of days": "TIMESTAMP '2020-01-01' + to_days(({n} % 9000)::INTEGER)",
    "TIMESTAMPTZ": "TIMESTAMPTZ '2020-01-01 00:00:00+00' + to_seconds(({n} % 100000000)::BIGINT)",
    "TIMESTAMP_S": "(TIMESTAMP '2020-01-01' + to_seconds(({n} % 100000000)::BIGINT))::TIMESTAMP_S",
    "TIMESTAMP_MS": "(TIMESTAMP '2020-01-01' + to_seconds(({n} % 100000000)::BIGINT))::TIMESTAMP_MS",
    "TIMESTAMP_NS": "(TIMESTAMP '2020-01-01' + to_seconds(({n} % 100000000)::BIGINT))::TIMESTAMP_NS",
    "INTERVAL": "to_seconds(({n} % 1000000)::BIGINT) + to_months(({n} % 30)::INTEGER)",
    "UUID": "md5(({n})::TEXT)::UUID",
    "TEXT": "'value ' || {n}",
    "TEXT of one shape": "md5(({n})::TEXT)",
    "TEXT of any length": "repeat('ab é ', ({n} % 40)::INTEGER) || {n} % 1000",
    "TEXT of long values": "repeat(md5(({n})::TEXT) || ' ', 200)",
    "BYTEA": "('\\x' || md5(({n})::TEXT))::BYTEA",
    "BIT": "({n} % 100000)::INTEGER::BIT",
    "JSON": "('{{\"id\": ' || {n} || ', \"name\": \"user ' || {n} % 1000 || '\", \"tags\": [' || {n} % 7 || ', null]}}')::JSON",
    "ct_mood": "(['sad', 'ok', 'glad'])[1 + ({n} % 3)::INTEGER]::ct_mood",
    "BIGINT[]": "range(({n} % 6)::BIGINT) || [{n}, NULL]",
    "TEXT[]": "['tag ' || {n} % 100, NULL, '', 'u' || {n}]",
    "INTEGER[][]": "[[({n} % 100)::INTEGER, 1], [], NULL, [({n} % 7)::INTEGER]]",
    "INTEGER[3]": "[({n} % 1000)::INTEGER, NULL, 7]::INTEGER[3]",
    "REAL[4]": "[{n} % 100 / 3.0, 0.5, {n} % 10, -1]::REAL[4]",
    "STRUCT(a BIGINT, b TEXT, c DATE)": "{{'a': {n}, 'b': 'name ' || {n} % 100, 'c': NULL::DATE}}",
    "STRUCT(a BIGINT, b TEXT)[]": "[{{'a': {n}, 'b': 'w' || {n} % 50}}, {{'a': NULL, 'b': NULL}}, NULL]",
    "STRUCT(a STRUCT(b BIGINT[]))": "{{'a': {{'b': [{n}, {n} % 3]}}}}",
    "MAP(TEXT, BIGINT)": "MAP {{'key ' || {n} % 5: {n}, 'other': NULL}}",
    "MAP(TEXT, TEXT[])": "MAP {{'host': ['h' || {n} % 9], 'path': ['/a/' || {n}, NULL]}}",
    "TUPLE(BIGINT, TEXT)": "row({n}, 'field ' || {n} % 100)",
    "UNION(num BIGINT, str TEXT)": "CASE WHEN {n} % 3 = 0 THEN union_value(str := 's' || {n})::UNION(num BIGINT, str TEXT) "
                                   "ELSE union_value(num := {n})::UNION(num BIGINT, str TEXT) END",
    "VARIANT": "{{'id': {n}, 'name': 'user ' || {n} % 1000, 'list': [{n} % 10, 2]}}::VARIANT",
    "VARIANT of mixed types": "CASE {n} % 4 WHEN 0 THEN ({n})::VARIANT WHEN 1 THEN ('text ' || {n})::VARIANT "
                              "WHEN 2 THEN [{n}, 1]::VARIANT ELSE {{'k': {n}}}::VARIANT END",
    "GEOMETRY": "ST_Point({n} % 180, {n} % 90)",
}

RANDOM = "(hash(i::BIGINT * 31 + 7) >> 1)::BIGINT"

COLUMNS = {
    "any": ("CASE WHEN i % 7 = 3 THEN NULL ELSE {v} END", RANDOM),
    "twin": ("CASE WHEN i % 7 = 3 THEN NULL ELSE {v} END", RANDOM),
    "rising": ("{v}", "(i::BIGINT * 1000)"),
    "few": ("{v}", f"({RANDOM} % 5)"),
    "runs": ("CASE WHEN i BETWEEN 1500 AND 2700 THEN NULL ELSE {v} END", "(i::BIGINT // 700)"),
    "same": ("{v}", "42::BIGINT"),
    "sparse": ("CASE WHEN i % 100 = 5 THEN {v} END", RANDOM),
}

OTHER = "(hash(i::BIGINT * 17 + 3) >> 1)::BIGINT"

FIRST, SECOND, THIRD = 6000, 9000, 10000
CHANGED = "i % 10 = 4"
CLEARED = "i % 1000 = 999"
DELETED = "i % 11 = 3"


def sql_type(name):
    return name.split(" of ")[0]


def value(name, n):
    return TYPES[name].format(n=n)


def column(name, kind):
    form, n = COLUMNS[kind]
    return form.format(v=f"({value(name, n)})")


def changed(name, kind):
    return (f"CASE WHEN i < {FIRST} AND {CLEARED} THEN NULL WHEN i < {FIRST} AND {CHANGED} THEN ({value(name, OTHER)}) "
            f"ELSE ({column(name, kind)}) END")


def check(t, name, rows, of):
    t.expect("SELECT count(*) AS rows, "
             + ", ".join(f"count(*) FILTER (WHERE \"{kind}\" IS DISTINCT FROM ({of(name, kind)})) AS \"{kind}\"" for kind in COLUMNS)
             + " FROM ct", ["rows", *COLUMNS], [[rows] + [0] * len(COLUMNS)])


def alive(rows):
    return rows - sum(i % 11 == 3 for i in range(FIRST))


def insert(t, name, first, last):
    t.statement(f"INSERT INTO ct SELECT i, {', '.join(column(name, kind) for kind in COLUMNS)} FROM range({first}, {last}) r(i)")


t = Test("Every type comes back as it was written, whatever goal its table has: after an insert, updates, deletes, a "
         "change of the goal and a merge of parts that were written for both, and equal to a twin column beside it.")
t.statement("SET client_min_messages = error")
t.statement("CREATE TYPE ct_mood AS ENUM ('sad', 'ok', 'glad')")
for names in t.parts(list(TYPES), 9):
    for name in names:
        for goal in GOALS:
            t.section(f"{name}, {goal}.")
            other = GOALS[1 - GOALS.index(goal)]
            t.statement("CREATE TABLE ct (i INTEGER PRIMARY KEY, "
                        + ", ".join(f"\"{kind}\" {sql_type(name)}" for kind in COLUMNS)
                        + f") WITH (compression = '{goal}', compaction_interval = 0)")
            insert(t, name, 0, FIRST)
            check(t, name, FIRST, column)
            t.statement("VACUUM (FLUSH_TABLE) ct")
            check(t, name, FIRST, column)
            t.expect("SELECT count(*) AS differ FROM ct WHERE \"any\" IS DISTINCT FROM twin", ["differ"], [[0]])
            t.statement(f"UPDATE ct SET " + ", ".join(f"\"{kind}\" = {value(name, OTHER)}" for kind in COLUMNS) + f" WHERE {CHANGED}")
            t.statement(f"UPDATE ct SET " + ", ".join(f"\"{kind}\" = NULL" for kind in COLUMNS) + f" WHERE {CLEARED}")
            t.statement(f"DELETE FROM ct WHERE {DELETED}")
            check(t, name, alive(FIRST), changed)
            t.statement(f"ALTER TABLE ct SET (compression = '{other}')")
            insert(t, name, FIRST, SECOND)
            t.statement("VACUUM (FLUSH_TABLE) ct")
            insert(t, name, SECOND, THIRD)
            check(t, name, alive(THIRD), changed)
            t.statement("VACUUM (COMPACT_TABLE) ct")
            check(t, name, alive(THIRD), changed)
            t.expect("SELECT i, " + ", ".join(f"\"{kind}\" IS NOT DISTINCT FROM ({changed(name, kind)}) AS \"{kind}\"" for kind in COLUMNS)
                     + " FROM ct WHERE i IN (0, 4, 999, 2047, 5999, 6004, 9999) ORDER BY i",
                     ["i", *COLUMNS], [[i] + ["t"] * len(COLUMNS) for i in (0, 4, 999, 2047, 5999, 6004, 9999)])
            t.statement("DROP TABLE ct")
t.write()
