from sqllogic_gen import Test, lit

NUMBERS = {
    "TINYINT": ["-128", "-1", "3", "127"],
    "INTEGER": ["-2147483648", "-1", "3", "16777217"],
    "BIGINT": ["-9223372036854775808", "3", "255", "9007199254740993"],
    "HUGEINT": ["-170141183460469231731687303715884105728", "-1", "3", "18446744073709551616"],
    "UTINYINT": ["0", "3", "127", "255"],
    "UBIGINT": ["3", "128", "9007199254740993", "18446744073709551615"],
    "UHUGEINT": ["3", "255", "340282366920938463463374607431768211455"],
    "DECIMAL(4, 1)": ["-1.5", "0.4", "2.5", "3.0"],
    "DECIMAL(18, 3)": ["-1.499", "2.500", "2.501", "3.000"],
    "FLOAT": ["-1.5", "0.1", "3", "16777216"],
    "DOUBLE": ["-1.5", "0.1", "3", "9007199254740992"],
}

DATES = {
    "DATE": ["1969-12-31", "2024-10-27", "5000-01-01", "infinity"],
    "TIMESTAMP_S": ["1969-12-31 23:59:59", "2024-10-27 00:00:00", "5000-01-01 00:00:00", "infinity"],
    "TIMESTAMP_MS": ["1969-12-31 23:59:59.999", "2024-10-27 00:00:00", "2024-10-27 02:30:00.5", "infinity"],
    "TIMESTAMP": ["1969-12-31 23:59:59.999999", "2024-10-27 02:30:00.000001", "5000-01-01 00:00:00", "infinity"],
    "TIMESTAMP_NS": ["1969-12-31 23:59:59.999999999", "2024-10-27 00:00:00", "2024-10-27 02:30:00.000001499"],
    "TIMESTAMPTZ": ["2024-10-26 22:00:00+00", "2024-10-27 00:30:00+00", "2024-10-27 01:30:00+00", "infinity"],
    "TIMESTAMPTZ_NS": ["2024-10-26 21:59:59.999999999+00", "2024-10-27 00:30:00+00", "2024-10-27 01:30:00+00"],
}

TIMES = {
    "TIME": ["00:00:00", "02:00:00", "12:00:00.000001", "24:00:00"],
    "TIME_NS": ["00:00:00", "12:00:00.0000002", "12:00:00.0000008", "23:59:59.9999999"],
    "TIMETZ": ["00:00:00+00", "12:00:00+01", "11:00:00+00", "12:00:00+05"],
}

INTERVALS = {"INTERVAL": ["2 hours", "1 day 02:00:00", "23:00:00", "26 hours", "2 days"]}

BIG = {"BIGNUM": ["-1", "3", "340282366920938463463374607431768211456"]}

ENUMS = {"foc_mood": ["sad", "happy"], "foc_feeling": ["happy", "ok", "sad"]}

TEXTS = {"VARCHAR": ["-1", "10", "3", "happy", "2024-10-27"]}


def pairs(sources, targets):
    return [(source, target, sources[source], targets[target])
            for source in sources for target in targets if source != target]


INTEGERS = {name: NUMBERS[name] for name in list(NUMBERS)[:7]}

PAIRS = (pairs(NUMBERS, NUMBERS) + pairs(INTEGERS, BIG) + pairs(DATES, DATES) + pairs(DATES, TIMES) +
         pairs(TIMES, TIMES) + pairs(INTERVALS, {"TIME": TIMES["TIME"]}) + pairs({"TIME": TIMES["TIME"]}, INTERVALS) +
         pairs(ENUMS, ENUMS) + pairs(ENUMS, TEXTS) + pairs({**INTEGERS, "DATE": DATES["DATE"]}, TEXTS))


def filters(target, constants):
    values = [f"'{lit(constant)}'::{target}" for constant in constants]
    return ([f"{operator} {value}" for value in values for operator in ("=", "<", "<=", ">", ">=")] +
            [f"IN ({values[0]}, {values[1]})"])


def check(target, condition):
    rows = [f"(SELECT list(id ORDER BY id) FROM {table} WHERE {value} {condition})"
            for table, value in (("foc_fits", f"x::{target}"), ("foc_rows", f"TRY_CAST(x AS {target})"),
                                 ("foc_rows", "y"))]
    return f"('{lit(condition)}', {', '.join(rows)})"


t = Test("A filter on a cast finds the rows whose cast value passes it, whatever the two types are: the "
         "optimizer may compare the stored value instead only where that is the same. foc_fits holds the rows "
         "that the cast accepts.")
for part in t.parts(PAIRS, 40):
    t.statement("SET TimeZone = 'Europe/Berlin'")
    for name, members in ENUMS.items():
        t.statement(f"CREATE TYPE {name} AS ENUM ({', '.join(repr(member) for member in members)})")
    for source, target, values, constants in part:
        rows = ", ".join(f"({i}, '{lit(value)}'::{source})" for i, value in enumerate(values))
        t.statement(f"CREATE OR REPLACE TABLE foc_rows AS SELECT id, x, TRY_CAST(x AS {target}) AS y "
                    f"FROM (VALUES {rows}) v(id, x)")
        t.statement("CREATE OR REPLACE TABLE foc_fits AS SELECT id, x FROM foc_rows WHERE y IS NOT NULL")
        checks = ",\n    ".join(check(target, condition) for condition in filters(target, constants))
        columns = ["filter", "on_cast", "on_try_cast", "on_value"]
        t.expect(f"SELECT * FROM (VALUES\n    {checks}) c({', '.join(columns)})\n"
                 "WHERE on_cast IS DISTINCT FROM on_value OR on_try_cast IS DISTINCT FROM on_value",
                 columns, [])
    t.statement("DROP TABLE foc_rows")
    t.statement("DROP TABLE foc_fits")
    for name in ENUMS:
        t.statement(f"DROP TYPE {name}")
t.write()
