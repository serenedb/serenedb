"""Every function that pg_serenedb lets SereneDB compute returns what PostgreSQL returns, value by value."""

from __future__ import annotations

import itertools
import math
import re
import subprocess
from pathlib import Path
from typing import Iterator

import psycopg
import pytest
from pg_serenedb_harness import PG_CONFIG, ROOT, Rows, Servers, Session

NUMERIC = "numeric(12,3)"
VALUES = {
    "boolean": ("true", "false"),
    "smallint": ("0", "1", "-1", "7", "-7", "100", "32767", "-32768"),
    "integer": ("0", "1", "-1", "2", "7", "-7", "1000", "2147483647", "-2147483648"),
    "bigint": ("0", "1", "-1", "7", "-7", "1000000000000", "9223372036854775807", "-9223372036854775808"),
    "real": ("0", "1", "-1", "0.1", "2.5", "3.5", "-2.5", "1e10", "NaN", "Infinity", "-Infinity", "-0", "16777216",
             "1234567.9", "1e-5", "3.4028235e38", "1e-45"),
    "double precision": ("0", "1", "-1", "0.1", "2.5", "3.5", "-2.5", "1234567.891", "1e15", "NaN", "Infinity", "-Infinity",
                         "-0", "1e16", "123456789012345680", "1e-5", "1.7976931348623157e308", "5e-324"),
    NUMERIC: ("0", "1", "-1", "0.1", "2.5", "3.5", "-2.5", "0.005", "123456.789", "-99999.999", "10"),
    "text": ("", "a", "A", "abc", "ABC", "aBc dEf", " pad ", "Größe", "ÉCOLE élan", "a%b_c", "a,b,c", "10", "日本語",
             "🙂x", "a\\b", "ﬁ", "e\u0301a", "👨\u200d👩\u200d👧!", "🇩🇪🇫🇷", "a\r\nb", "\t x\u00a0", "ǅ İς"),
    "character varying": ("0", " 7 ", "-7", "1.5", "1e3", "NaN", "Infinity", "true", "01-02-03", "1/2/2026", "2026-02-28",
                          "2026-01-02 03:04:05.1234567+02", "12:30", "1 day -02:00", "0001:12:0001", "{}",
                          "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
    "date": ("2026-01-01", "2026-02-28", "2024-02-29", "2026-12-31", "1969-12-31", "0001-01-01", "1582-10-10",
             "10000-01-01"),
    "time without time zone": ("00:00", "12:34:56.789", "23:59:59.999999", "06:00", "24:00"),
    "timestamp without time zone": ("2026-01-01 00:00", "2026-03-29 02:30", "2024-02-29 23:59:59.999999",
                                    "1969-12-31 23:59:59.5", "2026-12-31 12:00", "1900-01-01", "1582-10-10 10:10", "2026-10-25 02:30",
                                    "12345-06-07 08:09:10"),
    "timestamp with time zone": ("2026-01-01 00:00+00", "2026-03-29 00:30+00", "2026-03-29 01:30+00",
                                 "2026-10-25 00:30+00", "2026-10-25 01:30+00", "2024-02-29 23:59:59.999999+00",
                                 "1969-12-31 23:59:59.5+00", "2026-07-27 00:30+00", "2026-03-31 12:00+00",
                                 "2026-03-28 01:30+00"),
    "interval": ("0", "1 day", "-1 day", "1 month", "1 year 2 months 3 days 04:05:06.789", "36 hours", "15 minutes",
                 "-1 year 2 months -3 days 04:05", "-0.000001 seconds", "1000000 hours", "1 month -30 days"),
    "uuid": ("00000000-0000-0000-0000-000000000000", "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
    "bytea": ("\\x", "\\x00", "\\x616263", "\\xdeadbeef"),
    "jsonb": ("null", "1", "1.50", '"x"', "true", "[]", "{}", '[1, 2, {"a": 3}]', '{"a": 1, "b": {"c": [1, null]}}'),
    "json": ("1", "1.50", '"x"', "[]", '[1, 2, {"a": 3}]', '{"a": 1, "b": {"c": [1, null, "z"]}}'),
    "integer[]": ("{}", "{1,2,3}", "{3,NULL,1}", "{7}"),
    "text[]": ("{}", "{a,b}", '{abc,NULL,"x y"}', "{a}"),
}
ALIASES = {"numeric": NUMERIC, "character varying": "text", "character": "text", "anyarray": "integer[]",
           "anynonarray": "integer", "anyelement": "integer", "anycompatiblearray": "integer[]",
           "anycompatible": "integer"}
UNITS = ("year", "quarter", "month", "week", "day", "hour", "minute", "second", "dow", "isodow", "doy", "isoyear",
         "epoch", "decade", "century", "milliseconds", "microseconds")
STEPS = ("0", "1 day", "-1 day", "90 days", "1 month", "-1 month", "11 months", "1 year", "2 hours", "-36 hours",
         "1 month 1 day", "-1 month -1 day", "1 day -2 hours", "1 year 2 months 3 days 04:05:06.789")
CONSTANTS = {
    **dict.fromkeys(("date_trunc", "date_part", "extract"), (0, UNITS)),
    **dict.fromkeys(("textlike", "textnlike", "texticlike", "texticnlike"),
                    (1, ("", "%", "a%", "%c", "_b_", "A%", "%a%", "a\\%b%", "%é%", "%ö%", "_", "日%"))),
    "to_char": (1, ("YYYY-MM-DD HH24:MI:SS", "Mon YYYY", "DD.MM.YY", "Day", "IYYY-IW", "Q", "HH12:MI AM", "999",
                    "FM999,999.00", "0000.0", "S999", "SPL9", "9PR", "RN", "9.99EEEE")),
    "timezone": (0, ("UTC", "Europe/Berlin", "America/New_York", "PST", "CET", "Etc/GMT+3", "GMT+3", "UTC-3")),
    **dict.fromkeys(("lpad", "rpad", "repeat", "left", "right", "substr", "substring", "round", "trunc"),
                    (1, ("-1", "0", "1", "2", "5"))),
    "split_part": (2, ("1", "2", "-1")),
    **dict.fromkeys(("timestamptz_pl_interval", "timestamptz_mi_interval"), (1, STEPS)),
    "interval_pl_timestamptz": (0, STEPS),
}
TARGETS = ("smallint", "integer", "bigint", "real", "double precision", NUMERIC, "boolean", "date", "time", "timestamp",
           "timestamptz", "interval", "uuid", "bytea", "json", "jsonb", "integer[]", "text[]", "text", "varchar(5)", "char(5)")
AGGREGATES = (
    "count(v)", "count(*)", "count(DISTINCT v)", "sum(v)", "min(v)", "max(v)", "avg(v)", "sum(v) FILTER (WHERE n > 3)",
    "sum(DISTINCT v)", "array_agg(v ORDER BY n)", "string_agg(v::text, ',' ORDER BY n)", "stddev(v)", "variance(v)",
    "percentile_cont(0.5) WITHIN GROUP (ORDER BY v)", "percentile_disc(0.5) WITHIN GROUP (ORDER BY v)",
    "bool_and(v)", "bool_or(v)", "bit_and(v)", "bit_or(v)",
)
WINDOWS = (
    "rank() OVER (ORDER BY v)", "dense_rank() OVER (ORDER BY v DESC)", "percent_rank() OVER (ORDER BY v)",
    "cume_dist() OVER (ORDER BY v)", "ntile(3) OVER (ORDER BY n)", "lag(v, 2) OVER (ORDER BY n)",
    "lead(v) OVER (ORDER BY n)", "first_value(v) OVER (ORDER BY n)", "nth_value(v, 2) OVER (ORDER BY n)",
    "sum(v) OVER (ORDER BY n ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)", "avg(v) OVER (PARTITION BY n % 2)",
    "count(v) OVER (ORDER BY v RANGE UNBOUNDED PRECEDING)",
)
NAMES = sorted(set(re.findall(r"^  F_(\w+)", (ROOT / "pg_serenedb" / "same_functions.h").read_text(), re.M)))
NOT_TRIED = {'"any"', "anyenum", "internal", "oid", "name"}


def _table(value_type: str) -> str:
    return "v_" + re.sub(r"\W+", "_", value_type.replace("[]", "_list")).strip("_")


def _tables() -> str:
    statements = []
    for value_type, values in VALUES.items():
        rows = ", ".join("({}, '{}')".format(n, value.replace("'", "''")) for n, value in enumerate(values, 1))
        statements.append(f"CREATE TABLE {_table(value_type)} (n int PRIMARY KEY, v {value_type}); "
                          f"INSERT INTO {_table(value_type)} VALUES {rows}, ({len(values) + 1}, NULL)")
    return "SET timezone = 'UTC'; " + "; ".join(statements)


@pytest.fixture(scope="module")
def servers(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Servers]:
    servers = Servers(tmp_path_factory.mktemp("pg_serenedb"))
    try:
        servers.start()
        servers.create("functions", _tables(), "FOR ALL TABLES")
        with servers.postgres("functions") as conn:
            conn.execute("""
                CREATE FUNCTION computable(query text, codes bigint[]) RETURNS bigint[] LANGUAGE plpgsql AS $$
                DECLARE result bigint[] := '{}'; code bigint;
                BEGIN
                  FOREACH code IN ARRAY codes LOOP
                    BEGIN
                      EXECUTE query USING code;
                      result := result || code;
                    EXCEPTION WHEN OTHERS THEN NULL;
                    END;
                  END LOOP;
                  RETURN result;
                END $$""")
        yield servers
    finally:
        servers.close()


@pytest.fixture(scope="module")
def oids() -> dict[str, int]:
    headers = Path(subprocess.check_output([PG_CONFIG, "--includedir-server"], text=True).strip())
    macros = re.findall(r"#define F_(\w+) (\d+)", (headers / "utils" / "fmgroids.h").read_text())
    return {name: int(oid) for name, oid in macros}


@pytest.fixture(scope="module", params=("Europe/Berlin", "UTC"))
def session(servers: Servers, request: pytest.FixtureRequest) -> Session:
    session = servers.session("functions")
    session.run(f"SET timezone = '{request.param}'")
    session.run("SET statement_timeout = '10s'")
    return session


def _alike(one: bytes | None, other: bytes | None) -> bool:
    if one == other:
        return True
    try:
        return one is not None and other is not None and math.isclose(float(one), float(other), rel_tol=1e-13)
    except ValueError:
        return False


def _compare(session: Session, sql: str) -> str:
    where = session.where(sql)
    got, want = (sorted(rows, key=lambda row: repr(row[:-1])) for rows in (session.run(sql), session.in_postgres(sql)))
    different = [pair for pair in zip(got, want) if not all(map(_alike, *pair))]
    assert len(got) == len(want) and not different, f"{sql}\n(SereneDB, PostgreSQL): {different[:5]}"
    return where


def _query(expression: str, types: list[str], one: bool = False) -> str:
    names = [f"t{i}" for i in range(len(types))]
    number = " + ".join(f"{name}.n * {100 ** i}::bigint" for i, name in enumerate(names))
    rows = ", ".join(f"{_table(value_type)} {name}" for value_type, name in zip(types, names))
    keys = " AND ".join(f"{name}.n = $1 / {100 ** i} % 100" for i, name in enumerate(names))
    return f"SELECT {number}, {expression} FROM {rows}" + (f" WHERE {keys}" if one else "")


def _compare_rows(session: Session, query: str, number: str, codes: list[str]) -> str:
    where = _compare(session, f"{query} WHERE {number} = ANY ('{{{','.join(codes)}}}')")
    if where.startswith("Postgres (") and len(codes) > 1:
        for half in (codes[:len(codes) // 2], codes[len(codes) // 2:]):
            _compare_rows(session, query, number, half)
    return where


def _check(session: Session, expression: str, types: list[str]) -> str:
    query = _query(expression, types)
    try:
        where = _compare(session, query)
        if not where.startswith("Postgres ("):
            return where
    except psycopg.Error:
        pass
    number, tables = _query("1", types).removeprefix("SELECT ").split(", 1 FROM")
    session.run("SET pg_serenedb.enabled = off")
    codes = session.run("SELECT computable({}, ARRAY(SELECT {} FROM {}))".format(
        psycopg.sql.quote(_query(expression, types, one=True)), number, tables))
    session.run("RESET pg_serenedb.enabled")
    return _compare_rows(session, query, number, (codes[0][0] or b"{}").decode().strip("{}").split(","))


@pytest.mark.parametrize("name", NAMES)
def test_a_function(session: Session, oids: dict[str, int], name: str) -> None:
    if name not in oids:
        pytest.skip("this PostgreSQL has no such function")
    ((function, plain, arguments, operator, cast),) = session.run(f"""
        SELECT proname, prokind = 'f' AND NOT proretset,
               array_to_string(ARRAY(SELECT format_type(o, NULL) FROM unnest(proargtypes::oid[]) o), '|'),
               (SELECT oprname FROM pg_operator WHERE oprcode = p.oid ORDER BY oid LIMIT 1),
               (SELECT format_type(casttarget, NULL) FROM pg_cast
                WHERE castfunc = p.oid AND castsource <> casttarget ORDER BY oid LIMIT 1)
        FROM pg_proc p WHERE oid = {oids[name]}""")
    types = [ALIASES.get(name, name) for name in (arguments or b"").decode().split("|") if name]
    if plain != b"t" or not types or NOT_TRIED & set(types):
        return
    assert set(types) <= set(VALUES), types
    values = [f"t{i}.v" for i in range(len(types))]
    if operator:
        expression = "{} {o} {}" if len(types) == 2 else "{o} {}"
    elif cast and len(types) == 1:
        expression = "{}::" + cast.decode()
    else:
        expression = f'"{function.decode()}"({", ".join(["{}"] * len(types))})'
    place, constants = CONSTANTS.get(function.decode(), (0, ()))
    for constant in constants if len(types) > place else ():
        given = list(values)
        rest = [value_type for i, value_type in enumerate(types) if i != place]
        literal = "'{}'::{}".format(constant.replace("'", "''"), types[place])
        given[place] = literal
        for i in range(place + 1, len(types)):
            given[i] = f"t{i - 1}.v"
        if "integer" in rest[1:]:
            given[-1], rest = "3", rest[:-1]
        if rest[1:] and function in (b"date_trunc",):
            given[-1], rest = "'Asia/Tokyo'", rest[:-1]
        _check(session, expression.format(*given, o=(operator or b"").decode()), rest)
    if not constants or len(types) <= place:
        _check(session, expression.format(*values, o=(operator or b"").decode()), types)


@pytest.mark.parametrize("value_type", ("smallint", "integer", "bigint", "double precision", NUMERIC, "text", "date",
                                        "timestamp with time zone", "interval", "boolean"))
def test_aggregates_and_window_functions(session: Session, value_type: str) -> None:
    ran = 0
    for expression in AGGREGATES + WINDOWS:
        number = "n, " if "OVER" in expression else ""
        rows = f"{_table(value_type)} WHERE n < 6 OR v IS NULL"
        try:
            ran += _compare(session, f"SELECT {number}{expression} FROM {rows}") == "SereneDB"
        except psycopg.errors.UndefinedFunction:
            continue
    assert ran > 5


@pytest.mark.parametrize("value_type", VALUES)
def test_casts(session: Session, value_type: str) -> None:
    for target in TARGETS:
        try:
            session.run(f"SELECT NULL::{value_type}::{target}")
        except psycopg.errors.CannotCoerce:
            continue
        cast = f"t0.v::{target}"
        _check(session, f"md5({cast}::text)" if "char" in target or target == "text" else cast, [value_type])


def test_expressions(session: Session) -> None:
    ran = 0
    for expression, types in itertools.chain(
        itertools.product(("t0.v::numeric(12,2)", "t0.v / 3", "t0.v % 7", "abs(t0.v % 100)", "t0.v IN (1, 2, 7)",
                           "t0.v = ANY (ARRAY[1, 7])", "t0.v BETWEEN 1 AND 100", "coalesce(t0.v, 5)",
                           "nullif(t0.v, 1)", "CASE WHEN t0.v > 1 THEN 'big' WHEN t0.v IS NULL THEN 'none' END",
                           "greatest(t0.v, 3)", "t0.v IS DISTINCT FROM 1", "t0.v::text"),
                          (["integer"], ["bigint"], ["smallint"])),
        itertools.product(("t0.v || '-' || t0.n", "t0.v LIKE 'a%'", "t0.v IN ('a', 'abc')", "concat(t0.v, '/', t0.n)",
                           "upper(t0.v)", "t0.v ~ '^a'", "t0.v SIMILAR TO '(a|b)%'", "length(t0.v)", "t0.v > 'b'",
                           "left(t0.v, 2)", "coalesce(nullif(t0.v, ''), 'empty')"), (["text"],)),
        itertools.product(("t0.v + interval '1 month'", "t0.v - interval '1 day'", "t0.v >= '2026-01-01'",
                           "t0.v::text", "to_char(t0.v, 'YYYY-MM')", "t0.v::timestamp", "extract(epoch FROM t0.v)"),
                          (["date"], ["timestamp without time zone"], ["timestamp with time zone"])),
        itertools.product(("t0.v ->> 'a'", "t0.v -> 'b' ->> 'c'", "t0.v #>> '{b,c}'", "t0.v ? 'a'",
                           "t0.v @> '{\"a\": 1}'", "jsonb_typeof(t0.v)"), (["jsonb"],)),
    ):
        ran += _check(session, expression, types) == "SereneDB"
    assert ran > 40
