from collections.abc import Callable
from typing import NamedTuple

from sqllogic_gen import Test, lit

ROWS = 2500

NUMBERS = {
    "TINYINT": ("", ""),
    "SMALLINT": ("01", ""),
    "INTEGER": ("0123456", ""),
    "BIGINT": ("0123456789012345", ""),
    "HUGEINT": ("012345678901234567890123456789012345", ""),
    "DECIMAL(4,1)": ("7", ".3"),
    "DECIMAL(9,2)": ("01234", ".07"),
    "DECIMAL(18,3)": ("0123456789012", ".045"),
    "DECIMAL(38,10)": ("01234567890123456789012345", ".0000000089"),
    "REAL": ("", ".25"),
    "DOUBLE PRECISION": ("0123", ".0625"),
}

UNSIGNED = {
    "UTINYINT": ("", ""),
    "USMALLINT": ("01", ""),
    "UINTEGER": ("0123456", ""),
    "UBIGINT": ("01234567890123456", ""),
    "UHUGEINT": ("012345678901234567890123456789012345", ""),
}

TIMES = ["12:30:45", "00:00:00", "23:59:59.25"]
STAMPS = ["2024-01-15 12:30:45", "0044-03-15 00:00:00 BC", "infinity", "-infinity"]

OTHERS = {
    "BOOLEAN": ["t", "f"],
    "DATE": ["2024-01-15", "0044-03-15 BC", "-infinity"],
    "TIME": TIMES,
    "TIME_NS": TIMES,
    "TIMETZ": ["12:30:45+05:30", "01:01:01-08"],
    "TIMESTAMP": STAMPS,
    "TIMESTAMP_S": STAMPS,
    "TIMESTAMP_MS": STAMPS,
    "TIMESTAMP_NS": ["2024-01-15 12:30:45.123456789", "1960-01-11 00:00:00"],
    "TIMESTAMPTZ": ["2024-01-15 12:30:45+00", "0044-03-15 00:00:00+00 BC", "infinity"],
    "TIMESTAMPTZ_NS": ["2024-01-15 12:30:45.123456789+00", "1960-01-11 00:00:00+00"],
    "INTERVAL": ["1 day 02:03:04", "-1 mons", "-00:00:01"],
    "UUID": ["a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "00000000-0000-0000-0000-000000000001"],
}


class Framing(NamedTuple):
    options: str
    delimiter: str
    null: str
    sql: str
    text: Callable[[str], str]
    only_written: str = ""


def quoted_at(specials, options, delimiter, only_written=""):
    return Framing(options, delimiter, "", f"CASE WHEN {{x}} ~ '[{specials}]' THEN '\"' || {{x}} || '\"' ELSE {{x}} END",
                   lambda text: f'"{text}"' if any(special in text for special in specials) else text, only_written)


FRAMINGS = {
    "forced": Framing("FORMAT csv", ",", "", "'\"' || {x} || '\"'", lambda text: f'"{text}"', ", FORCE_QUOTE *"),
    "quote": Framing("FORMAT csv, QUOTE '1'", ",", "",
                     "CASE WHEN {x} LIKE '%1%' THEN '1' || replace({x}, '1', '11') || '1' ELSE {x} END",
                     lambda text: f"1{text.replace('1', '11')}1" if "1" in text else text),
    "delimiter": quoted_at("-", "FORMAT csv, DELIMITER '-'", "-"),
    "letter": quoted_at("t", "FORMAT csv, DELIMITER 't'", "t"),
    "long": quoted_at("-1;.", "FORMAT csv, DELIMITER '.1-;'", ".1-;"),
    "comment": quoted_at("0", "FORMAT csv", ",", ", COMMENT '0'"),
    "escaped": Framing("FORMAT text, DELIMITER '-'", "-", "\\N", "replace({x}, '-', '\\-')",
                       lambda text: text.replace("-", "\\-")),
}

NESTED = {
    "DATE": '{2024-01-15,"0044-03-15 BC"}',
    "TIMESTAMP": '{"2024-01-15 12:30:45",infinity}',
    "TIMESTAMP_S": '{"2024-01-15 12:30:45",-infinity}',
    "TIMESTAMP_MS": '{"2024-01-15 12:30:45.5"}',
    "TIMESTAMP_NS": '{"2024-01-15 12:30:45.123456789",NULL}',
    "TIMESTAMPTZ": '{"2024-01-15 12:30:45+00"}',
    "TIMESTAMPTZ_NS": '{"2024-01-15 12:30:45.123456789+00"}',
    "INTERVAL": '{"1 day 02:03:04",-00:00:01}',
}

t = Test("COPY writes every value type inside the quotes and escapes that its options ask for, and reads it back. "
         "Numbers come in batches of equal and of different lengths, with and without negative ones.")


def expect_same(rows, others):
    t.expect(f"SELECT count(*) AS differing FROM ({rows} EXCEPT ALL {others}) d", ["differing"], [[0]])


def round_trips(name, rows, check_lines):
    copied = f"statement count {rows}"
    for label, framing in FRAMINGS.items():
        path = f"${{__TEST_DIR__}}/{name}_{label}"
        t.statement(f"COPY {name} TO '{path}' ({framing.options}{framing.only_written})", copied)
        t.statement(f"COPY cfv_lines FROM '{path}' (FORMAT csv, DELIMITER E'\\x01', QUOTE E'\\x02')", copied)
        check_lines(framing)
        t.statement("TRUNCATE cfv_lines")
        t.statement(f"CREATE TABLE cfv_back AS FROM {name} LIMIT 0")
        t.statement(f"COPY cfv_back FROM '{path}' ({framing.options})", copied)
        expect_same(f"FROM {name}", "FROM cfv_back")
        t.statement("DROP TABLE cfv_back")
    t.statement(f"DROP TABLE {name}")


def number_columns(sql_type, tail, fraction, signs):
    same = f"(10 + i % 90) || '{tail}{fraction}'"
    mixed = f"CASE i % 3 WHEN 0 THEN NULL WHEN 1 THEN i % 10 || '{fraction}' ELSE {same} END"
    for suffix, sign in signs.items():
        yield f"same{suffix}", f"({sign}{same})::{sql_type}"
        yield f"mixed{suffix}", f"({sign}({mixed}))::{sql_type}"


def numbers(types, signs):
    for sql_type, (tail, fraction) in types.items():
        t.section(f"{sql_type}.")
        columns = dict(number_columns(sql_type, tail, fraction, signs))
        values = ", ".join(f"{value} AS {name}" for name, value in columns.items())
        t.statement(f"CREATE TABLE cfv_numbers AS SELECT {values} FROM generate_series(1, {ROWS}) AS i")

        def check_lines(framing):
            fields = ", ".join(f"coalesce({framing.sql.format(x=f'{name}::TEXT')}, '{framing.null}')" for name in columns)
            expect_same("FROM cfv_lines", f"SELECT concat_ws('{framing.delimiter}', {fields}) FROM cfv_numbers")

        round_trips("cfv_numbers", ROWS, check_lines)


def others():
    for sql_type, texts in OTHERS.items():
        t.section(f"{sql_type}.")
        t.table("cfv_values", f"id INT, x {sql_type}")
        t.insert("cfv_values", [f"({i}, '{lit(text)}')" for i, text in enumerate(texts)] + [f"({len(texts)}, NULL)"])
        rows = [*texts, None]

        def check_lines(framing):
            lines = [framing.delimiter.join([framing.text(str(i)), framing.null if text is None else framing.text(text)])
                     for i, text in enumerate(rows)]
            t.expect("SELECT l FROM cfv_lines ORDER BY l", ["l"], [[line.replace("\\", "\\\\")] for line in sorted(lines)])

        round_trips("cfv_values", len(rows), check_lines)


t.control("substitution on")
t.statement("SET TimeZone = 'UTC'")
t.table("cfv_lines", "l TEXT")
numbers(NUMBERS, {"": "", "_signed": "CASE i % 2 WHEN 1 THEN '-' ELSE '' END || "})
numbers(UNSIGNED, {"": ""})
others()

t.section("An array quotes an element that holds a blank, and a delimiter inside the quotes is escaped too.")
for sql_type, text in NESTED.items():
    for delimiter in ("|", "-"):
        path = f"${{__TEST_DIR__}}/cfv_nested_{sql_type}"
        t.statement(f"COPY (SELECT '{text}'::{sql_type}[]) TO '{path}' (FORMAT text, DELIMITER '{delimiter}')")
        t.statement(f"COPY cfv_lines FROM '{path}' (FORMAT csv, DELIMITER E'\\x01', QUOTE E'\\x02')", "statement count 1")
        t.expect("DELETE FROM cfv_lines RETURNING l", ["l"], [[text.replace("-", "\\\\-") if delimiter == "-" else text]])
t.write()
