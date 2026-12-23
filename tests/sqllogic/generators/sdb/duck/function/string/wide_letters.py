import re

from sqllogic_gen import Test, lit

LETTERS = [
    ("aA", "жЖ"),
    ("bB", "ⲁⲀ"),
    ("cC", "𐐨𐐀"),
    ("dD", "ωΩ"),
    ("abcdABCD", "жⲁ𐐨ωЖⲀ𐐀Ω"),
]

TEXTS = [
    "", "a", "d", "ab", "abc", "Abc dA", "a b,c.d", "abab cdcd", " ab ", "aB-cD_ab", "12ab34",
    "ab%cd_", "bbbbbbbbbbbbbbbbbbbbbbbbd", "dcba dcba dcba dcba dcba dcba dcba",
]
NEEDLES = ["a", "b", "ab", "cd", " ", ",", "A", "ba", "zz", "abcd"]
POSITIONS = [-40, -9, -4, -2, -1, 1, 2, 3, 5, 12, 40]
LENGTHS = [1, 2, 3, 8, 30]

TEXT_ANSWERS = [
    "left(@s, n)",
    "right(@s, n)",
    "left_grapheme(@s, n)",
    "right_grapheme(@s, n)",
    "substring(@s, n)",
    "substring(@s, n, k)",
    "substring_grapheme(@s, n)",
    "substring_grapheme(@s, n, k)",
    "lpad(@s, n, @t)",
    "rpad(@s, n, @t)",
    "overlay(@s PLACING @t FROM k)",
    "overlay(@s PLACING @t FROM k FOR n)",
    "split_part(@s, @t, n)",
    "repeat(@s, k)",
    "reverse(@s)",
    "replace(@s, @t, @'cd')",
    "translate(@s, @'abAB', @'cdCD')",
    "trim(@s, @t)",
    "ltrim(@s, @t)",
    "rtrim(@s, @t)",
    "upper(@s)",
    "lower(@s)",
    "casefold(@s)",
    "nfc_normalize(@s)",
    "concat_ws(@t, @s, @s)",
    "quote_literal(@s)",
    "html_unescape(html_escape(@s))",
    "array_to_string(string_split(@s, @t), '|')",
    "array_to_string(string_to_array(@s, @t), '|')",
    "array_to_string(regexp_split_to_array(@s, @'[ab]'), '|')",
    "array_to_string(regexp_extract_all(@s, @'[abc]+'), '|')",
    "regexp_extract(@s, @'([ab]+).', 1)",
    "regexp_replace(@s, @'([ab])', '<\\1>', 'g')",
    "printf('%.*s|%*s|%-7.2s|', k, @s, k, @s, @s)",
    "format('{:>9}|{:.2}|{:^7.3}|{:*<5}', @s, @s, @s, @s)",
    "format('%9s|%-5s|%s', @s, @s, @s)",
]

OTHER_ANSWERS = [
    "length(@s)",
    "char_length(@s)",
    "length_grapheme(@s)",
    "strpos(@s, @t)",
    "instr(@s, @t)",
    "position(@t IN @s)",
    "starts_with(@s, @t)",
    "ends_with(@s, @t)",
    "contains(@s, @t)",
    "regexp_instr(@s, @t)",
    "regexp_matches(@s, @t, 'i')",
    "(@s ~ @'^[ab].*d$')",
    "(@s LIKE '_' || @t || '%')",
    "(@s ILIKE upper(@t) || '%')",
    "(@s SIMILAR TO '%' || @t || '_')",
    "md_stats(@s).char_count",
]

COLUMNS = {"s": "texts", "t": "needles", "n": "positions", "k": "lengths"}


def swapped(text):
    return f"translate({text}, narrow, wide)"


def check(expression, is_text):
    marked = re.compile(r"@(\w+|'[^']*')")
    plain = marked.sub(r"\1", expression)
    wide = marked.sub(swapped(r"\1"), expression)
    columns = [name for name in COLUMNS if re.search(rf"\b{name}\b", re.sub("'[^']*'", "", plain))]
    tables = ", ".join(["letters", *(COLUMNS[name] for name in columns)])
    t.expect(f"SELECT wide, {', '.join(columns)} FROM {tables}\n"
             f"WHERE {swapped(plain) if is_text else plain} IS DISTINCT FROM\n"
             f"      {wide}",
             ["wide", *columns], [])


def values(items):
    return ", ".join(f"('{lit(item)}')" if isinstance(item, str) else f"({item})" for item in items)


t = Test("Text functions count characters, not bytes: with some ASCII letters swapped for letters "
         "of two, three and four bytes, every answer is the same with its letters swapped.")
t.statement("CREATE TABLE letters AS SELECT * FROM (VALUES " +
            ", ".join(f"('{narrow}', '{wide}')" for narrow, wide in LETTERS) + ") v(narrow, wide)")
t.statement(f"CREATE TABLE texts AS SELECT * FROM (VALUES {values(TEXTS)}) v(s)")
t.statement(f"CREATE TABLE needles AS SELECT * FROM (VALUES {values(NEEDLES)}) v(t)")
t.statement(f"CREATE TABLE positions AS SELECT * FROM (VALUES {values(POSITIONS)}) v(n)")
t.statement(f"CREATE TABLE lengths AS SELECT * FROM (VALUES {values(LENGTHS)}) v(k)")
for expression in TEXT_ANSWERS:
    check(expression, True)
for expression in OTHER_ANSWERS:
    check(expression, False)
for table in ("letters", *COLUMNS.values()):
    t.statement(f"DROP TABLE {table}")
t.write()
