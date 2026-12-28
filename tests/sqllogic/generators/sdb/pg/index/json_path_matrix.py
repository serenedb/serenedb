from sqllogic_gen import Test

t = Test("Conditions on the paths of a JSON column indexed with a dictionary, "
         "through the index, against the same conditions on a copy of the "
         "table without an index and the documents the generator wrote, over "
         "three segments and again after deletes and a merge: mismatches is "
         "always 0.", seed=23)
rng = t.rng

WORDS = ["ant", "bee", "cat", "dog", "eel"]
NUMBERS = ["-3", "0", "1", "2.5", "7", "42", "100"]
CONSTANTS = ["0", "2.5", "7", "42"]
MISSING = object()


class Obj:
    def __init__(self, pairs):
        self.pairs = pairs

    def get(self, key):
        for name, value in self.pairs:
            if name == key:
                return value
        return MISSING


class Num:
    def __init__(self, text):
        self.text = text
        self.value = float(text)


def json_text(value):
    if value is None:
        return "null"
    if value is True:
        return "true"
    if value is False:
        return "false"
    if isinstance(value, str):
        return f'"{value}"'
    if isinstance(value, Num):
        return value.text
    if isinstance(value, list):
        return "[" + ", ".join(json_text(v) for v in value) + "]"
    return "{" + ", ".join(f'"{name}": {json_text(v)}'
                           for name, v in value.pairs) + "}"


def maybe(p):
    return rng.random() < p


def number():
    return None if maybe(0.15) else Num(rng.choice(NUMBERS))


def boolean():
    return None if maybe(0.15) else rng.choice([True, False])


def word():
    return None if maybe(0.1) else rng.choice(WORDS)


def inner():
    pairs = []
    if maybe(0.7):
        pairs.append(("n", number()))
    if maybe(0.6):
        pairs.append(("b", boolean()))
    if maybe(0.6):
        pairs.append(("s", word()))
    rng.shuffle(pairs)
    return Obj(pairs)


def document():
    roll = rng.random()
    if roll < 0.04:
        return MISSING
    if roll < 0.08:
        return rng.choice(WORDS)
    if roll < 0.12:
        return [Obj([("s", rng.choice(WORDS))]), Num(rng.choice(NUMBERS))]
    pairs = []
    if maybe(0.7):
        pairs.append(("n", number()))
    if maybe(0.5):
        pairs.append(("mixed", rng.choice(NUMBERS) if maybe(0.5)
                      else number()))
    if maybe(0.6):
        pairs.append(("b", boolean()))
    if maybe(0.7):
        pairs.append(("s", word()))
        if maybe(0.15):
            pairs.append(("s", rng.choice(WORDS)))
    if maybe(0.7):
        roll = rng.random()
        pairs.append(("o", inner() if roll < 0.75 else
                      [inner()] if roll < 0.9 else rng.choice(WORDS)))
    if maybe(0.6):
        roll = rng.random()
        pairs.append(("t", [word() for _ in range(rng.randint(0, 3))]
                      if roll < 0.7 else rng.choice(WORDS) if roll < 0.9
                      else Num(rng.choice(NUMBERS))))
    if maybe(0.5):
        items = []
        for _ in range(rng.randint(0, 3)):
            item = [("qty", Num(rng.choice(NUMBERS)))]
            if maybe(0.8):
                item.insert(0, ("name", rng.choice(WORDS)))
            items.append(Obj(item))
        pairs.append(("items", items))
    rng.shuffle(pairs)
    return Obj(pairs)


def at(doc, keys):
    for key in keys:
        if not isinstance(doc, Obj):
            return MISSING
        doc = doc.get(key)
    return doc


def as_number(value):
    return value.value if isinstance(value, Num) else None


def as_text_number(value):
    return float(value) if isinstance(value, str) else as_number(value)


def as_boolean(value):
    return value if value is True or value is False else None


def words_in(values):
    return [v for v in values if isinstance(v, str)] \
        if isinstance(values, list) else []


def names_in(items):
    if not isinstance(items, list):
        return []
    return [item.get("name") for item in items if isinstance(item, Obj)]


def numeric_checks(forms, keys, read=as_number):
    def pick():
        return rng.choice(forms)

    def value(doc):
        return read(at(doc, keys))

    checks = []
    for c in CONSTANTS:
        cv = float(c)
        for op, holds in (("=", lambda v, cv=cv: v == cv),
                          ("<>", lambda v, cv=cv: v != cv),
                          ("<", lambda v, cv=cv: v < cv),
                          ("<=", lambda v, cv=cv: v <= cv),
                          (">", lambda v, cv=cv: v > cv),
                          (">=", lambda v, cv=cv: v >= cv)):
            checks.append((f"{pick()} {op} {c}",
                           lambda d, h=holds: (v := value(d)) is not None
                           and h(v)))
        checks.append((f"NOT ({pick()} = {c})",
                       lambda d, cv=cv: (v := value(d)) is not None
                       and v != cv))
    checks += [
        (f"{pick()} BETWEEN 1 AND 42",
         lambda d: (v := value(d)) is not None and 1 <= v <= 42),
        (f"{pick()} NOT BETWEEN 1 AND 42",
         lambda d: (v := value(d)) is not None and not 1 <= v <= 42),
        (f"{pick()} IN (0, 7, 100)",
         lambda d: value(d) in (0.0, 7.0, 100.0)),
        (f"{pick()} IS NULL", lambda d: value(d) is None),
        (f"{pick()} IS NOT NULL", lambda d: value(d) is not None),
    ]
    return [(pred, pred, holds) for pred, holds in checks]


def boolean_checks(forms, keys):
    def pick():
        return rng.choice(forms)

    def value(doc):
        return as_boolean(at(doc, keys))

    checks = [
        (f"{pick()} = true", lambda d: value(d) is True),
        (f"{pick()} = false", lambda d: value(d) is False),
        (f"{pick()} <> true", lambda d: value(d) is False),
        (f"NOT ({pick()} = false)", lambda d: value(d) is True),
        (pick(), lambda d: value(d) is True),
        (f"NOT {pick()}", lambda d: value(d) is False),
        (f"{pick()} IS NULL", lambda d: value(d) is None),
        (f"{pick()} IS NOT NULL", lambda d: value(d) is not None),
    ]
    return [(pred, pred, holds) for pred, holds in checks]


def string_checks(forms, json_form, text_form, keys):
    def value(doc):
        found = at(doc, keys)
        return found if isinstance(found, str) else None

    checks = []
    for w in rng.sample(WORDS, 3):
        checks.append((f"{rng.choice(forms)} @@ ts_like('{w}')",
                       f"json_typeof({json_form}) = 'string' AND "
                       f"{text_form} = '{w}'",
                       lambda d, w=w: value(d) == w))
        checks.append((f"NOT ({rng.choice(forms)} @@ ts_like('{w}'))",
                       f"json_typeof({json_form}) <> 'string' OR "
                       f"{text_form} <> '{w}'",
                       lambda d, w=w: (v := at(d, keys)) is not MISSING
                       and v != w))
    prefix = rng.choice(WORDS)[0]
    checks.append((f"{rng.choice(forms)} @@ ts_like('{prefix}%')",
                   f"json_typeof({json_form}) = 'string' AND "
                   f"{text_form} LIKE '{prefix}%'",
                   lambda d: (v := value(d)) is not None
                   and v.startswith(prefix)))
    return checks


def element_checks(path, values, array=None):
    form = f"json_extract(doc::VARCHAR, '{path}')"
    known = "doc IS NOT NULL"
    if array:
        known = (f"json_typeof({array}) <> 'null' "
                 f"AND NOT list_contains({form}, 'null'::JSON)")
        form = f"{array}::JSON[]"

    def is_known(doc):
        if array is None:
            return doc is not MISSING
        found = at(doc, ["t"])
        return found not in (MISSING, None) and not (
            isinstance(found, list) and None in found)

    checks = []
    for w in rng.sample(WORDS, 3):
        contains = (f"list_contains(json_extract_string(doc::VARCHAR, "
                    f"'{path}'), '{w}')")
        checks.append((f"{form} @@ ts_like('{w}')", contains,
                       lambda d, w=w: w in values(d)))
        checks.append((f"NOT ({form} @@ ts_like('{w}'))",
                       f"{known} AND NOT coalesce({contains}, false)",
                       lambda d, w=w: is_known(d) and w not in values(d)))
    return checks


def null_checks(forms, text_forms, json_form, keys):
    kind = f"json_typeof({json_form})"
    return [
        (f"{rng.choice(forms)} IS NULL", f"{kind} IS NULL",
         lambda d: at(d, keys) is MISSING),
        (f"{rng.choice(forms)} IS NOT NULL", f"{kind} IS NOT NULL",
         lambda d: at(d, keys) is not MISSING),
        (f"{rng.choice(text_forms)} IS NULL",
         f"coalesce({kind}, 'null') = 'null'",
         lambda d: at(d, keys) in (MISSING, None)),
        (f"{rng.choice(text_forms)} IS NOT NULL", f"{kind} <> 'null'",
         lambda d: at(d, keys) not in (MISSING, None)),
    ]


CHECKS = [
    *numeric_checks(["(doc->'n')::DOUBLE", "(doc->>'n')::DOUBLE",
                     "(doc #>> '{n}')::DOUBLE"], ["n"]),
    *numeric_checks(["(doc->>'mixed')::DOUBLE", "(doc #>> '{mixed}')::DOUBLE"],
                    ["mixed"], as_text_number),
    *numeric_checks(["(doc->'o'->'n')::DOUBLE", "(doc #> '{o,n}')::DOUBLE",
                     "(doc #>> '{o,n}')::DOUBLE", "(doc->'o'->>'n')::DOUBLE"],
                    ["o", "n"]),
    *boolean_checks(["(doc->'b')::BOOLEAN", "(doc->>'b')::BOOLEAN"], ["b"]),
    *boolean_checks(["(doc->'o'->'b')::BOOLEAN", "(doc #> '{o,b}')::BOOLEAN",
                     "(doc #>> '{o,b}')::BOOLEAN"], ["o", "b"]),
    *string_checks(["(doc->'s')", "doc #> '{s}'"], "(doc->'s')", "doc->>'s'",
                   ["s"]),
    *string_checks(["(doc->'o'->'s')", "doc #> '{o,s}'",
                    "json_extract(doc::VARCHAR, '$.o.s')"],
                   "doc #> '{o,s}'", "doc #>> '{o,s}'", ["o", "s"]),
    *string_checks(["(doc->'t')"], "(doc->'t')", "doc->>'t'", ["t"]),
    *element_checks("$.t[*]", lambda d: words_in(at(d, ["t"]))),
    *element_checks("$.t[*]", lambda d: words_in(at(d, ["t"])),
                    "(doc->'t')"),
    *element_checks("$.items[*].name",
                    lambda d: names_in(at(d, ["items"]))),
    *element_checks("$[*].s",
                    lambda d: [e.get("s") for e in d if isinstance(e, Obj)]
                    if isinstance(d, list) else []),
    *null_checks(["(doc->'s')", "(doc #> '{s}')"],
                 ["(doc->>'s')", "(doc #>> '{s}')"], "doc->'s'", ["s"]),
    *null_checks(["(doc->'o')", "json_extract(doc::VARCHAR, '$.o')"],
                 ["(doc->>'o')", "json_extract_path_text(doc, 'o')"],
                 "doc->'o'", ["o"]),
    *null_checks(["(doc->'o'->'n')", "(doc #> '{o,n}')"],
                 ["(doc->'o'->>'n')", "(doc #>> '{o,n}')"],
                 "doc->'o'->'n'", ["o", "n"]),
    *null_checks(["(doc->'items')"], ["(doc->>'items')"], "doc->'items'",
                 ["items"]),
]


def check_all(docs):
    for pred, truth, holds in CHECKS:
        count = sum(1 for doc in docs.values() if holds(doc))
        index_sql = f"SELECT id FROM jpm_idx WHERE {pred}"
        table_sql = f"SELECT id FROM jpm_plain WHERE {truth}"
        t.expect(f"SELECT (SELECT count(*) FROM ({table_sql})) AS matches, "
                 f"(SELECT count(*) FROM (({index_sql} EXCEPT {table_sql}) "
                 f"UNION ALL ({table_sql} EXCEPT {index_sql}))) "
                 "AS mismatches",
                 ["matches", "mismatches"], [[count, 0]])


t.dictionary("jpm_kw", "keyword() WITH (frequency)")
for table in ("jpm", "jpm_plain"):
    t.table(table, "id INTEGER PRIMARY KEY, doc JSON")
t.index("jpm_idx", "jpm", "id, doc jpm_kw")

docs = {}
for batch in range(3):
    rows = []
    for _ in range(40):
        doc = document()
        docs[len(docs)] = doc
        literal = "NULL" if doc is MISSING else f"'{json_text(doc)}'"
        rows.append(f"({len(docs) - 1}, {literal})")
    for table in ("jpm", "jpm_plain"):
        t.insert(table, rows)
    t.statement("VACUUM (FLUSH_INDEX) jpm_idx")

t.section("Three segments.")
check_all(docs)

t.section("After deletes and a merge.")
for table in ("jpm", "jpm_plain"):
    t.statement(f"DELETE FROM {table} WHERE id % 5 = 0")
t.statement("VACUUM (COMPACT_INDEX) jpm_idx")
check_all({i: doc for i, doc in docs.items() if i % 5 != 0})
t.write()
