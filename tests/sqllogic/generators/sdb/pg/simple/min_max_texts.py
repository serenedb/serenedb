from sqllogic_gen import Test, lit

SEGMENTS = (2900, 700)
ROWS = sum(SEGMENTS)

t = Test("min and max of texts and byte strings give the first and the last value in byte order: values that share "
         "their first 4, 8 or 12 bytes, of 0 to 40 bytes, in rising, falling and random order, drawn from a few "
         "values or all different, with blocks of rows that are NULL, over the whole table, in groups and in windows.",
         seed=5310)
rng = t.rng


def tied():
    return ("abcd" * 4)[:rng.choice((0, 3, 4, 7, 8, 11, 12, 13, 16))] + rng.choice(("", "", "a", "z", "\x01", "ä"))


def spread(i, text):
    return None if 640 <= i < 1000 or i % 50 else text


POOL = [tied() for _ in range(12)]
ROWS_IN_ORDER = range(ROWS)
COLUMNS = {
    "tied": lambda i: tied(),
    "few": lambda i: rng.choice(POOL),
    "one": lambda i: "the only value",
    "few_rising": lambda i: None if i % 11 == 3 else f"step {i // 290:03}",
    "few_falling": lambda i: f"a longer step {999 - i // 290}",
    "rising": lambda i: f"{i:08}" + "x" * (i % 7),
    "falling": lambda i: f"shared start {ROWS - i:08}",
    "climbing": lambda i: None if i % 9 == 4 else f"shared start {i:08}",
    "sparse": lambda i: spread(i, tied()),
    "bytes": lambda i: bytes(rng.choice((0, 0, 255, 255, 128)) for _ in range(rng.randrange(40))),
    "ends": lambda i: rng.choice((b"\x00", b"\xff")) * rng.randrange(11, 15),
}
rows = [{name: draw(i) for name, draw in COLUMNS.items()} for i in range(ROWS)]


def is_binary(name):
    return isinstance(rows[0][name], bytes)


def literal(value):
    if value is None:
        return "NULL"
    return f"'\\x{value.hex()}'" if isinstance(value, bytes) else f"'{lit(value)}'"


def show(value):
    return "NULL" if value is None else f"<{value.hex() if isinstance(value, bytes) else value}>"


def order(value):
    return value if isinstance(value, bytes) else value.encode()


AGGREGATES = {f"{function.__name__}_{name}": (function, name) for name in COLUMNS for function in (min, max)}


def selected(suffix=""):
    def call(function, name):
        result = f"{function.__name__}({name}){suffix}"
        return f"encode({result}, 'hex')" if is_binary(name) else result
    return ", ".join(f"'<' || {call(function, name)} || '>' AS {alias}"
                     for alias, (function, name) in AGGREGATES.items())


def aggregated(group):
    results = []
    for function, name in AGGREGATES.values():
        values = [row[name] for row in group if row[name] is not None]
        results.append(show(function(values, key=order) if values else None))
    return results


t.statement("CREATE TABLE texts (id INTEGER, "
            + ", ".join(f"{name} {'BYTEA' if is_binary(name) else 'TEXT'}" for name in COLUMNS)
            + ") WITH (compaction_interval = 0)")
for start, count in zip((0, SEGMENTS[0]), SEGMENTS):
    t.insert("texts", ("(" + ", ".join([str(i), *map(literal, rows[i].values())]) + ")"
                       for i in range(start, start + count)))
    t.statement("VACUUM (FLUSH_TABLE) texts")

t.section("The whole table.")
t.expect(f"SELECT {selected()} FROM texts", list(AGGREGATES), [aggregated(rows)])
t.expect(f"SELECT {selected(' FILTER (WHERE id % 5 = 2)')} FROM texts", list(AGGREGATES), [aggregated(rows[2::5])])
t.expect(f"SELECT {selected()} FROM texts WHERE id % 3 = 1", list(AGGREGATES), [aggregated(rows[1::3])])
t.expect(f"SELECT {selected()} FROM (SELECT * FROM texts WHERE id >= 100 ORDER BY id DESC LIMIT 3000)",
         list(AGGREGATES), [aggregated(rows[max(100, ROWS - 3000):])])
t.expect("SELECT '<' || max(few || '!') || '>' AS last_few, '<' || min(tied || falling) || '>' AS first_tied FROM texts",
         ["last_few", "first_tied"],
         [[show(max((row["few"] + "!" for row in rows), key=order)),
           show(min((row["tied"] + row["falling"] for row in rows), key=order))]])

t.section("Groups whose rows lie together, in short runs, apart, and mostly in one group.")
for key, key_of in (("id // 400", lambda i: i // 400), ("id // 40 % 9", lambda i: i // 40 % 9),
                    ("id % 7", lambda i: i % 7), ("id // 3 % 60", lambda i: i // 3 % 60),
                    ("CASE WHEN id % 10 < 8 THEN 0 ELSE id % 70 END", lambda i: 0 if i % 10 < 8 else i % 70),
                    ("CASE WHEN id < 1500 THEN id // 500 ELSE id % 80 END",
                     lambda i: i // 500 if i < 1500 else i % 80)):
    groups = {}
    for i in ROWS_IN_ORDER:
        groups.setdefault(key_of(i), []).append(rows[i])
    t.expect(f"SELECT {key} AS k, {selected()} FROM texts GROUP BY k ORDER BY k", ["k", *AGGREGATES],
             [[k, *aggregated(group)] for k, group in sorted(groups.items())])

t.section("Windows.")
frame = " OVER (ORDER BY id ROWS BETWEEN 90 PRECEDING AND 20 FOLLOWING)"
t.expect(f"SELECT * FROM (SELECT id, {selected(frame)} FROM texts) WHERE id % 30 = 11 ORDER BY id",
         ["id", *AGGREGATES],
         [[i, *aggregated(rows[max(0, i - 90):i + 21])] for i in ROWS_IN_ORDER[11::30]])
t.write()
