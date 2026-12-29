import inspect
from fractions import Fraction

from sqllogic_gen import Test

ROWS = 1200
INTEGERS = {f"{unsigned}{name}": ((0, 2 ** bits - 1) if unsigned else (-2 ** (bits - 1), 2 ** (bits - 1) - 1))
            for unsigned in ("", "U")
            for name, bits in (("TINYINT", 8), ("SMALLINT", 16), ("INTEGER", 32), ("BIGINT", 64), ("HUGEINT", 128))}

t = Test("Arithmetic, casts, spellings, digits, aggregates and order of BIGNUM give exactly the integers Python "
         "computes, for numbers of 1 to 4,000 bits and next to powers of 2, 10 and 256.", seed=28497)
rng = t.rng


def number():
    bits = rng.randrange(1, rng.choice((70, 140, 700, 4000)))
    value = rng.choice((rng.getrandbits(bits),
                        (1 << bits) - rng.randrange(2),
                        (1 << 8 * rng.randrange(1, 40)) + rng.randrange(-2, 3),
                        10 ** rng.randrange(1, 60) - rng.randrange(3),
                        rng.randrange(300)))
    return rng.choice((value, -value))


def other(value):
    return rng.choice((number(), number(), number(), -value, value + rng.randrange(-2, 3))) or 1


def quotient(left, right):
    whole = abs(left) // abs(right)
    return whole if (left < 0) == (right < 0) else -whole


def digits(value, base):
    return ("-" if value < 0 else "") + format(abs(value), base)


def within(low, high, scale=0):
    return lambda a: (str(a) + "." * bool(scale) + "0" * scale) if low <= a <= high else None


def nearest_double(a):
    try:
        return int(float(a))
    except OverflowError:
        return None


def show(value):
    return "NULL" if value is None else "ft"[value] if isinstance(value, bool) else str(value)


rows = []
for i in range(ROWS):
    a = number()
    rows.append([a, other(a)])
    if i % 16 == 0:
        rows[-1][rng.randrange(2)] = None


def check(expression, result):
    width = len(inspect.signature(result).parameters)
    want = [[i, show(None if None in row[:width] else result(*row[:width]))] for i, row in enumerate(rows)]
    t.expect(f"SELECT id, {expression} AS result FROM numbers ORDER BY id", ["id", "result"], want)


t.table("numbers", "id INTEGER, a BIGNUM, b BIGNUM")
t.insert("numbers", (f"({i}, {show(a)}, {'NULL' if b is None else repr(str(b))})" for i, (a, b) in enumerate(rows)))

t.section("Operators.")
check("a", lambda a: a)
check("a + b", lambda a, b: a + b)
check("a - b", lambda a, b: a - b)
check("a * b", lambda a, b: a * b)
check("a // b", quotient)
check("a % b", lambda a, b: a - b * quotient(a, b))
check("-a", lambda a: -a)
check("a < b", lambda a, b: a < b)
check("a = b", lambda a, b: a == b)
for constant in (1, -7, 10 ** 12, 10 ** 19, 2 ** 64, -10 ** 25, 10 ** 60 + 1):
    value = f"'{constant}'::BIGNUM"
    check(f"a + {value}", lambda a: a + constant)
    check(f"{value} - a", lambda a: constant - a)
    check(f"a * {value}", lambda a: a * constant)
    check(f"a // {value}", lambda a: quotient(a, constant))
    check(f"a % {value}", lambda a: a - constant * quotient(a, constant))
check("(a::VARCHAR || '000')::BIGNUM // 1000", lambda a: a)

t.section("Digits of other bases.")
check("hex(a)", lambda a: digits(a, "X"))
check("bin(a)", lambda a: digits(a, "b"))

t.section("Casts.")
for name, (low, high) in INTEGERS.items():
    check(f"TRY_CAST(a AS {name})", within(low, high))
    check(f"TRY_CAST(a AS {name})::BIGNUM", within(low, high))
for width, scale in ((9, 0), (18, 3), (38, 0), (38, 10)):
    bound = 10 ** (width - scale) - 1
    check(f"TRY_CAST(a AS DECIMAL({width},{scale}))", within(-bound, bound, scale))
check("TRY_CAST(a AS DOUBLE)::BIGNUM", nearest_double)

t.section("Aggregates and windows.")


def total(values):
    return show(sum(values) if values else None)


groups = [[(a, b) for i, (a, b) in enumerate(rows) if i % 7 == k] for k in range(7)]
t.expect("SELECT id % 7 AS k, sum(a) AS sum_a, sum(b) AS sum_b, min(a) AS min_a, max(a) AS max_a FROM numbers "
         "GROUP BY k ORDER BY k", ["k", "sum_a", "sum_b", "min_a", "max_a"],
         [[k, total([a for a, _ in group if a is not None]), total([b for _, b in group if b is not None]),
           min(a for a, _ in group if a is not None), max(a for a, _ in group if a is not None)]
          for k, group in enumerate(groups)])
present = [a for a, _ in rows if a is not None]
t.expect("SELECT sum(a) AS total, sum(a // a) AS ones, sum(DISTINCT a) AS different FROM numbers WHERE a <> 0",
         ["total", "ones", "different"], [[sum(present), len(present) - present.count(0), sum(set(present))]])
frames = []
for i in range(ROWS):
    running = [a for a, _ in rows[:i + 1] if a is not None]
    around = [b for _, b in rows[max(0, i - 5):i + 4] if b is not None]
    frames.append([i, total(running), total(around)])
t.expect("SELECT id, sum(a) OVER (ORDER BY id) AS running, "
         "sum(b) OVER (ORDER BY id ROWS BETWEEN 5 PRECEDING AND 3 FOLLOWING) AS around FROM numbers ORDER BY id",
         ["id", "running", "around"], frames)
t.expect("SELECT a FROM numbers WHERE a IS NOT NULL ORDER BY a", ["a"], [[a] for a in sorted(present)])

t.section("Stored columns of numbers of one size or of all sizes, with runs of rows that are NULL, zero or longer than "
          "32 bytes, in one large and one small segment.")


def sized(least, most):
    bits = 8 * rng.randrange(least, most + 1)
    value = rng.randrange(1 << bits - 8, 1 << bits)
    return rng.choice((value, -value))


FEW = [sized(1, 8) or 1 for _ in range(90)]
COLUMNS = {
    "few": lambda i: rng.choice(FEW),
    "small": lambda i: rng.randrange(9) and sized(2, 8) or None,
    "middle": lambda i: rng.randrange(9) and sized(9, 16) or None,
    "large": lambda i: i % 9 and sized(17, 31) or None,
    "wide": lambda i: i % 11 and sized(33, 64) or None,
    "mixed": lambda i: None if i % 9 == 0 or 1000 <= i < 1400 else sized(33 if 400 <= i < 700 else 2, 60),
    "zeros": lambda i: 0 if 1500 <= i < 1800 else rng.choice((0, 0, None, sized(1, 20))),
    "short": lambda i: rng.choice((0, None, 5, -7, 10 ** 20)),
    "outlier": lambda i: sized(180, 200) if i == 777 else rng.choice(FEW),
    "edges": lambda i: rng.choice((1, -1)) * ((1 << rng.choice((127, 255, 256, 511, 512, 1023, 1024)))
                                              + rng.randrange(-2, 3)),
    "rare": lambda i: sized(1, 40) if i % 50 == 7 else None,
    "as_rare": lambda i: sized(1, 20) if i % 50 == 7 and i % 9 else None,
    "late": lambda i: None if i < 2100 or i % 5 == 0 else sized(1, 13),
    "nothing": lambda i: None,
}
SEGMENTS = (2600, 500)
stored = [{name: draw(i) for name, draw in COLUMNS.items()} for i in range(sum(SEGMENTS))]
t.statement(f"CREATE TABLE stored (id INTEGER, {', '.join(f'{name} BIGNUM' for name in COLUMNS)}) "
            "WITH (compaction_interval = 0)")
for start, count in zip((0, SEGMENTS[0]), SEGMENTS):
    t.insert("stored", ("(" + ", ".join([str(i), *("NULL" if stored[i][name] is None else repr(str(stored[i][name]))
                                                   for name in COLUMNS)]) + ")"
                        for i in range(start, start + count)))
    t.statement("VACUUM (FLUSH_TABLE) stored")

SUMS = {
    "plus": ("+", lambda a, b: a + b),
    "minus": ("-", lambda a, b: a - b),
    "times": ("*", lambda a, b: a * b),
}
QUOTIENTS = {
    "quotient": ("//", quotient),
    "rest": ("%", lambda a, b: a - b * quotient(a, b)),
}


def spelled(side):
    return side if isinstance(side, str) else f"{'NULL' if side is None else repr(str(side))}::BIGNUM"


def taken(side, row):
    return row[side] if isinstance(side, str) else side


def check_stored(left, right, operators, condition=None):
    where, keep = condition or ("TRUE", lambda i, row: True)
    want = []
    for i, row in enumerate(stored):
        if keep(i, row):
            a, b = taken(left, row), taken(right, row)
            want.append([i, *(show(None if a is None or b is None else result(a, b))
                              for _, result in operators.values())])
    selected = ", ".join(f"{spelled(left)} {operator} {spelled(right)} AS {name}"
                         for name, (operator, _) in operators.items())
    t.expect(f"SELECT id, {selected} FROM stored WHERE {where} ORDER BY id", ["id", *operators], want)


for left, right in (("few", "small"), ("small", "few"), ("few", "few"), ("middle", "small"), ("middle", "middle"),
                    ("large", "few"), ("large", "middle"), ("middle", "large"), ("mixed", "large"),
                    ("large", "mixed"), ("large", 3), (-3, "large"), ("small", 10 ** 12), ("mixed", -10 ** 25),
                    (10 ** 90, "middle"), ("few", None), (None, "large"), ("outlier", "few"), ("small", "outlier"),
                    ("outlier", 10 ** 12), (10 ** 30, "outlier"), ("nothing", "large"), ("large", "nothing"),
                    ("rare", "as_rare"), ("rare", "large"), ("few", "rare"), ("rare", 3)):
    check_stored(left, right, SUMS | QUOTIENTS)
for left, right in (("edges", "few"), ("edges", "edges"), (10 ** 90, "edges"), ("wide", "wide"), ("wide", "large"),
                    ("wide", "edges"), (10 ** 300, "wide"), ("wide", 3), ("wide", 10 ** 150)):
    check_stored(left, right, SUMS | QUOTIENTS, ("id < 700", lambda i, row: i < 700))
for left, right in (("large", "zeros"), ("small", "short"), (10 ** 30, "short")):
    check_stored(left, right, SUMS)
    check_stored(left, right, QUOTIENTS, (f"{right} <> 0", lambda i, row: row[right]))
check_stored("zeros", "large", SUMS | QUOTIENTS)
check_stored("large", "zeros", QUOTIENTS, ("large IS NULL", lambda i, row: row["large"] is None))
check_stored("mixed", "small", SUMS | QUOTIENTS, ("id % 41 = 3", lambda i, row: i % 41 == 3))
for aggregate, one in (("max(few)", max(row["few"] for row in stored)),
                       ("sum(outlier)", sum(row["outlier"] for row in stored))):
    operators = SUMS | QUOTIENTS
    selected = ", ".join(f"large {operator} one AS {name}_by_one, one {operator} few AS {name}_of_one"
                         for name, (operator, _) in operators.items())
    t.expect(f"SELECT id, {selected} FROM stored, (SELECT {aggregate} AS one FROM stored) ORDER BY id",
             ["id", *(f"{name}_{side}" for name in operators for side in ("by_one", "of_one"))],
             [[i, *(show(value) for _, result in operators.values()
                    for value in (None if row["large"] is None else result(row["large"], one), result(one, row["few"])))]
              for i, row in enumerate(stored)])

t.section("A stored or constant zero divides neither short nor long numbers.")
for left, right in (("small", "zeros"), ("mixed", "zeros"), ("outlier", "short"), (10, "short"), (10 ** 90, "zeros"),
                    ("small", 0), ("outlier", 0)):
    known = sum(taken(left, row) is not None and bool(taken(right, row)) for row in stored)
    for operator, _ in QUOTIENTS.values():
        division = f"{spelled(left)} {operator} {spelled(right)}"
        t.error(f"SELECT max({division}) FROM stored", "Division by zero in expression")
        t.expect(f"SELECT count(TRY({division})) AS known FROM stored", ["known"], [[known]])


t.section("Formulas of up to 16 operators, and of more, give what their operators give one by one. The exact sum of "
          "all rows is compared, and rows that divide by zero are NULL within TRY.")


def formula(operators, choices, sides, results):
    if operators == 0:
        side = rng.choice(choices)
        sides.append(side)
        return spelled(side), lambda row: taken(side, row)
    if rng.randrange(6) == 0:
        text, value_of = formula(operators - 1, choices, sides, results)
        return f"-({text})", lambda row: -value_of(row)
    of_left = rng.randrange(operators)
    left, left_of = formula(of_left, choices, sides, results)
    right, right_of = formula(operators - 1 - of_left, choices, sides, results)
    operator, result = rng.choice(results)
    return f"({left} {operator} {right})", lambda row: result(left_of(row), right_of(row))


def computed(sides, value_of, row):
    if any(taken(side, row) is None for side in sides):
        return None, False
    try:
        return value_of(row), False
    except ZeroDivisionError:
        return None, True


def check_formula(operators, columns, results):
    sides = []
    choices = (*columns, 3, -10 ** 12, 10 ** 30, 2 ** 255, 2 ** 511)
    text, value_of = formula(operators, choices, sides, list(results.values()))
    values, by_zero = zip(*(computed(sides, value_of, row) for row in stored))
    known = [value for value in values if value is not None]
    for source in ("stored", f"(SELECT * FROM stored ORDER BY id DESC LIMIT {len(stored)})"):
        t.expect("SELECT count(x) AS known, sum(x) AS total FROM "
                 f"(SELECT {f'TRY({text})' if any(by_zero) else text} AS x FROM {source})",
                 ["known", "total"], [[len(known), total(known)]])


FILLED = ("few", "small", "middle", "large", "wide", "mixed", "outlier", "edges")
for i in range(120):
    check_formula(rng.randrange(2, 9 if i % 10 else 17), FILLED if i % 4 else COLUMNS, SUMS | QUOTIENTS)
for operators in (17, 25, 40):
    check_formula(operators, FILLED[:4], SUMS)
for text, value_of, condition, keep in (
        ("1000 // zeros + few", lambda row: quotient(1000, row["zeros"]) + row["few"],
         "zeros <> 0", lambda i, row: row["zeros"]),
        ("few - 10 % (zeros * 3)", lambda row: row["few"] - 10 % abs(3 * row["zeros"]),
         "zeros <> 0", lambda i, row: row["zeros"]),
        ("(outlier - 1) * few", lambda row: (row["outlier"] - 1) * row["few"],
         "id <> 777", lambda i, row: i != 777)):
    kept = [value_of(row) for i, row in enumerate(stored) if keep(i, row)]
    t.expect(f"SELECT count({text}) AS known, sum({text}) AS total FROM stored WHERE {condition}", ["known", "total"],
             [[len(kept), total(kept)]])


def tripled(row):
    return None if row["large"] is None else 3 * row["large"]


def nested(row):
    return None if None in (row["large"], row["middle"]) else quotient(row["middle"], 7) - tripled(row)


t.statement("CREATE TABLE results AS SELECT id, large * 3 AS tripled, -(large * 3) + middle // 7 AS nested FROM stored")
t.expect("SELECT id, tripled, nested FROM results ORDER BY id", ["id", "tripled", "nested"],
         [[i, show(tripled(row)), show(nested(row))] for i, row in enumerate(stored)])
t.expect("SELECT large * 3 AS tripled FROM stored WHERE large IS NOT NULL ORDER BY tripled", ["tripled"],
         [[value] for value in sorted(tripled(row) for row in stored if row["large"] is not None)])

AGGREGATES = {
    **{f"sum_{name}": (f"sum({name})", lambda row, name=name: row[name], sum) for name in COLUMNS},
    **{f"{function.__name__}_{name}": (f"{function.__name__}({name})", lambda row, name=name: row[name], function)
       for name in ("few", "large", "mixed", "zeros") for function in (min, max)},
    "sum_tripled": ("sum(large * 3)", tripled, sum),
    "max_tripled": ("max(large * 3)", tripled, max),
    "sum_product": ("sum(mixed * middle)",
                    lambda row: None if None in (row["mixed"], row["middle"]) else row["mixed"] * row["middle"], sum),
    "sum_some": ("sum(mixed) FILTER (WHERE few > 0)", lambda row: row["mixed"] if row["few"] > 0 else None, sum),
}


def aggregated(group):
    results = []
    for _, value_of, function in AGGREGATES.values():
        values = [value for value in map(value_of, group) if value is not None]
        results.append(show(function(values) if values else None))
    return results


selected = ", ".join(f"{expression} AS {name}" for name, (expression, *_) in AGGREGATES.items())
t.expect(f"SELECT {selected} FROM stored", list(AGGREGATES), [aggregated(stored)])
t.statement("CREATE TABLE doubled AS SELECT * FROM stored UNION ALL SELECT * FROM stored")
t.statement("VACUUM (FLUSH_TABLE) doubled")
t.expect(f"SELECT {selected} FROM doubled", list(AGGREGATES), [aggregated(2 * stored)])
t.expect(f"SELECT {selected} FROM doubled WHERE id % 5 = 1", list(AGGREGATES), [aggregated(2 * stored[1::5])])
for key, key_of in (("id % 7", lambda i: i % 7), ("id // 9", lambda i: i // 9), ("id // 300", lambda i: i // 300)):
    groups = {}
    for i, row in enumerate(stored):
        groups.setdefault(key_of(i), []).append(row)
    t.expect(f"SELECT {key} AS k, {selected} FROM stored GROUP BY k ORDER BY k", ["k", *AGGREGATES],
             [[k, *aggregated(group)] for k, group in sorted(groups.items())])

t.section("Spellings round half away from zero.")
spellings = []
for i in range(600):
    sign = rng.choice(("", "+", "-"))
    whole = "".join(rng.choices("0123456789", k=rng.randrange(1, 60)))
    part = "".join(rng.choices("0459", k=rng.randrange(0, 30)))
    exponent = rng.choice((0, rng.randrange(-70, 70)))
    text = f"{sign}{whole}{'.' if part or rng.randrange(2) else ''}{part}{f'e{exponent}' if exponent else ''}"
    exact = Fraction(int(whole + part)) * Fraction(10) ** (exponent - len(part))
    rounded = int(exact + Fraction(1, 2))
    spellings.append((text, -rounded if sign == "-" else rounded))
t.table("spellings", "id INTEGER, spelling VARCHAR")
t.insert("spellings", (f"({i}, '{text}')" for i, (text, _) in enumerate(spellings)))
t.expect("SELECT id, spelling::BIGNUM AS value FROM spellings ORDER BY id", ["id", "value"],
         [[i, value] for i, (_, value) in enumerate(spellings)])
t.write()
