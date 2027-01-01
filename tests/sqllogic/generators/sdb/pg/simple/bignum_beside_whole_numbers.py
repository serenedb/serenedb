from sqllogic_gen import Test


def signed(bits):
    return -2 ** (bits - 1), 2 ** (bits - 1) - 1


def unsigned(bits):
    return 0, 2 ** bits - 1


def decimal(width):
    return 1 - 10 ** width, 10 ** width - 1


TYPES = {
    "SMALLINT": signed(16),
    "INTEGER": signed(32),
    "BIGINT": signed(64),
    "UBIGINT": unsigned(64),
    "HUGEINT": signed(128),
    "UHUGEINT": unsigned(128),
    "DECIMAL(4, 0)": decimal(4),
    "DECIMAL(9, 0)": decimal(9),
    "DECIMAL(18, 0)": decimal(18),
    "DECIMAL(25, 0)": decimal(25),
    "DECIMAL(38, 0)": decimal(38),
}
COMPARISONS = {
    "=": lambda a, b: a == b,
    "<>": lambda a, b: a != b,
    "<": lambda a, b: a < b,
    "<=": lambda a, b: a <= b,
    ">": lambda a, b: a > b,
    ">=": lambda a, b: a >= b,
}
AROUND = (0, 100, 9999, 2 ** 15, 2 ** 31, 2 ** 53, 10 ** 17, 2 ** 63, 2 ** 64, 10 ** 24, 10 ** 37, 2 ** 127, 2 ** 128,
          10 ** 45)
NUMBERS = sorted({sign * (around + by) for around in AROUND for by in (-1, 0, 1) for sign in (1, -1)})

t = Test("Beside a BIGNUM an integer and a DECIMAL without fractional digits are whole numbers: comparisons, joins, "
         "IN and combined values tell neighbours apart that are the same DOUBLE.", seed=28425)
rng = t.rng


def fits(name, value):
    low, high = TYPES[name]
    return low <= value <= high


def column(name):
    return name.lower().replace(", ", "_").replace("(", "_").replace(")", "")


t.table("numbers", ", ".join(["id INTEGER", "x BIGNUM", *(f"{column(name)} {name}" for name in TYPES)]))
t.insert("numbers", ("(" + ", ".join([str(i), str(value), *(str(value) if fits(name, value) else "NULL"
                                                            for name in TYPES)]) + ")"
                     for i, value in enumerate(NUMBERS)))

for name in TYPES:
    other = column(name)
    numbers = [value for value in NUMBERS if fits(name, value)]
    t.section(f"BIGNUM and {name}.")
    for operator, holds in COMPARISONS.items():
        pairs = [(i, j) for i, a in enumerate(NUMBERS) for j, b in enumerate(NUMBERS) if fits(name, b) and holds(a, b)]
        want = [[len(pairs), sum(i * j for i, j in pairs)]]
        t.expect("SELECT count(*) AS pairs, sum(l.id * r.id) AS ids FROM numbers l, numbers r "
                 f"WHERE l.x {operator} r.{other}", ["pairs", "ids"], want)
        t.expect("SELECT count(*) AS pairs, sum(l.id * r.id) AS ids FROM numbers r, numbers l "
                 f"WHERE NOT r.{other} {operator} l.x", ["pairs", "ids"],
                 [[len(pairs), sum(i * j for i, j in pairs)] for pairs in
                  [[(i, j) for i, a in enumerate(NUMBERS) for j, b in enumerate(NUMBERS)
                    if fits(name, b) and not holds(b, a)]]])
        for constant in rng.sample(numbers, 3):
            t.expect(f"SELECT count(*) AS found, sum(id) AS ids FROM numbers WHERE x {operator} '{constant}'::{name}",
                     ["found", "ids"], [[len(found), sum(found) if found else "NULL"] for found in
                                        [[i for i, a in enumerate(NUMBERS) if holds(a, constant)]]])
            t.expect(f"SELECT count(*) AS found, sum(id) AS ids FROM numbers WHERE {other} {operator} "
                     f"'{constant}'::BIGNUM", ["found", "ids"],
                     [[len(found), sum(found) if found else "NULL"] for found in
                      [[i for i, a in enumerate(NUMBERS) if fits(name, a) and holds(a, constant)]]])
    listed = [*rng.sample(numbers, 5), rng.choice(NUMBERS)]
    texts = [*(f"'{value}'::{name}" for value in listed[:-1]), f"'{listed[-1]}'::BIGNUM"]
    for left, taken in (("x", NUMBERS), (other, numbers)):
        t.expect(f"SELECT {left} FROM numbers WHERE {left} IN ({', '.join(texts)}) ORDER BY id", [left],
                 [[value] for value in taken if value in listed])
    t.expect(f"SELECT CASE WHEN id % 2 = 0 THEN x ELSE {other} END AS chosen, COALESCE({other}, x) AS filled, "
             f"greatest(x - 1, {other}) AS larger, [x, {other}][1 + id % 2] AS item FROM numbers ORDER BY id",
             ["chosen", "filled", "larger", "item"],
             [[value if i % 2 == 0 or fits(name, value) else "NULL", value,
               value if fits(name, value) else value - 1,
               value if i % 2 == 0 or fits(name, value) else "NULL"]
              for i, value in enumerate(NUMBERS)])
    t.expect(f"SELECT count(*) AS different FROM (SELECT x FROM numbers UNION SELECT {other} FROM numbers)",
             ["different"], [[len(NUMBERS) + (len(numbers) < len(NUMBERS))]])
t.write()
