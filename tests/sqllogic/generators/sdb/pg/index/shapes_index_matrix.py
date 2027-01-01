import math

from sqllogic_gen import Test

t = Test("The index of a column of shapes finds what a scan of the table finds, "
         "for every predicate it answers, its negation and its combinations "
         "with words, and the nearest rows by every distance. Shapes of every "
         "type, empty and invalid ones, without numbers and without a value, in "
         "every range of coordinates.", seed=11)
rng = t.rng


def number(value):
    return repr(round(value, rng.choice([0, 1, 3, 9])))


class Plane:
    def __init__(self, scale, x=0, y=0):
        self.scale, self.x, self.y = scale, x, y

    def middle(self):
        return (self.x + rng.uniform(-1, 1) * self.scale,
                self.y + rng.uniform(-1, 1) * self.scale)

    def size(self):
        return self.scale * rng.choice([1e-5, 1e-3, 0.01, 0.1, 0.5, 2])

    def distance(self):
        return rng.choice([0, 1e-3, 0.05, 0.3, 1, 5]) * self.scale

    def around(self, middle, reach, angle):
        return (middle[0] + reach * math.cos(angle),
                middle[1] + reach * math.sin(angle))


class Globe:
    def __init__(self, span, x=0, y=0):
        self.span, self.x, self.y = span, x, y

    def fit(self, x, y):
        return (x + 180) % 360 - 180, max(-90, min(90, y))

    def middle(self):
        return self.fit(self.x + rng.uniform(-1, 1) * self.span,
                        self.y + rng.uniform(-0.5, 0.5) * self.span)

    def size(self):
        return self.span * rng.choice([1e-5, 1e-3, 0.01, 0.05, 0.15])

    def distance(self):
        return rng.choice([0, 10, 1000, 50000, 1e6, 5e6]) * rng.uniform(0.5, 1.5)

    def around(self, middle, reach, angle):
        return self.fit(middle[0] + reach * math.cos(angle),
                        middle[1] + reach * math.sin(angle))


class Extremes(Plane):
    def __init__(self):
        super().__init__(300)

    def distance(self):
        return rng.choice([0, 1e-7, 1, 100, 1e9, 1e200])

    def shape(self):
        x, y = rng.randint(-300, 300), rng.randint(-300, 300)
        size = rng.choice([1e-6, 1, 40, 1000, 1000, 1e9, 1e200])
        thin = size * 1e-9
        inner = size / 10
        return rng.choice([
            f"POINT({x} {y})",
            f"POINT({x + size!r} {y + size!r})",
            f"LINESTRING({x - size!r} {y}, {x + size!r} {y})",
            f"LINESTRING({x} {y - size!r}, {x} {y + size!r})",
            f"LINESTRING({x} {y}, {x + size!r} {y + size!r})",
            f"LINESTRING({x} {y}, {x} {y})",
            f"LINESTRING({', '.join([f'{x} {y}, {x + thin!r} {y}'] * 100)})",
            f"POLYGON({corners(x, y, x + size, y + size)})",
            f"POLYGON({corners(x - size, y - size, x + size, y + size)}, "
            f"{corners(x - inner, y - inner, x + inner, y + inner)})",
            f"POLYGON(({x} {y}, {x + size!r} {y + size!r}, "
            f"{x + size!r} {y + size + thin!r}, {x} {y + thin!r}, {x} {y}))",
            f"POLYGON(({x} {y}, {x + size!r} {y + size!r}, {x} {y + size!r}, "
            f"{x + size!r} {y}, {x} {y}))",
        ])


def corners(west, south, east, north):
    return (f"({west!r} {south!r}, {east!r} {south!r}, {east!r} {north!r}, "
            f"{west!r} {north!r}, {west!r} {south!r})")


def points(space, middle, reach, count):
    return ", ".join(pair(space.around(middle, reach * rng.uniform(0, 1),
                                       rng.uniform(0, 6.3))) for _ in range(count))


def pair(point):
    return f"{number(point[0])} {number(point[1])}"


def ring(space, middle, reach, count):
    corners = [pair(space.around(middle, reach * rng.uniform(0.6, 1),
                                 2 * math.pi * i / count)) for i in range(count)]
    return "(" + ", ".join(corners + corners[:1]) + ")"


KINDS = ["point"] * 4 + ["line"] * 2 + ["polygon"] * 3 + [
    "points", "lines", "polygons", "collection", "empty", "odd"]
EMPTY = ["POINT EMPTY", "POLYGON EMPTY", "GEOMETRYCOLLECTION EMPTY"]
ODD = ["POINT(nan nan)", "POINT(inf 0)", "LINESTRING(0 0, inf 1)",
       "LINESTRING(0 0, nan 1)", "POINT Z(1 1 nan)"]


def shape(space, odd=False, nested=False):
    if isinstance(space, Extremes):
        return space.shape()
    kind = rng.choice(KINDS)
    middle, reach, count = space.middle(), space.size(), rng.randint(3, 9)
    if kind == "line":
        return f"LINESTRING({points(space, middle, reach, count)})"
    if kind == "polygon":
        return f"POLYGON({ring(space, middle, reach, count)})"
    if kind == "points":
        return f"MULTIPOINT({points(space, middle, reach, count)})"
    if kind == "lines":
        return (f"MULTILINESTRING(({points(space, middle, reach, 2)}), "
                f"({points(space, middle, reach, 3)}))")
    if kind == "polygons":
        left = space.around(middle, 1.5 * reach, 0)
        right = space.around(middle, 1.5 * reach, 3.1)
        return (f"MULTIPOLYGON(({ring(space, left, reach, count)}), "
                f"({ring(space, right, reach, count)}))")
    if kind == "collection" and not nested:
        return (f"GEOMETRYCOLLECTION({shape(space, nested=True)}, "
                f"{shape(space, nested=True)})")
    if kind == "empty":
        return rng.choice(EMPTY)
    if kind == "odd" and odd:
        return rng.choice(ODD)
    return f"POINT({pair(middle)})"


RELATIONS = ["ST_Intersects", "ST_Contains", "ST_Within", "ST_Covers",
             "ST_CoveredBy", "ST_ContainsProperly", "ST_Crosses", "ST_Overlaps",
             "ST_Touches", "ST_Equals", "ST_Disjoint", "ST_3DIntersects",
             "ST_OrderingEquals"]
OPERATORS = ["&&", "~", "@", "~=", "=", "<>", "<<", "&<", "&>", ">>", "<<|",
             "&<|", "|&>", "|>>", "&&&", "~~", "@@", "~~=", "&/&", "@>>",
             "<<@", "~=="]
DISTANCES = ["ST_Distance", "<->", "<#>", "ST_3DDistance", "ST_MaxDistance",
             "ST_HausdorffDistance", "ST_FrechetDistance", "<<->>",
             "ST_3DMaxDistance"]
ON_GLOBE = ["ST_Intersects", "ST_Covers", "ST_CoveredBy"]
GLOBE_DISTANCES = ["ST_Distance", "<->", "ST_DistanceSphere",
                   "ST_Distance_Centroid"]


def call(name, left, right):
    return f"({left} {name} {right})" if not name.startswith("ST_") else (
        f"{name}({left}, {right})")


def compared(distance, limit):
    if rng.random() < 0.25:
        return f"{distance} BETWEEN {limit / 2!r}::FLOAT8 AND {limit!r}::FLOAT8"
    return f"{distance} {rng.choice(['<', '<=', '=', '>', '>=', '<>'])} {limit!r}::FLOAT8"


def sides(space, column, on_globe):
    type_name = "GEOGRAPHY" if on_globe else "GEOMETRY"
    constant = f"'{shape(space, odd=not on_globe)}'::{type_name}"
    return (column, constant) if rng.random() < 0.6 else (constant, column)


def predicates(space, column, on_globe):
    limit = space.distance() if on_globe or isinstance(space, Plane) else (
        rng.choice([0, 0.001, 0.1, 1, 10]))
    asked = (space, column, on_globe)
    for name in ON_GLOBE if on_globe else RELATIONS:
        yield call(name, *sides(*asked))
    for name in ["=", "<>"] if on_globe else OPERATORS:
        yield call(name, *sides(*asked))
    for name in GLOBE_DISTANCES if on_globe else DISTANCES:
        yield compared(call(name, *sides(*asked)), limit)
    within = ["ST_DWithin"] if on_globe else ["ST_DWithin", "ST_3DDWithin"]
    for name in within:
        left, right = sides(*asked)
        yield f"{name}({left}, {right}, {limit!r}::FLOAT8)"
    if on_globe:
        left, right = sides(*asked)
        yield (f"ST_Distance_Between({left}, {right}, {limit / 3!r}::FLOAT8, "
               f"{limit!r}::FLOAT8, false, true)")


FORMS = [("({0})", "({0})"), ("NOT ({0})", "NOT ({0})"),
         ("({0}) OR word @@ 'x'", "({0}) OR word = 'x'"),
         ("NOT (({0}) OR word @@ 'x')", "NOT (({0}) OR word = 'x')"),
         ("NOT (({0}) AND word @@ 'x')", "NOT (({0}) AND word = 'x')"),
         ("(NOT ({0})) OR word @@ 'x'", "(NOT ({0})) OR word = 'x'"),
         ("({0}) AND word @@ 'x'", "({0}) AND word = 'x'")]


def check(space, column, on_globe, rounds):
    for _ in range(rounds):
        for predicate in predicates(space, column, on_globe):
            for indexed, plain in rng.sample(FORMS, 2):
                t.same_rows(f"SELECT id FROM indexed WHERE {indexed.format(predicate)}",
                            f"SELECT id FROM plain WHERE {plain.format(predicate)}")


WHERES = [("", "")] * 4 + [
    ("WHERE id % 3 = 0",) * 2,
    ("WHERE id % 500 = 7",) * 2,
    ("WHERE word @@ 'x'", "WHERE word = 'x'"),
    ("WHERE word @@ 'y' AND id > 900", "WHERE word = 'y' AND id > 900"),
    ("WHERE NOT word @@ 'z'", "WHERE word <> 'z'")]


def check_nearest(space, column, on_globe, rounds):
    for _ in range(rounds):
        for name in GLOBE_DISTANCES if on_globe else DISTANCES:
            distance = call(name, *sides(space, column, on_globe))
            limit = rng.choice(["1", "5", "20", "3 OFFSET 7", "2000"])
            indexed, plain = (
                f"SELECT * FROM (SELECT id, {distance} AS d FROM {table} "
                f"{where} ORDER BY d, id LIMIT {limit})"
                for table, where in zip(["indexed_copies", "plain_copies"],
                                        rng.choice(WHERES)))
            t.same_rows(indexed, plain)


def copies(opclass):
    t.statement("CREATE TABLE plain_copies AS SELECT id + 700 * copy AS id, "
                "shape, word FROM plain, generate_series(0, 6) copies(copy)")
    t.statement("CREATE TABLE indexed_copies AS SELECT * FROM plain_copies")
    t.index("copies_idx", "indexed_copies", f"shape {opclass}, word words")
    for table in ["plain_copies", "indexed_copies"]:
        t.statement(f"DELETE FROM {table} WHERE id % 13 = 4")


def tables(space, type_name, opclass, odd=False):
    t.table("plain", f"id INTEGER, shape {type_name}, word TEXT")
    t.insert("plain", (
        f"({i}, " + ("NULL" if rng.random() < 0.05 else f"'{shape(space, odd)}'")
        + f", '{rng.choice('xyz')}')" for i in range(700)))
    t.statement("CREATE TABLE indexed AS SELECT * FROM plain")
    t.index("indexed_idx", "indexed", f"shape {opclass}, word words")
    copies(opclass)


t.dictionary("words", "keyword()")
FEW_CELLS = "geo (max_cells = 1)"
MANY_CELLS = "geo (max_cells = 60)"

PLANES = [Plane(1), Plane(300, 200, 200), Plane(2000, 391390, 5817855),
          Plane(1e-3), Plane(1e13)]
GLOBES = [Globe(0.1, 13.4, 52.5), Globe(20, 180, -10), Globe(2, 0, 88), Globe(180)]
for at, space in enumerate(PLANES):
    t.part()
    tables(space, "GEOMETRY", ["", FEW_CELLS, MANY_CELLS][at % 3], odd=True)
    t.section(f"GEOMETRY of the size {space.scale}.")
    check(space, "shape", False, 3)
    check_nearest(space, "shape", False, 6)
for at, space in enumerate(GLOBES):
    t.part()
    tables(space, "GEOGRAPHY", ["", FEW_CELLS, MANY_CELLS][at % 3])
    t.section(f"GEOGRAPHY of {space.span} degrees.")
    check(space, "shape", True, 9)
    check_nearest(space, "shape", True, 12)
    t.part()
    tables(space, "GEOMETRY", [MANY_CELLS, "", FEW_CELLS][at % 3])
    t.section(f"GEOMETRY of {space.span} degrees, asked on the plane and on the globe.")
    check(space, "shape", False, 1)
    check_nearest(space, "shape", False, 2)
    check(space, "shape::GEOGRAPHY", True, 6)
    check_nearest(space, "shape::GEOGRAPHY", True, 8)

for opclass in ["", FEW_CELLS, MANY_CELLS]:
    t.part()
    tables(Extremes(), "GEOMETRY", opclass)
    t.section(f"Slivers, contacts and shapes of very different sizes, indexed as "
              f"{opclass or 'a column'}.")
    check(Extremes(), "shape", False, 2)
    check_nearest(Extremes(), "shape", False, 4)

t.write()
