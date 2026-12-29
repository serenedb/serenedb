import math

from sqllogic_gen import Test

t = Test("The index of a column of shapes finds what a scan of the table finds, "
         "for every predicate it answers, its negation and its combinations "
         "with words. Shapes of every type, empty and invalid ones, without "
         "numbers and without a value, in every range of coordinates.", seed=11)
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


def predicates(space, column, on_globe):
    type_name = "GEOGRAPHY" if on_globe else "GEOMETRY"
    limit = space.distance() if on_globe or isinstance(space, Plane) else (
        rng.choice([0, 0.001, 0.1, 1, 10]))

    def sides():
        constant = f"'{shape(space, odd=not on_globe)}'::{type_name}"
        return (column, constant) if rng.random() < 0.6 else (constant, column)

    for name in ON_GLOBE if on_globe else RELATIONS:
        yield call(name, *sides())
    for name in ["=", "<>"] if on_globe else OPERATORS:
        yield call(name, *sides())
    for name in GLOBE_DISTANCES if on_globe else DISTANCES:
        yield compared(call(name, *sides()), limit)
    within = ["ST_DWithin"] if on_globe else ["ST_DWithin", "ST_3DDWithin"]
    for name in within:
        left, right = sides()
        yield f"{name}({left}, {right}, {limit!r}::FLOAT8)"
    if on_globe:
        left, right = sides()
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


def tables(space, type_name, dictionary, odd=False):
    t.table("plain", f"id INTEGER, shape {type_name}, word TEXT")
    t.insert("plain", (
        f"({i}, " + ("NULL" if rng.random() < 0.05 else f"'{shape(space, odd)}'")
        + f", '{rng.choice('xyz')}')" for i in range(700)))
    t.statement("CREATE TABLE indexed AS SELECT * FROM plain")
    t.index("indexed_idx", "indexed", f"shape {dictionary}, word words")


t.dictionary("words", "keyword()")
t.dictionary("few_cells", "encode_geojson(max_cells := 3, min_level := 1, level_mod := 3)")
t.dictionary("many_cells", "encode_geojson(max_cells := 60, max_level := 30, "
             "optimize_for_space := true)")

PLANES = [Plane(1), Plane(300, 200, 200), Plane(2000, 391390, 5817855),
          Plane(1e-3), Plane(1e13)]
GLOBES = [Globe(0.1, 13.4, 52.5), Globe(20, 180, -10), Globe(2, 0, 88), Globe(180)]
for at, space in enumerate(PLANES):
    t.part()
    tables(space, "GEOMETRY", ["", "few_cells", "many_cells"][at % 3], odd=True)
    t.section(f"GEOMETRY of the size {space.scale}.")
    check(space, "shape", False, 3)
for at, space in enumerate(GLOBES):
    t.part()
    tables(space, "GEOGRAPHY", ["", "few_cells", "many_cells"][at % 3])
    t.section(f"GEOGRAPHY of {space.span} degrees.")
    check(space, "shape", True, 9)
    t.part()
    tables(space, "GEOMETRY", ["many_cells", "", "few_cells"][at % 3])
    t.section(f"GEOMETRY of {space.span} degrees, asked on the plane and on the globe.")
    check(space, "shape", False, 1)
    check(space, "shape::GEOGRAPHY", True, 6)

t.write()
