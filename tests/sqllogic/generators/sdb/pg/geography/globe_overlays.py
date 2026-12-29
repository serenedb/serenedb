import math

from sqllogic_gen import Test

RADIUS = 6371
SIZES = (100, 1000, 3000, 6000)

t = Test("ST_Intersection and ST_Buffer of geographies, checked by what they promise: random stars all over the "
         "globe share exactly the places that lie in both, and the boundary of a buffer lies at its distance.", seed=7)


def ahead(place, arc, bearing):
    longitude, latitude = map(math.radians, place)
    up = (math.cos(latitude) * math.cos(longitude), math.cos(latitude) * math.sin(longitude), math.sin(latitude))
    east = (-math.sin(longitude), math.cos(longitude), 0)
    north = (-math.sin(latitude) * math.cos(longitude), -math.sin(latitude) * math.sin(longitude), math.cos(latitude))
    x, y, z = (math.cos(arc) * up[axis] + math.sin(arc) * (math.sin(bearing) * east[axis] +
                                                            math.cos(bearing) * north[axis]) for axis in range(3))
    return math.degrees(math.atan2(y, x)), math.degrees(math.atan2(z, math.hypot(x, y)))


def star(center, size):
    corners = t.rng.randint(3, 12)
    start = t.rng.uniform(0, 2 * math.pi)
    ring = [ahead(center, size * t.rng.uniform(0.3, 1) / RADIUS,
                  start + (corner + t.rng.uniform(-0.35, 0.35)) * 2 * math.pi / corners) for corner in range(corners)]
    return "((" + ",".join(f"{x:.6f} {y:.6f}" for x, y in [*ring, ring[0]]) + "))"


def beside(center, size, most):
    return ahead(center, size * t.rng.uniform(0, most) / RADIUS, t.rng.uniform(0, 2 * math.pi))


rows, points = [], []
for number in range(400):
    middle = (t.rng.choice((t.rng.uniform(-180, 180), 180, -179.5, 0)),
              t.rng.choice((math.degrees(math.asin(t.rng.uniform(-1, 1))), 90, -89.5, t.rng.uniform(-10, 10))))
    size = SIZES[number % len(SIZES)]
    other = min(size * t.rng.choice((0.3, 1, 1.5)), 9000)
    rows.append(f"({number}, {size}, 'POLYGON{star(middle, size)}', "
                f"'POLYGON{star(beside(middle, size, 1.2), other)}')")
    points.extend("({}, 'POINT({:.6f} {:.6f})')".format(number, *beside(middle, size, 1.1)) for _ in range(20))

t.section("Stars all over the globe, over its poles and its date line, and points around them.")
t.table("stars", "id INTEGER, size INTEGER, a GEOGRAPHY, b GEOGRAPHY")
t.table("places", "id INTEGER, place GEOGRAPHY")
t.insert("stars", rows)
t.insert("places", points, chunk=1000)
t.statement("CREATE TABLE shared AS SELECT id, size, a, b, ST_Intersection(a, b) AS c FROM stars")

t.section("A place is in what two stars share when it is in both of them, and no other place is.")
t.expect("SELECT count(*) AS places, count(*) FILTER (WHERE ST_Covers(c, place) <> (ST_Covers(a, place) AND "
         "ST_Covers(b, place))) AS wrong FROM shared JOIN places USING (id)", ["places", "wrong"], [[8000, 0]])
t.expect("SELECT count(*) FILTER (WHERE NOT ST_IsEmpty(c)) > 300 AS most_meet, max(abs(ST_Area(c) - "
         "ST_Area(ST_Intersection(b, a)))) < 1 AS either_way, count(*) FILTER (WHERE ST_Area(c) > 1.001 * "
         "least(ST_Area(a), ST_Area(b))) AS too_large FROM shared", ["most_meet", "either_way", "too_large"],
         [["t", "t", 0]])

t.section("The boundary of a buffer lies at its distance, inside and out.")
t.expect("SELECT radius, max(abs(ST_Distance(a, corner) / radius - 1)) < 0.011 AS at_the_distance FROM (SELECT radius, "
         "a, (ST_DumpPoints(ST_Buffer(a, radius)::GEOMETRY)).geom::GEOGRAPHY AS corner FROM stars, "
         "(VALUES (100), (10000), (500000)) r(radius) WHERE id < 60 AND size < 6000) s GROUP BY 1 ORDER BY 1",
         ["radius", "at_the_distance"], [[100, "t"], [10000, "t"], [500000, "t"]])
t.expect("SELECT count(*) FILTER (WHERE NOT ST_Covers(ST_Buffer(a, 1000), a)) AS uncovered, count(*) FILTER (WHERE NOT "
         "ST_Covers(a, ST_Buffer(a, -1000))) AS outside FROM stars WHERE id < 60 AND size < 6000",
         ["uncovered", "outside"], [[0, 0]])

t.write()
