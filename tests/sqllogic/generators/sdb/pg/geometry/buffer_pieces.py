import math

from sqllogic_gen import Test

t = Test("ST_Buffer is the union of the pieces a buffer consists of: a strip beside every segment, a joint at every "
         "corner, on its outer side, and an end at both ends. One side of a line is the pieces on that side, cut along "
         "the line, without what lies behind it, and shrunk by a hair so that no two parts hang together along it. Lines that wind around themselves, sharp corners beside short segments "
         "and distances larger than the shape are where a shortcut would lose a part or add one.", seed=17)

LIMIT = 5
QUARTER = 8
LINES = 40


def turned(point, angle, length):
    return point[0] + length * math.cos(angle), point[1] + length * math.sin(angle)


def moved(point, by):
    return point[0] + by[0], point[1] + by[1]


def scattered():
    points = [(t.rng.uniform(0, 20), t.rng.uniform(0, 20)) for _ in range(t.rng.randint(2, 7))]
    return points, t.rng.uniform(0.3, 4)


def bent():
    radius, count, wobble = t.rng.uniform(1, 3), t.rng.randint(5, 14), t.rng.uniform(0, 0.2)
    sweep, start = t.rng.uniform(3, 6.2) * t.rng.choice((1, -1)), t.rng.uniform(0, 6)
    points = [turned((0, 0), start + sweep * at / count, radius * t.rng.uniform(1 - wobble, 1 + wobble))
              for at in range(count + 1)]
    return points, radius * t.rng.uniform(0.7, 2.5)


def jagged():
    points, angle = [(0, 0)], t.rng.uniform(0, 6)
    for _ in range(t.rng.randint(2, 8)):
        angle += t.rng.uniform(-3.1, 3.1)
        points.append(turned(points[-1], angle, t.rng.uniform(0.2, 5)))
    return points, t.rng.uniform(0.3, 3)


def ring():
    corners, start, low = t.rng.randint(3, 10), t.rng.uniform(0, 6), t.rng.uniform(1, 4)
    points = [turned((0, 0), start + math.tau * at / corners, t.rng.uniform(low, 5)) for at in range(corners)]
    if t.rng.random() < 0.5:
        points.reverse()
    return points + points[:1], t.rng.uniform(0.2, 5)


def tangle():
    size = t.rng.choice((4, 6, 20))
    points = [(t.rng.randint(0, size), t.rng.randint(0, size)) for _ in range(t.rng.randint(4, 7))]
    return points + points[:1], t.rng.choice((0.25, 1, 2.5, 5, 30))


def normal(a, b, side, radius):
    dx, dy = b[0] - a[0], b[1] - a[1]
    length = math.hypot(dx, dy)
    return -dy / length * side * radius, dx / length * side * radius


def arc(center, start, sweep, radius):
    steps = math.ceil(abs(sweep) / (math.pi / 2) * QUARTER)
    return [turned(center, start + sweep * at / steps, radius) for at in range(1, steps)]


def joint(a, b, c, sides, radius, join):
    u, v = (b[0] - a[0], b[1] - a[1]), (c[0] - b[0], c[1] - b[1])
    turn = math.atan2(u[0] * v[1] - u[1] * v[0], u[0] * v[0] + u[1] * v[1])
    back = abs(turn) > math.pi - 1e-9
    side = sides[0] if back else -1 if turn > 0 else 1
    if side not in sides or abs(turn) < 1e-9 or (back and join != "round"):
        return None
    first, last, half = normal(a, b, side, radius), normal(b, c, side, radius), abs(turn) / 2
    if join == "round":
        between = arc(b, math.atan2(first[1], first[0]), -side * 2 * half, radius)
    elif join == "bevel":
        between = []
    else:
        way = (first[0] + last[0]) / (2 * radius * math.cos(half)), (first[1] + last[1]) / (2 * radius * math.cos(half))
        ahead = min(1 / math.cos(half), LIMIT) * radius
        across = (radius - ahead * math.cos(half)) / math.sin(half)
        between = [(b[0] + way[0] * ahead + sign * way[1] * across, b[1] + way[1] * ahead - sign * way[0] * across)
                   for sign in (-side, side)]
    return [b, moved(b, first), *between, moved(b, last), b]


def ending(a, b, radius, cap):
    left, right = normal(a, b, 1, radius), normal(a, b, -1, radius)
    ahead = left[1], -left[0]
    between = arc(b, math.atan2(left[1], left[0]), -math.pi, radius) if cap == "round" else [
        moved(moved(b, left), ahead), moved(moved(b, right), ahead)]
    return None if cap == "flat" else [moved(b, left), *between, moved(b, right), moved(b, left)]


def pieces(points, radius, sides, join, cap="flat"):
    closes = len(points) > 3 and points[0] == points[-1]
    result = []
    for a, b in zip(points, points[1:]):
        low, high = normal(a, b, min(0, *sides), radius), normal(a, b, max(0, *sides), radius)
        result.append([moved(a, low), moved(b, low), moved(b, high), moved(a, high), moved(a, low)])
    corners = list(zip(points, points[1:], points[2:]))
    if closes:
        corners.append((points[-2], points[0], points[1]))
    else:
        result += [ending(points[1], points[0], radius, cap), ending(points[-2], points[-1], radius, cap)]
    return [piece for piece in result + [joint(*corner, sides, radius, join) for corner in corners] if piece]


def marks(points, side):
    """A point beside every stretch of the line between two crossings, on the given side."""
    result = []
    segments = list(zip(points, points[1:]))
    for a, b in segments:
        d = b[0] - a[0], b[1] - a[1]
        size = d[0] ** 2 + d[1] ** 2
        cuts = {0, 1}
        for c, e in segments:
            f = e[0] - c[0], e[1] - c[1]
            slope = d[0] * f[1] - d[1] * f[0]
            cuts |= {((p[0] - a[0]) * d[0] + (p[1] - a[1]) * d[1]) / size for p in (c, e)}
            if slope != 0:
                cuts.add(((c[0] - a[0]) * f[1] - (c[1] - a[1]) * f[0]) / slope)
        cuts = sorted(cut for cut in cuts if 0 <= cut <= 1)
        for low, high in zip(cuts, cuts[1:]):
            if (high - low) ** 2 * size > 1e-6:
                middle = (low + high) / 2
                result.append(moved((a[0] + middle * d[0], a[1] + middle * d[1]), normal(a, b, side, 1e-4)))
    return result


def text(points, digits=6):
    return "(" + ",".join(f"{x:.{digits}g} {y:.{digits}g}" for x, y in points) + ")"


def polygons(shapes):
    return "ST_GeomFromText('GEOMETRYCOLLECTION(" + ",".join(f"POLYGON({text(shape)})" for shape in shapes) + ")')"


def drawn(kind):
    while True:
        points, radius = kind()
        points, radius = [(round(x, 3), round(y, 3)) for x, y in points], round(radius, 2)
        if all(a != b for a, b in zip(points, points[1:])):
            return points, radius


ALL = (1, -1)
STYLES = {
    "round": (ALL, "round", "round"),
    "flat": (ALL, "round", "flat"),
    "square": (ALL, "round", "square"),
    "flat and bevelled": (ALL, "bevel", "flat"),
    "round and bevelled": (ALL, "bevel", "round"),
    "flat and mitred": (ALL, "mitre", "flat"),
    "left": ((1,), "round", "flat"),
    "right": ((-1,), "round", "flat"),
    "right and bevelled": ((-1,), "bevel", "flat"),
    "left and mitred": ((1,), "mitre", "flat"),
}
COLUMNS = ["style", "shapes", "with_a_difference", "invalid"]
CHECK = ("SELECT style, count(*) AS shapes, count(*) FILTER (WHERE ST_Area(ST_SymDifference(buffer, whole)) > 0.01 * "
         "ST_Area(whole)) AS with_a_difference, count(*) FILTER (WHERE NOT ST_IsValid(buffer)) AS invalid FROM ({}) s "
         "GROUP BY style ORDER BY style")

for number, kind in enumerate((scattered, bent, jagged, ring, tangle)):
    t.part()
    t.section(f"Lines that are {kind.__name__}.")
    rows = []
    for at in range(LINES):
        points, radius = drawn(kind)
        for style, (sides, join, cap) in STYLES.items():
            options = f"quad_segs={QUARTER} join={join} mitre_limit={LIMIT} " + (
                f"endcap={cap}" if len(sides) == 2 else "side=" + ("left" if sides[0] == 1 else "right"))
            rows.append(f"('{style}', 'LINESTRING{text(points)}', {radius}, '{options}', "
                        f"{polygons(pieces(points, radius, sides, join, cap))}, "
                        f"{'NULL' if len(sides) == 2 else chr(39) + 'MULTIPOINT' + text(marks(points, sides[0]), 10) + chr(39)})")
    t.table("drawn", "style VARCHAR, line GEOMETRY, radius DOUBLE, options VARCHAR, pieces GEOMETRY, near GEOMETRY")
    t.insert("drawn", rows, 50)
    t.expect(CHECK.format("SELECT style, ST_Buffer(line, radius, options) AS buffer, ST_UnaryUnion(pieces) AS whole "
                          "FROM drawn WHERE near IS NULL"),
             COLUMNS, [[style, LINES, 0, 0] for style in sorted(STYLES) if len(STYLES[style][0]) == 2])
    t.expect(CHECK.format("SELECT style, ST_Buffer(line, radius, options) AS buffer, (SELECT ST_Union(part) FROM "
                          "(SELECT (ST_Dump(ST_Split(ST_Buffer(ST_UnaryUnion(pieces), -0.00001, 'join=mitre'), "
                          "line))).geom AS part) parts WHERE "
                          "ST_Intersects(part, near)) AS whole FROM drawn WHERE near IS NOT NULL"),
             COLUMNS, [[style, LINES, 0, 0] for style in sorted(STYLES) if len(STYLES[style][0]) == 1])
    t.statement("DROP TABLE drawn")

t.write()
