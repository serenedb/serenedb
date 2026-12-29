from sqllogic_gen import Test

t = Test("ST_Buffer of random closed lines, most of which cross themselves, checked by what it promises: the "
         "buffer covers the line, is at least as large as a circle, and its boundary lies at its distance.", seed=11)

rows = []
for number in range(600):
    size = t.rng.choice((5, 10, 40))
    corners = [(t.rng.randint(0, size), t.rng.randint(0, size)) for _ in range(t.rng.randint(3, 8))]
    line = ",".join(f"{x} {y}" for x, y in [*corners, corners[0]])
    rows.append(f"({number}, 'LINESTRING({line})')")
t.table("lines", "id INTEGER, line GEOMETRY")
t.insert("lines", rows)

t.section("The corners of the boundary lie at the distance, but for the 1% that a curve is allowed to be flatter.")
t.expect("SELECT radius, max(abs(ST_Distance(line, corner) / radius - 1)) < 0.011 AS at_the_distance FROM (SELECT radius, "
         "line, (ST_DumpPoints(ST_Buffer(line, radius))).geom AS corner FROM lines, (VALUES (0.1), (1), (5), (50)) "
         "r(radius)) s GROUP BY radius ORDER BY radius",
         ["radius", "at_the_distance"], [["0.1", "t"], ["1.0", "t"], ["5.0", "t"], ["50.0", "t"]])
t.expect("SELECT radius, count(*) FILTER (WHERE NOT ST_Covers(ST_Buffer(line, radius), line)) AS uncovered, count(*) "
         "FILTER (WHERE ST_Area(ST_Buffer(line, radius)) < 3.12 * radius * radius) AS too_small, count(*) FILTER "
         "(WHERE NOT ST_IsValid(ST_Buffer(line, radius))) AS invalid FROM lines, (VALUES (0.1), (1), (5), (50)) "
         "r(radius) GROUP BY radius ORDER BY radius",
         ["radius", "uncovered", "too_small", "invalid"],
         [["0.1", 0, 0, 0], ["1.0", 0, 0, 0], ["5.0", 0, 0, 0], ["50.0", 0, 0, 0]])

t.section("Corners that are cut or drawn out change nothing but the corners.")
t.expect("SELECT count(*) FILTER (WHERE NOT ST_Covers(ST_Buffer(line, 3.001), ST_Buffer(line, 3, 'join=bevel'))) AS "
         "bevel_outside, count(*) FILTER (WHERE ST_Area(ST_Buffer(line, 3, 'join=mitre')) < 0.999 * "
         "ST_Area(ST_Buffer(line, 3, 'join=bevel'))) AS mitre_smaller FROM lines",
         ["bevel_outside", "mitre_smaller"], [[0, 0]])

t.write()
