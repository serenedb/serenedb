import struct

from sqllogic_gen import Test

NULL_SHAPE, POINT, POLYLINE, POLYGON, MULTIPOINT, POINTZ, POLYLINEZ, POINTM = 0, 1, 3, 5, 8, 11, 13, 21
NO_MEASURE = -1e39


def header(shape_type, words, bounds):
    return (struct.pack(">7i", 9994, 0, 0, 0, 0, 0, words) +
            struct.pack("<2i8d", 1000, shape_type, *bounds, 0, 0, 0, 0))


def coordinates(points):
    return b"".join(struct.pack("<2d", *point) for point in points)


def null():
    return struct.pack("<i", NULL_SHAPE)


def point(x, y):
    return struct.pack("<i2d", POINT, x, y)


def multipoint(points):
    return struct.pack("<i4di", MULTIPOINT, 0, 0, 0, 0, len(points)) + coordinates(points)


def with_parts(shape_type, rings):
    starts, points = [], []
    for ring in rings:
        starts.append(len(points))
        points += ring
    return (struct.pack("<i4d2i", shape_type, 0, 0, 0, 0, len(rings), len(points)) +
            struct.pack(f"<{len(starts)}i", *starts) + coordinates(points))


def with_axes(shape_type, lines, *axes):
    out = with_parts(shape_type, [[vertex[:2] for vertex in line] for line in lines])
    for axis in axes:
        values = [vertex[axis] for line in lines for vertex in line]
        out += struct.pack(f"<{2 + len(values)}d", min(values), max(values), *values)
    return out


def shapefile(shape_type, contents, bounds=(0, 0, 0, 0)):
    records, index = b"", b""
    for number, content in enumerate(contents, 1):
        index += struct.pack(">2i", (100 + len(records)) // 2, len(content) // 2)
        records += struct.pack(">2i", number, len(content) // 2) + content
    return (header(shape_type, (100 + len(records)) // 2, bounds) + records,
            header(shape_type, 50 + 4 * len(contents), bounds) + index)


def dbf(fields, rows):
    record_size = 1 + sum(width for _, _, width, _ in fields)
    out = struct.pack("<4sIHH20x", b"\x03\x7d\x01\x01", len(rows), 32 + 32 * len(fields) + 1,
                      record_size)
    for name, kind, width, decimals in fields:
        name = name if isinstance(name, bytes) else name.encode()
        out += struct.pack("<11sc4x2B14x", name, kind.encode(), width, decimals)
    out += b"\x0d"
    for row in rows:
        deleted = row is not None and row[0] == DELETED
        out += b"*" if deleted else b" "
        out += b"".join(value.ljust(width)
                        for value, (_, _, width, _) in zip(row[1:] if deleted else row, fields))
    return out


def octal(data):
    return "".join(f"\\{byte:03o}" for byte in data)


t = Test("read_shapefile and shapefile_metadata read every shape type, attribute type, "
         "NULL marker and encoding of the shapefiles they support, one file or many.")
t.control("substitution on")


CHUNK = 16384
DELETED = object()


def write(name, data):
    for start in range(0, max(len(data), 1), CHUNK):
        redirect = ">" if start == 0 else ">>"
        t.statement(f"printf '{octal(data[start:start + CHUNK])}' {redirect} $__TEST_DIR__/{name}",
                    kind="system ok")


def rewrite(name, data):
    write("new", data)
    t.statement(f"cd $__TEST_DIR__ && touch -r {name} new && mv new {name}", kind="system ok")


def write_shapefile(base, shape_type, contents, fields, rows, bounds=(0, 0, 0, 0),
                    extensions=("shp", "shx", "dbf")):
    shp, shx = shapefile(shape_type, contents, bounds)
    write(f"{base}.{extensions[0]}", shp)
    write(f"{base}.{extensions[1]}", shx)
    write(f"{base}.{extensions[2]}", dbf(fields, rows))


def read(base, columns, rest=""):
    return f"SELECT {columns} FROM read_shapefile('${{__TEST_DIR__}}/{base}.shp'{rest}) ORDER BY n"


N = ("n", "N", 4, 0)

t.section("Attributes of every type, their NULL markers, and points with a NULL shape between them.")
write_shapefile(
    "pts", POINT, [point(1, 2), null(), point(3.5, -4)],
    [N, ("name", "C", 10, 0), ("id", "N", 4, 0), ("big", "N", 18, 0), ("val", "N", 12, 3),
     ("f", "F", 8, 2), ("d", "D", 8, 0), ("l", "L", 1, 0)],
    [[b"1", b"alpha", b"1", b"123456789012345678", b"2.500", b"+1.25", b"20240229", b"T"],
     [b"2", b"", b"****", b"", b"", b"", b"00000000", b"?"],
     [b"3", b"  caf\xe9", b"-3", b"1.5e3", b"-0.125", b"*", b"", b"y"]],
    bounds=(1, -4, 3.5, 2))
t.expect(read("pts", "n, name, id, big, val, f, d, l, ST_AsText(geom) AS geom"),
         ["n", "name", "id", "big", "val", "f", "d", "l", "geom"],
         [[1, "alpha", 1, 123456789012345678, 2.5, 1.25, "2024-02-29", "t", "POINT(1 2)"],
          [2, "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"],
          [3, "café", -3, 1500, -0.125, "NULL", "NULL", "t", "POINT(3.5 -4)"]])
t.expect("SELECT typeof(n) AS n, typeof(name) AS name, typeof(id) AS id, typeof(big) AS big, "
         "typeof(val) AS val, typeof(f) AS f, typeof(d) AS d, typeof(l) AS l "
         "FROM read_shapefile('${__TEST_DIR__}/pts.shp') LIMIT 1",
         ["n", "name", "id", "big", "val", "f", "d", "l"],
         [["INTEGER", "VARCHAR", "INTEGER", "BIGINT", "DOUBLE", "DOUBLE", "DATE", "BOOLEAN"]])
t.expect("SELECT count(*) AS c FROM '${__TEST_DIR__}/pts.shp'", ["c"], [[3]])

t.section("A number may have a sign, an exponent and zeros after the point, whatever the width of its field.")
NUMBERS = [N, ("small", "N", 9, 0), ("big", "N", 18, 0), ("real", "N", 19, 3)]
write_shapefile("numbers", POINT, [point(0, 0)] * 4, NUMBERS,
                [[b"1", b"1e5", b"1e5", b"1e5"], [b"2", b"2.000", b"-2.000", b"2.5"],
                 [b"3", b"+7", b"1.5e3", b"1e-3"], [b"4", b"999999999", b"999999999999999999", b"-.5"]])
t.expect(read("numbers", "n, small, big, real"), ["n", "small", "big", "real"],
         [[1, 100000, 100000, 100000], [2, 2, -2, 2.5], [3, 7, 1500, 0.001], [4, 999999999, 999999999999999999, -0.5]])

t.section("Anything else in a field of numbers is an error, in a query that reads the field.")
for name, field, text, error in (
    ("letters", "small", "abc", 'invalid number "abc" in field "small"'),
    ("two", "small", "1 2", 'invalid number "1 2" in field "small"'),
    ("fraction", "small", "1.7", 'invalid number "1.7" in field "small"'),
    ("large", "small", "3e9", 'number "3e9" in field "small" is out of range'),
    ("long", "big", "9e30", 'number "9e30" in field "big" is out of range'),
    ("infinite", "real", "1.7e400", 'number "1.7e400" in field "real" is out of range'),
    ("no_real", "real", "x", 'invalid number "x" in field "real"'),
):
    write_shapefile(f"number_{name}", POINT, [point(0, 0)], NUMBERS,
                    [[b"1", *(text.encode() if field == other else b"" for other in ("small", "big", "real"))]])
    t.expect(read(f"number_{name}", "n"), ["n"], [[1]])
    t.error(read(f"number_{name}", f"n, {field}"), error)

t.section("Lines of one part and of several.")
write_shapefile("lines", POLYLINE,
                [with_parts(POLYLINE, [[(0, 0), (1, 1)]]),
                 with_parts(POLYLINE, [[(0, 0), (1, 1)], [(2, 2), (3, 3), (4, 4)]])],
                [N], [[b"1"], [b"2"]])
t.expect(read("lines", "n, ST_AsText(geom) AS geom"), ["n", "geom"],
         [[1, "LINESTRING(0 0,1 1)"],
          [2, "MULTILINESTRING((0 0,1 1),(2 2,3 3,4 4))"]])

t.section("Polygons: a clockwise ring starts a polygon, the others are holes of the ring around them or, "
          "outside of all, polygons too.")
square = [(0, 0), (0, 4), (4, 4), (4, 0), (0, 0)]
hole = [(1, 1), (2, 1), (2, 2), (1, 2), (1, 1)]
far = [(10, 10), (10, 11), (11, 11), (11, 10), (10, 10)]
stray = [(20, 20), (21, 20), (21, 21), (20, 21), (20, 20)]
write_shapefile("polys", POLYGON,
                [with_parts(POLYGON, [square]),
                 with_parts(POLYGON, [square, hole]),
                 with_parts(POLYGON, [square, hole, far]),
                 with_parts(POLYGON, [stray, square, far]),
                 with_parts(POLYGON, [hole])],
                [N], [[b"1"], [b"2"], [b"3"], [b"4"], [b"5"]])
square_wkt = "(0 0,0 4,4 4,4 0,0 0)"
hole_wkt = "(1 1,2 1,2 2,1 2,1 1)"
far_wkt = "(10 10,10 11,11 11,11 10,10 10)"
stray_wkt = "(20 20,21 20,21 21,20 21,20 20)"
t.expect(read("polys", "n, ST_AsText(geom) AS geom"), ["n", "geom"],
         [[1, f"POLYGON({square_wkt})"],
          [2, f"POLYGON({square_wkt},{hole_wkt})"],
          [3, f"MULTIPOLYGON(({square_wkt},{hole_wkt}),({far_wkt}))"],
          [4, f"MULTIPOLYGON(({stray_wkt}),({square_wkt}),({far_wkt}))"],
          [5, f"POLYGON({hole_wkt})"]])

t.section("A hole goes into the ring around it, wherever it stands in the file, also when it touches that ring with "
          "every vertex.")
far_hole = [(10.2, 10.2), (10.4, 10.2), (10.4, 10.4), (10.2, 10.4), (10.2, 10.2)]
island = [(1.2, 1.2), (1.2, 1.4), (1.4, 1.4), (1.4, 1.2), (1.2, 1.2)]
touching = [(2, 0), (4, 2), (2, 4), (0, 2), (2, 0)]
write_shapefile("holes", POLYGON,
                [with_parts(POLYGON, [hole, square]),
                 with_parts(POLYGON, [square, far, hole, far_hole]),
                 with_parts(POLYGON, [square, hole, island]),
                 with_parts(POLYGON, [touching, far, square])],
                [N], [[b"1"], [b"2"], [b"3"], [b"4"]])
far_hole_wkt = "(10.2 10.2,10.4 10.2,10.4 10.4,10.2 10.4,10.2 10.2)"
island_wkt = "(1.2 1.2,1.2 1.4,1.4 1.4,1.4 1.2,1.2 1.2)"
t.expect(read("holes", "n, ST_AsText(geom) AS geom"), ["n", "geom"],
         [[1, f"POLYGON({square_wkt},{hole_wkt})"],
          [2, f"MULTIPOLYGON(({square_wkt},{hole_wkt}),({far_wkt},{far_hole_wkt}))"],
          [3, f"MULTIPOLYGON(({square_wkt},{hole_wkt}),({island_wkt}))"],
          [4, f"MULTIPOLYGON(({far_wkt}),({square_wkt},(2 0,4 2,2 4,0 2,2 0)))"]])

t.section("When no ring runs clockwise, what lies in what tells polygons from holes. Hundreds of holes after all "
          "the polygons find theirs.")


def box(x, y, size, clockwise):
    ring = [(x, y), (x, y + size), (x + size, y + size), (x + size, y), (x, y)]
    return ring if clockwise else ring[::-1]


def wkt(ring):
    return "(" + ",".join(f"{x:g} {y:g}" for x, y in ring) + ")"


nested = [box(4, 4, 2, False), box(20, 0, 3, False), box(0, 0, 10, False), box(2, 2, 6, False), box(21, 1, 1, False)]
cells = [(4 * (at % 20), 4 * (at // 20)) for at in range(200)]
write_shapefile("nested", POLYGON,
                [with_parts(POLYGON, nested),
                 with_parts(POLYGON, [box(x, y, 3, True) for x, y in cells] +
                            [box(x + 1, y + 1, 1, False) for x, y in reversed(cells)])],
                [N], [[b"1"], [b"2"]])
t.expect(read("nested", "n, ST_AsText(geom) AS geom") .replace("ORDER", "WHERE n = 1 ORDER"), ["n", "geom"],
         [[1, f"MULTIPOLYGON(({wkt(nested[0])}),({wkt(nested[1])},{wkt(nested[4])}),({wkt(nested[2])},{wkt(nested[3])}))"]])
t.expect(read("nested", "ST_NumGeometries(geom) AS parts, ST_Area(geom) AS area, ST_IsValid(geom) AS valid, "
                        "ST_NRings(geom) AS rings").replace("ORDER", "WHERE n = 2 ORDER"),
         ["parts", "area", "valid", "rings"], [[200, 1600, "t", 400]])

t.section("Shapes with heights and measures. A measure below -1e38 stands for none.")
write_shapefile("pointz", POINTZ,
                [struct.pack("<i4d", POINTZ, 1, 2, 3, 4), struct.pack("<i4d", POINTZ, 1, 2, 3, NO_MEASURE),
                 struct.pack("<i3d", POINTZ, 1, 2, 3)], [N], [[b"1"], [b"2"], [b"3"]])
t.expect(read("pointz", "n, ST_AsText(geom) AS geom"), ["n", "geom"],
         [[1, "POINT ZM (1 2 3 4)"], [2, "POINT Z (1 2 3)"], [3, "POINT Z (1 2 3)"]])
write_shapefile("linez", POLYLINEZ,
                [with_axes(POLYLINEZ, [[(0, 0, 5, 7), (1, 1, 6, 8)]], 2, 3),
                 with_axes(POLYLINEZ, [[(0, 0, 5), (1, 1, 6)], [(2, 2, 7), (3, 3, 8)]], 2)],
                [N], [[b"1"], [b"2"]])
t.expect(read("linez", "n, ST_AsText(geom) AS geom"), ["n", "geom"],
         [[1, "LINESTRING ZM (0 0 5 7,1 1 6 8)"],
          [2, "MULTILINESTRING Z ((0 0 5,1 1 6),(2 2 7,3 3 8))"]])
write_shapefile("pointm", POINTM, [struct.pack("<i3d", POINTM, 1, 2, 9)], [N], [[b"1"]])
t.expect(read("pointm", "n, ST_AsText(geom) AS geom"), ["n", "geom"], [[1, "POINT M (1 2 9)"]])

t.section("Multipoints, also without points.")
write_shapefile("mpts", MULTIPOINT, [multipoint([(1, 2), (3, 4)]), multipoint([])],
                [N], [[b"1"], [b"2"]])
t.expect(read("mpts", "n, ST_AsText(geom) AS geom"), ["n", "geom"],
         [[1, "MULTIPOINT((1 2),(3 4))"], [2, "MULTIPOINT EMPTY"]])

t.section("A file of NULL shapes.")
write_shapefile("nulls", NULL_SHAPE, [null(), null()], [N], [[b"1"], [b"2"]])
t.expect(read("nulls", "n, geom IS NULL AS missing"), ["n", "missing"], [[1, "t"], [2, "t"]])

t.section("More shapes than one output chunk takes, read whole, only as shapes, or only as attributes.")
COUNT = 2100
write_shapefile("many", POINT, [point(i, -i) for i in range(1, COUNT + 1)], [N],
                [[str(i).encode()] for i in range(1, COUNT + 1)])
many = "read_shapefile('${__TEST_DIR__}/many.shp')"
t.expect(f"SELECT count(*) AS c, sum(n) AS s FROM {many}", ["c", "s"],
         [[COUNT, COUNT * (COUNT + 1) // 2]])
t.expect(f"SELECT count(geom) AS c FROM {many}", ["c"], [[COUNT]])
t.expect(f"SELECT count(*) AS c FROM {many}", ["c"], [[COUNT]])
t.expect(f"SELECT n, ST_AsText(geom) AS geom FROM {many} WHERE n IN (1, 2048, 2049, {COUNT}) ORDER BY n",
         ["n", "geom"],
         [[i, f"POINT({i} -{i})"] for i in (1, 2048, 2049, COUNT)])

t.section("An inverted index over a view of the file fetches the rows it finds from the file.")
t.statement(f"CREATE VIEW shp_rows AS SELECT * FROM {many}")
t.statement("CREATE INDEX shp_idx ON shp_rows USING inverted(n)")
t.expect("SELECT n, ST_AsText(geom) AS geom FROM shp_idx WHERE n IN (1, 2048, 2049, 2100) ORDER BY n",
         ["n", "geom"], [[i, f"POINT({i} -{i})"] for i in (1, 2048, 2049, COUNT)])
t.expect("SELECT count(*) AS c FROM ((SELECT * FROM shp_rows EXCEPT SELECT * FROM shp_idx) UNION ALL "
         "(SELECT * FROM shp_idx EXCEPT SELECT * FROM shp_rows))", ["c"], [[0]])
t.expect(f"SELECT n FROM shp_idx WHERE n IN (1, 2048, 2049, {COUNT}) AND geom && ST_MakeEnvelope(2, -2048, 2048, -2) "
         "ORDER BY n", ["n"], [[2048]])
t.statement("DROP VIEW shp_rows CASCADE")

t.section("The other columns of the rows that the index finds are filtered too.")
write_shapefile("shrinks", POINT, [point(i, i) for i in range(1, 6)], [N, ("m", "N", 4, 0)],
                [[str(i).encode(), str(i % 3).encode()] for i in range(1, 6)])
t.statement("CREATE VIEW shrinking AS SELECT * FROM read_shapefile('${__TEST_DIR__}/shrinks.shp')")
t.statement("CREATE INDEX shrinking_idx ON shrinking USING inverted(n)")
t.expect("SELECT n, m, ST_AsText(geom) AS geom FROM shrinking_idx WHERE n >= 2 AND m = 2 ORDER BY n",
         ["n", "m", "geom"], [[2, 2, "POINT(2 2)"], [5, 2, "POINT(5 5)"]])

t.section("When other content of the same size and time takes the place of the file, the index finds only the rows "
          "that are still there: here the third is marked as deleted, and the header leaves out the last.")
found = "SELECT n, ST_AsText(geom) AS geom FROM shrinking_idx WHERE n IN (2, 3, 5) ORDER BY n"
t.expect(found, ["n", "geom"], [[2, "POINT(2 2)"], [3, "POINT(3 3)"], [5, "POINT(5 5)"]])
rewrite("shrinks.dbf", dbf([N, ("m", "N", 4, 0)], [[*([DELETED] if i == 3 else []), str(i).encode(), str(i % 3).encode()]
                                                   for i in range(1, 6)]))
shx = shapefile(POINT, [point(i, i) for i in range(1, 6)])[1]
rewrite("shrinks.shx", header(POINT, 50 + 4 * 4, (0, 0, 0, 0)) + shx[100:])
t.expect(found, ["n", "geom"], [[2, "POINT(2 2)"]])

t.section("A file of another size makes the index out of date.")
write_shapefile("shrinks", POINT, [point(i, i * 10) for i in range(1, 8)], [N, ("m", "N", 4, 0)],
                [[str(i * 10).encode(), b"1"] for i in range(1, 8)])
t.error(found, 'index "shrinking_idx" is out of date: file ".*/shrinks.shp" changed')
t.statement("REINDEX INDEX shrinking_idx")
t.expect("SELECT n, ST_AsText(geom) AS geom FROM shrinking_idx WHERE n = 20", ["n", "geom"], [[20, "POINT(2 20)"]])
t.statement("DROP VIEW shrinking CASCADE")

t.section("A .dbf with fewer records than shapes gives the rest no attributes.")
write_shapefile("fewer", POINT, [point(1, 1), point(2, 2), point(3, 3)], [N, ("v", "N", 4, 0)],
                [[b"1", b"10"], [b"2", b"20"]])
t.expect("SELECT v, ST_AsText(geom) AS geom FROM read_shapefile('${__TEST_DIR__}/fewer.shp') "
         "ORDER BY ST_X(geom)",
         ["v", "geom"], [[10, "POINT(1 1)"], [20, "POINT(2 2)"], ["NULL", "POINT(3 3)"]])

t.section("A row marked as deleted is left out, and a file without a .dbf has only shapes.")
write_shapefile("deleted", POINT, [point(1, 1), point(2, 2), point(3, 3)], [N],
                [[b"1"], [DELETED, b"2"], [b"3"]])
t.expect(read("deleted", "n, ST_AsText(geom) AS geom, file_row_number AS row"), ["n", "geom", "row"],
         [[1, "POINT(1 1)", 0], [3, "POINT(3 3)", 2]])
t.statement("rm $__TEST_DIR__/deleted.dbf", kind="system ok")
t.expect("SELECT * REPLACE (ST_AsText(geom) AS geom) FROM read_shapefile('${__TEST_DIR__}/deleted.shp') "
         "ORDER BY geom", ["geom"], [["POINT(1 1)"], ["POINT(2 2)"], ["POINT(3 3)"]])

t.section("The .prj names the coordinate system.")
write_shapefile("berlin", POINT, [point(13.4, 52.5)], [N], [[b"1"]])
write("berlin.prj", b'GEOGCS["GCS_WGS_1984",DATUM["D_WGS_1984",SPHEROID["WGS_1984",6378137.0,298.257223563]],'
      b'PRIMEM["Greenwich",0.0],UNIT["Degree",0.0174532925199433]]')
t.expect(read("berlin", "n, ST_SRID(geom) AS srid, typeof(geom) AS type"), ["n", "srid", "type"],
         [[1, 4326, "GEOMETRY('EPSG:4326')"]])
ETRS89 = ('GEOGCS["GCS_ETRS_1989",DATUM["D_ETRS_1989",SPHEROID["GRS_1980",6378137.0,298.257222101]],'
          'PRIMEM["Greenwich",0.0],UNIT["Degree",0.0174532925199433]]')


def projected(name, projection, **parameters):
    values = "".join(f'PARAMETER["{key}",{value}],' for key, value in parameters.items())
    return f'PROJCS["{name}",{ETRS89},PROJECTION["{projection}"],{values}UNIT["Meter",1.0]]'


for name, text, srid in (
    ("zone", projected("ETRS_1989_UTM_Zone_33N", "Transverse_Mercator", False_Easting=500000.0, False_Northing=0.0,
                       Central_Meridian=15.0, Scale_Factor=0.9996, Latitude_Of_Origin=0.0) + "\n", 25833),
    ("lambert", projected("any name", "Lambert_Azimuthal_Equal_Area", False_Easting=4321000.0,
                          False_Northing=3210000.0, Central_Meridian=10.0, Latitude_Of_Origin=52.0), 3035),
    ("levels", ETRS89 + ',VERTCS["EVRF_2007",VDATUM["European_Vertical_Reference_Frame_2007"],'
                        'PARAMETER["Vertical_Shift",0.0],PARAMETER["Direction",1.0],UNIT["Meter",1.0]]', 4258),
    ("own", projected("mine", "Transverse_Mercator", Central_Meridian=15.5), 0),
    ("cut", ETRS89[:-10], 0),
    ("local", 'LOCAL_CS["a quarry",UNIT["Meter",1.0]]', 0),
):
    write_shapefile(name, POINT, [point(390000, 5820000)], [N], [[b"1"]])
    write(f"{name}.prj", text.encode())
    t.expect(read(name, "n, ST_SRID(geom) AS srid"), ["n", "srid"], [[1, srid]])

t.section("Many files as one table, with filters on the attributes, the shapes and the files.")
for part in (1, 2, 3):
    write_shapefile(f"part{part}", POINT, [point(part, row) for row in range(4)],
                    [N, (f"only{part}", "C", 3, 0)],
                    [[str(10 * part + row).encode(), b"yes"] for row in range(4)])
parts = "read_shapefile('${__TEST_DIR__}/part*.shp', union_by_name := true, filename := true)"
t.expect(f"SELECT count(*) AS c, sum(n) AS s, count(only1) AS first, count(only3) AS third FROM {parts}",
         ["c", "s", "first", "third"], [[12, 258, 4, 4]])
t.expect(f"SELECT n, ST_AsText(geom) AS geom, regexp_replace(filename, '.*/', '') AS file FROM {parts} "
         "WHERE n % 10 = 2 AND geom && 'BOX(2 0, 9 9)'::BOX2D::GEOMETRY ORDER BY n",
         ["n", "geom", "file"], [[22, "POINT(2 2)", "part2.shp"], [32, "POINT(3 2)", "part3.shp"]])
t.expect("SELECT count(*) AS c FROM read_shapefile(['${__TEST_DIR__}/part1.shp', '${__TEST_DIR__}/pts.shp'], "
         "union_by_name := true)", ["c"], [[7]])
t.statement("CREATE TABLE loaded (n INTEGER, name TEXT, geom GEOMETRY)")
write_shapefile("named", POINT, [point(1, 2), point(3, 4)], [N, ("name", "C", 5, 0)],
                [[b"1", b"one"], [b"2", b"two"]])
t.statement("COPY loaded FROM '${__TEST_DIR__}/named.shp'")
t.expect("SELECT n, name, ST_AsText(geom) AS geom FROM loaded ORDER BY n", ["n", "name", "geom"],
         [[1, "one", "POINT(1 2)"], [2, "two", "POINT(3 4)"]])
t.statement("DROP TABLE loaded")

t.section("Encodings: ISO-8859-1 by default, a .cpg's UTF-8, any other .cpg reads bytes, "
          "and the encoding argument over both.")
write_shapefile("utf8", POINT, [point(0, 0)], [N, ("name", "C", 8, 0)], [[b"1", b"caf\xc3\xa9"]])
write("utf8.cpg", b"UTF-8\n")
t.expect(read("utf8", "n, name"), ["n", "name"], [[1, "café"]])
t.expect(read("utf8", "n, name", ", encoding => 'iso-8859-1'"), ["n", "name"], [[1, "cafÃ©"]])
write_shapefile("codepage", POINT, [point(0, 0)], [N, ("name", "C", 8, 0)], [[b"1", b"ab"]])
write("codepage.cpg", b"cp1252\n")
t.expect(read("codepage", "n, name"), ["n", "name"], [[1, r"\\x6162"]])
t.expect(read("codepage", "n, name", ", encoding => 'utf-8'"), ["n", "name"], [[1, "ab"]])
t.expect(read("pts", "n, name", ", encoding => 'blob'") + " LIMIT 1", ["n", "name"],
         [[1, r"\\x616c706861"]])

t.section("The names of the fields have the encoding of the text, or are read as ISO-8859-1 when they don't.")
write_shapefile("umlaut", POINT, [point(0, 0)], [(b"Gr\xf6\xdfe", "N", 2, 0)], [[b"7"]])
umlaut = "read_shapefile('${__TEST_DIR__}/umlaut.shp'"
t.expect(f'SELECT "Größe" FROM {umlaut})', ["Größe"], [[7]])
t.expect(f'SELECT "Größe" FROM {umlaut}, encoding => \'blob\')', ["Größe"], [[7]])
t.expect(f'SELECT "Größe" FROM {umlaut}, encoding => \'utf-8\')', ["Größe"], [[7]])
write_shapefile("umlaut8", POINT, [point(0, 0)], [("Größe", "N", 2, 0)], [[b"7"]])
write("umlaut8.cpg", b"UTF-8")
t.expect('SELECT "Größe" FROM read_shapefile(\'${__TEST_DIR__}/umlaut8.shp\')', ["Größe"], [[7]])

t.section("Field names that repeat, also the geometry's, get a suffix.")
write_shapefile("dups", POINT, [point(5, 6)], [("x", "N", 2, 0), ("x", "N", 2, 0), ("geom", "N", 2, 0)],
                [[b"1", b"2", b"3"]])
t.expect("SELECT x, x_1, geom, ST_AsText(geom_1) AS shape FROM read_shapefile('${__TEST_DIR__}/dups.shp')",
         ["x", "x_1", "geom", "shape"], [[1, 2, 3, "POINT(5 6)"]])

t.section("Files with uppercase extensions.")
write_shapefile("upper", POINT, [point(7, 8)], [N], [[b"1"]], extensions=("SHP", "SHX", "DBF"))
t.expect("SELECT n, ST_AsText(geom) AS geom FROM '${__TEST_DIR__}/upper.SHP'", ["n", "geom"], [[1, "POINT(7 8)"]])

t.section("shapefile_metadata reads the type, the count, the bounds and the coordinate system of each file.")
write_shapefile("meta_z", POINTZ, [], [N], [], bounds=(-1.5, -2.5, 1.5, 2.5))
t.expect("SELECT regexp_replace(file_name, '.*/', '') AS file, shape_type, shape_count, bounds::TEXT AS bounds, srid "
         "FROM shapefile_metadata('${__TEST_DIR__}/*.shp') "
         "WHERE regexp_replace(file_name, '.*/', '') IN ('pts.shp', 'lines.shp', 'polys.shp', 'mpts.shp', "
         "'nulls.shp', 'meta_z.shp', 'berlin.shp', 'pointm.shp') ORDER BY file",
         ["file", "shape_type", "shape_count", "bounds", "srid"],
         [["berlin.shp", "POINT", 1, "BOX(0 0,0 0)", 4326],
          ["lines.shp", "LINESTRING", 2, "BOX(0 0,0 0)", "NULL"],
          ["meta_z.shp", "POINT ZM", 0, "NULL", "NULL"],
          ["mpts.shp", "MULTIPOINT", 2, "BOX(0 0,0 0)", "NULL"],
          ["nulls.shp", "NULL", 2, "BOX(0 0,0 0)", "NULL"],
          ["pointm.shp", "POINT M", 1, "BOX(0 0,0 0)", "NULL"],
          ["polys.shp", "POLYGON", 5, "BOX(0 0,0 0)", "NULL"],
          ["pts.shp", "POINT", 3, "BOX(1 -4,3.5 2)", "NULL"]])

t.error("SELECT * FROM shapefile_metadata('${__TEST_DIR__}/nothing*.shp')", "No files found that match the pattern")

KINDS = [(13, "LINESTRING ZM"), (15, "POLYGON ZM"), (18, "MULTIPOINT ZM"), (21, "POINT M"), (23, "LINESTRING M"),
         (25, "POLYGON M"), (28, "MULTIPOINT M")]
for kind, _ in KINDS:
    write_shapefile(f"kind_{kind}", kind, [], [N], [])
t.expect("SELECT shape_type FROM shapefile_metadata('${__TEST_DIR__}/kind_*.shp') ORDER BY file_name", ["shape_type"],
         [[name] for _, name in KINDS])

t.section("A header may claim a million shapes more than the index has, and the fields of a .dbf may end before "
          "its header does.")
write_shapefile("claims", POINT, [point(1, 2), point(3, 4)], [N], [[b"1"], [b"2"]])
shp, shx = shapefile(POINT, [point(1, 2), point(3, 4)])
write("claims.shx", header(POINT, 50 + 4 * (1 << 20), (0, 0, 0, 0)) + shx[100:])
t.expect(read("claims", "n, ST_AsText(geom) AS geom"), ["n", "geom"], [[1, "POINT(1 2)"], [2, "POINT(3 4)"]])
write_shapefile("backlink", POINT, [point(1, 2)], [N], [[b"1"]])
table = dbf([N], [[b"1"]])
size = struct.unpack_from("<H", table, 8)[0]
write("backlink.dbf", table[:8] + struct.pack("<H", size + 263) + table[10:size] + bytes(263) + table[size:])
t.expect(read("backlink", "*").replace("SELECT *", "SELECT n, ST_AsText(geom) AS geom"), ["n", "geom"], [[1, "POINT(1 2)"]])

t.write()
