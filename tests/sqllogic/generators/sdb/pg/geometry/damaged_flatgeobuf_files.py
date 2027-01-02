import struct

from sqllogic_gen import Test

MAGIC = b"fgb\x03fgb\x01"
POINT, LINE, POLYGON, MULTIPOLYGON, COLLECTION = 1, 2, 3, 6, 7
COLUMN_TYPES = ("Byte", "UByte", "Bool", "Short", "UShort", "Int", "UInt", "Long", "ULong", "Float",
                "Double", "String", "Json", "DateTime", "Binary")
FORMATS = {"Byte": "<b", "UByte": "<B", "Bool": "<?", "Short": "<h", "UShort": "<H", "Int": "<i",
           "UInt": "<I", "Long": "<q", "ULong": "<Q", "Float": "<f", "Double": "<d"}


def flat_buffer(root):
    """A FlatBuffer of a table: {field: value}, where a value is bytes, a table, a list of tables,
    (format, number) or (format, [numbers])."""
    out = bytearray(4)

    def align(width):
        out.extend(bytes(-len(out) % width))

    def vector(count, content, width):
        out.extend(bytes(-(len(out) + 4) % width))
        at = len(out)
        out.extend(struct.pack("<I", count) + content)
        return at

    def table(fields):
        width_of = {field: struct.calcsize(value[0])
                    if isinstance(value, tuple) and not isinstance(value[1], list) else 4
                    for field, value in fields.items()}
        size, places = 4, {}
        for field, width in width_of.items():
            size += -size % width
            places[field] = size
            size += width
        count = max(fields, default=-1) + 1
        align(2)
        vtable = len(out)
        out.extend(struct.pack(f"<HH{count}H", 4 + 2 * count, size,
                               *(places.get(field, 0) for field in range(count))))
        align(8)
        at = len(out)
        out.extend(bytes(size))
        struct.pack_into("<i", out, at, at - vtable)
        for field, value in fields.items():
            place = at + places[field]
            if isinstance(value, tuple) and not isinstance(value[1], list):
                struct.pack_into(value[0], out, place, value[1])
            else:
                struct.pack_into("<I", out, place, write(value) - place)
        return at

    def write(value):
        if isinstance(value, dict):
            return table(value)
        if isinstance(value, bytes):
            return vector(len(value), value, 4)
        if isinstance(value, tuple):
            packed = struct.pack(f"<{len(value[1])}{value[0][1]}", *value[1])
            return vector(len(value[1]), packed, struct.calcsize(value[0]))
        at = vector(len(value), bytes(4 * len(value)), 4)
        written = {}
        for index, entry in enumerate(value):
            place = at + 4 + 4 * index
            if id(entry) not in written:
                written[id(entry)] = table(entry)
            struct.pack_into("<I", out, place, written[id(entry)] - place)
        return at

    struct.pack_into("<I", out, 0, table(root))
    return bytes(out)


def sized(content):
    return struct.pack("<I", len(content)) + content


def header(kind, columns=(), count=0, node_size=0, **more):
    fields = {2: ("<B", kind), 8: ("<Q", count), 9: ("<H", node_size)}
    if columns:
        fields[7] = [{0: name.encode(), 1: ("<B", COLUMN_TYPES.index(column) if isinstance(column, str) else column)}
                     for name, column in columns]
    if "name" in more:
        fields[0] = more["name"]
    if "has_z" in more:
        fields[3] = ("<B", 1)
    if "crs" in more:
        fields[10] = more["crs"]
    return sized(flat_buffer(fields))


def shape(*xy, **more):
    fields = {1: ("<d", list(xy))}
    if "ends" in more:
        fields[0] = ("<I", more["ends"])
    if "z" in more:
        fields[2] = ("<d", more["z"])
    if "kind" in more:
        fields[6] = ("<B", more["kind"])
    return fields


def value(column, kind, content):
    if kind in FORMATS:
        return struct.pack("<H", column) + struct.pack(FORMATS[kind], content)
    return struct.pack("<H", column) + sized(content)


def feature(geometry, properties=b""):
    fields = {}
    if geometry is not None:
        fields[0] = geometry
    if properties:
        fields[1] = properties
    return sized(flat_buffer(fields))


def tree(*offsets):
    """The index of a few features: the root, then a leaf each."""
    everywhere = (-180.0, -90.0, 180.0, 90.0)
    return b"".join(struct.pack("<4dQ", *everywhere, offset) for offset in (1, *offsets))


t = Test("read_flatgeobuf reads what other writers leave out or write in another way, and refuses a "
         "damaged file: a size, a place, a type or a number of values that doesn't fit.")
t.control("substitution on")


def write(name, data, rest=""):
    octal = "".join(f"\\{byte:03o}" for byte in data)
    t.statement(f"printf '{octal}' > $__TEST_DIR__/{name}.fgb{rest}", kind="system ok")


def rewrite(name, data):
    write("new", data, f" && cd $__TEST_DIR__ && touch -r {name}.fgb new.fgb && mv new.fgb {name}.fgb")


def read(name, columns="*"):
    return f"SELECT {columns} FROM read_flatgeobuf('${{__TEST_DIR__}}/{name}.fgb')"


VALUES = {"Byte": -100, "UByte": 200, "Bool": True, "Short": -30000, "UShort": 60000, "Int": -2000000000,
          "UInt": 4000000000, "Long": -9000000000000000000, "ULong": 18000000000000000000, "Float": 1.5,
          "Double": -2.25, "String": "Zürich".encode(), "Json": b'{"a": [1]}',
          "DateTime": b"2020-01-02T03:04:05.25Z", "Binary": b"\x00\xff"}
t.section("A column of every type, and a feature without values.")
columns = [(f"a_{kind.lower()}", kind) for kind in COLUMN_TYPES]
write("types", MAGIC + header(POINT, columns, count=2) +
      feature(shape(1, 2), b"".join(value(at, kind, VALUES[kind]) for at, kind in enumerate(COLUMN_TYPES))) +
      feature(shape(3, 4)))
t.expect(read("types", "* REPLACE (ST_AsText(geom) AS geom)"), [name for name, _ in columns] + ["geom"],
         [[-100, 200, "t", -30000, 60000, -2000000000, 4000000000, -9000000000000000000, 18000000000000000000,
           1.5, -2.25, "Zürich", '{"a": [1]}', "2020-01-02 03:04:05.25", "\\\\x00ff", "POINT(1 2)"],
          ["NULL"] * len(columns) + ["POINT(3 4)"]])
t.expect("SELECT string_agg(column_type, ' ') AS types FROM (DESCRIBE "
         "FROM read_flatgeobuf('${__TEST_DIR__}/types.fgb'))", ["types"],
         [["TINYINT UTINYINT BOOLEAN SMALLINT USMALLINT INTEGER UINTEGER BIGINT UBIGINT FLOAT DOUBLE VARCHAR "
           "JSON TIMESTAMP BLOB GEOMETRY"]])

t.section("A multipolygon of one polygon without its parts, a line whose heights are missing, shapes that "
          "name their own type, and a feature without a shape.")
write("one_polygon", MAGIC + header(MULTIPOLYGON) + feature(shape(0, 0, 4, 0, 4, 4, 0, 0)) +
      feature(shape(0, 0, 9, 0, 9, 9, 0, 0, 3, 1, 4, 1, 4, 2, 3, 1, ends=[4, 8])))
t.expect(read("one_polygon", "ST_AsText(geom) AS geom"), ["geom"],
         [["MULTIPOLYGON(((0 0,4 0,4 4,0 0)))"], ["MULTIPOLYGON(((0 0,9 0,9 9,0 0),(3 1,4 1,4 2,3 1)))"]])
write("heights", MAGIC + header(LINE, has_z=True) + feature(shape(1, 2, 3, 4)) + feature(shape(1, 2, 3, 4, z=[5, 6])))
t.expect(read("heights", "ST_AsText(geom) AS geom"), ["geom"],
         [["LINESTRING Z (1 2 NaN,3 4 NaN)"], ["LINESTRING Z (1 2 5,3 4 6)"]])
write("mixed", MAGIC + header(0) + feature(shape(1, 2, kind=POINT)) + feature(None) +
      feature({6: ("<B", COLLECTION), 7: [shape(1, 2, kind=POINT), shape(1, 2, 3, 4, kind=LINE)]}))
t.expect(read("mixed", "ST_AsText(geom) AS geom"), ["geom"],
         [["POINT(1 2)"], ["NULL"], ["GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(1 2,3 4))"]])

t.section("What the header leaves out is unknown. A code without an organization is EPSG's, and a coordinate "
          "system may come as text only. Columns of one name are told apart.")
write("crs_code", MAGIC + header(POINT, crs={1: ("<i", 3857)}) + feature(shape(1, 2)))
write("crs_text", MAGIC + header(POINT, crs={4: b'GEOGCS["WGS 84",DATUM["WGS_1984",SPHEROID["WGS 84",6378137,298.257223563]],'
                                                b'PRIMEM["Greenwich",0],UNIT["degree",0.0174532925199433],'
                                                b'AUTHORITY["EPSG","4326"]]'}) + feature(shape(1, 2)))
t.expect("SELECT regexp_replace(file_name, '.*/', '') AS file, name, geometry_type, feature_count, bounds, srid, "
         "has_index FROM flatgeobuf_metadata('${__TEST_DIR__}/crs_*.fgb') ORDER BY 1",
         ["file", "name", "geometry_type", "feature_count", "bounds", "srid", "has_index"],
         [["crs_code.fgb", "(empty)", "POINT", "NULL", "NULL", 3857, "f"],
          ["crs_text.fgb", "(empty)", "POINT", "NULL", "NULL", 4326, "f"]])
write("names", MAGIC + header(POINT, [("a", "Int"), ("a", "Int"), ("geom", "Int")]) +
      feature(shape(1, 2), value(0, "Int", 1) + value(1, "Int", 2) + value(2, "Int", 3)))
t.expect("SELECT string_agg(column_name, ' ') AS names FROM (DESCRIBE FROM read_flatgeobuf("
         "'${__TEST_DIR__}/names.fgb'))", ["names"], [["a a_1 geom geom_1"]])

ONE = feature(shape(1, 2))
INT = [("a", "Int")]
TWO = [feature(shape(1, 2)), feature(shape(3, 4))]
INDEXED = MAGIC + header(POINT, count=2, node_size=16)
write("no_count", MAGIC + header(POINT, node_size=16) + b"".join(TWO))
t.expect(read("no_count", "ST_AsText(geom) AS geom"), ["geom"], [["POINT(1 2)"], ["POINT(3 4)"]])
t.expect("SELECT feature_count, has_index FROM flatgeobuf_metadata('${__TEST_DIR__}/no_count.fgb')",
         ["feature_count", "has_index"], [["NULL", "f"]])

t.section("An index over a view fetches single features. When other content of the same size and time takes the place "
          "of the file, the rows that are gone are left out, and when it is damaged, the query says so.")
AB = [("a", "Int"), ("b", "Int")]
ROWS = [feature(shape(at, at), value(0, "Int", at) + value(1, "Int", at % 3)) for at in range(1, 6)]


def places(rows):
    return [sum(len(row) for row in rows[:at]) for at in range(len(rows))]


def with_tree(rows, name=b""):
    return (MAGIC + header(POINT, AB, count=len(rows), node_size=16, name=name) + tree(*places(rows)) +
            b"".join(rows))


def without_tree(rows, name=b""):
    return MAGIC + header(POINT, AB, name=name) + b"".join(rows)


def fetch(name, wanted="2, 5"):
    return f"SELECT a, ST_AsText(geom) AS geom FROM {name}_idx WHERE a IN ({wanted}) ORDER BY a"


for name, build in [("tree", with_tree), ("plain", without_tree)]:
    write(name, build(ROWS))
    t.statement(f"CREATE VIEW {name}_rows AS SELECT * FROM read_flatgeobuf('${{__TEST_DIR__}}/{name}.fgb')")
    t.statement(f"CREATE INDEX {name}_idx ON {name}_rows USING inverted(a)")
    t.expect(fetch(name), ["a", "geom"], [[2, "POINT(2 2)"], [5, "POINT(5 5)"]])
    t.expect(f"SELECT a FROM {name}_idx WHERE a IN (1, 2, 5) AND geom && ST_MakeEnvelope(2, 2, 3, 3) ORDER BY a",
             ["a"], [[2]])
    t.expect(f"SELECT a, b, ST_AsText(geom) AS geom FROM {name}_idx WHERE a >= 2 AND b = 2 ORDER BY a",
             ["a", "b", "geom"], [[2, 2, "POINT(2 2)"], [5, 2, "POINT(5 5)"]])
    fewer = (build(ROWS[:3], b"n" * size) for size in range(999))
    rewrite(name, next(data for data in fewer if len(data) == len(build(ROWS))))
    t.expect(fetch(name), ["a", "geom"], [[2, "POINT(2 2)"]])
HEAD = with_tree(ROWS)[:-len(tree(*places(ROWS)) + b"".join(ROWS))]
for data, error in [
    (HEAD + tree(0, 10 ** 6, 0, 0, 0) + b"".join(ROWS), "its index has the wrong place of feature 1"),
    (HEAD + tree(*[len(b"".join(ROWS)) - 2] * 5) + b"".join(ROWS), "its index has the wrong place of feature 1"),
    (HEAD + tree(*places(ROWS)) + ROWS[0] + struct.pack("<I", 10 ** 6) + b"".join(ROWS)[len(ROWS[0]) + 4:],
     "feature 1 ends after its place"),
]:
    rewrite("tree", data)
    t.error(fetch("tree", "2"), error)
for ends, error in [([bytes(size) for size in (1, 2, 3)], "its last feature is cut off"),
                    ([struct.pack("<I", 1000) + bytes(size) for size in range(4)], "feature 4 ends after the file")]:
    damaged = (without_tree(ROWS[:4], b"n" * size) + end for size in range(999) for end in ends)
    rewrite("plain", next(data for data in damaged if len(data) == len(without_tree(ROWS))))
    t.error(fetch("plain", "2"), error)
t.statement("DROP VIEW tree_rows, plain_rows CASCADE")

part = shape(1, 2, kind=POINT)
for _ in range(4):
    part = {6: ("<B", COLLECTION), 7: [part] * 60}
far = shape(*range(2000), kind=LINE)
t.section("Damaged files.")
for name, data, error in [
    ("empty", b"", "it is only 0 bytes long"),
    ("short", MAGIC, "it is only 8 bytes long"),
    ("other_magic", b"PAR1" + bytes(20), "it doesn't start like one of version 3"),
    ("version_2", b"fgb\x02fgb\x00" + header(POINT), "it doesn't start like one of version 3"),
    ("long_header", MAGIC + struct.pack("<I", 1000) + bytes(10), "its header ends after the file"),
    ("no_header", MAGIC + sized(b""), "the buffer is too small for its root offset"),
    ("broken_header", MAGIC + sized(b"\xff" * 16), "a value is out of bounds"),
    ("column_type", MAGIC + header(POINT, [("a", 15)]) + ONE, 'the column "a" has the unknown type 15'),
    ("many_features", MAGIC + header(POINT, count=2 ** 60, node_size=16) + ONE, "its index ends after the file"),
    ("no_index", MAGIC + header(POINT, count=2, node_size=16) + ONE, "its index ends after the file"),
    ("long_feature", MAGIC + header(POINT) + ONE + struct.pack("<I", 1000), "feature 1 ends after the file"),
    ("only_long_feature", MAGIC + header(POINT) + struct.pack("<I", 1000), "feature 0 ends after the file"),
    ("cut_size", MAGIC + header(POINT) + ONE + b"\x01\x00", "feature 1 is cut off"),
    ("cut_feature", MAGIC + header(POINT) + ONE[:-8], "feature 0 ends after the file"),
    ("place_after_the_file", INDEXED + tree(0, 10 ** 6) + b"".join(TWO), "its index has the wrong place of feature 0"),
    ("places_too_near", INDEXED + tree(0, 2) + b"".join(TWO), "its index has the wrong place of feature 0"),
    ("indexed_long_feature", INDEXED + tree(0, len(TWO[0])) + struct.pack("<I", 10 ** 6) + TWO[0][4:] + TWO[1],
     "feature 0 ends after its place"),
    ("no_feature", MAGIC + header(POINT) + sized(b""), "the buffer is too small for its root offset"),
    ("odd", MAGIC + header(LINE) + feature(shape(1, 2, 3)), "a shape has an x without a y"),
    ("heights_missing", MAGIC + header(LINE, has_z=True) + feature(shape(1, 2, 3, 4, z=[5])),
     "a shape has 2 places and 1 heights or measures"),
    ("long_ring", MAGIC + header(POLYGON) + feature(shape(0, 0, 4, 0, 4, 4, 0, 0, ends=[5])), "a part ends at 5 of 4 places"),
    ("rings_backwards", MAGIC + header(POLYGON) + feature(shape(0, 0, 4, 0, 4, 4, 0, 0, ends=[4, 2])),
     "a part ends at 2 of 4 places"),
    ("shared_parts", MAGIC + header(0) + feature(part), "parts of a shape lie on top of each other"),
    ("shared_lines", MAGIC + header(0) + feature({6: ("<B", COLLECTION), 7: [far, far]}),
     "parts of a shape lie on top of each other"),
    ("shared_polygons", MAGIC + header(MULTIPOLYGON) + feature({7: [far, far]}),
     "parts of a shape lie on top of each other"),
    ("curve", MAGIC + header(8) + ONE, "FlatGeobuf's geometry type 8 is not supported"),
    ("no_type", MAGIC + header(0) + ONE, "FlatGeobuf's geometry type 0 is not supported"),
    ("other_column", MAGIC + header(POINT, INT) + feature(shape(1, 2), value(1, "Int", 5)),
     "a feature has a value for column 1 of 1"),
    ("cut_number", MAGIC + header(POINT, INT) + feature(shape(1, 2), value(0, "Int", 5)[:-1]), "a property is cut off"),
    ("cut_text", MAGIC + header(POINT, [("a", "String")]) + feature(shape(1, 2), value(0, "String", b"abc")[:-1]),
     "a property is cut off"),
    ("bad_text", MAGIC + header(POINT, [("a", "String")]) + feature(shape(1, 2), value(0, "String", b"\xff")),
     'invalid byte sequence for encoding "UTF8" in column "a"'),
    ("bad_time", MAGIC + header(POINT, [("a", "DateTime")]) + feature(shape(1, 2), value(0, "DateTime", b"noon")),
     'invalid input syntax for type timestamp: "noon"'),
]:
    write(name, data)
    t.error(read(name), error)
t.write()
