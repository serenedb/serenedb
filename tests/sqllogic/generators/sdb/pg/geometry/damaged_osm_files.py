import struct
import zlib

from sqllogic_gen import Test

HEADER, DATA = b"OSMHeader", b"OSMData"
STRINGS = (b"", b"key", b"value")


def varint(number):
    number &= (1 << 64) - 1
    out = b""
    while number >= 0x80:
        out += bytes([number & 0x7F | 0x80])
        number >>= 7
    return out + bytes([number])


def zigzag(number):
    return number << 1 if number >= 0 else -number * 2 - 1


def number(tag, value):
    return varint(tag << 3) + varint(value)


def message(tag, data):
    return varint(tag << 3 | 2) + varint(len(data)) + data


def packed(tag, values):
    return message(tag, b"".join(varint(value) for value in values))


def deltas(tag, values):
    return packed(tag, [zigzag(value) for value in values])


def lz4(content):
    """A block of literals only."""
    size = len(content)
    if size < 15:
        return bytes([size << 4]) + content
    rest = size - 15
    return b"\xf0" + b"\xff" * (rest // 255) + bytes([rest % 255]) + content


def zstd(content):
    """A frame of one raw block."""
    return b"\x28\xb5\x2f\xfd\xa0" + struct.pack("<I", len(content)) + struct.pack(
        "<I", 1 | len(content) << 3)[:3] + content


def blob(kind, content, raw_size=None, blob_size=None, is_raw=False, codec=3, index=b"", newer=b""):
    pack = {3: zlib.compress, 4: bytes, 5: bytes, 6: lz4, 7: zstd}
    data = newer + (message(1, content) if is_raw else
                    number(2, len(content) if raw_size is None else raw_size) +
                    (message(codec, pack[codec](content)) if codec else b""))
    header = (message(1, kind) + (message(2, index) if index else b"") +
              number(3, len(data) if blob_size is None else blob_size))
    return struct.pack(">i", len(header)) + header + data


def osm(*groups, strings=STRINGS, more=b"", **options):
    table = b"".join(message(1, string) for string in strings)
    return (blob(HEADER, b"") +
            blob(DATA, message(1, table) + b"".join(message(2, group) for group in groups) + more, **options))


def tags(keys, values):
    return packed(2, keys) + packed(3, values)


TAG = tags([1], [2])
ID = number(1, 7)
COORDINATES = number(8, zigzag(10 ** 7)) + number(9, zigzag(2 * 10 ** 7))


def node(*fields):
    return message(1, b"".join(fields))


def way(*fields):
    return message(3, b"".join(fields))


def relation(roles=(1,), refs=(5,), types=(0,)):
    return message(4, ID + TAG + packed(8, roles) + deltas(9, refs) + packed(10, types))


def dense(ids=2, lats=2, lons=2, keys_values=(1, 2, 0, 0), info=b""):
    return message(2, deltas(1, [1] * ids) + info + deltas(8, [10 ** 7] * lats) +
                   deltas(9, [10 ** 7] * lons) + packed(10, keys_values))


INFO = message(4, number(1, 3) + number(2, 1000000000) + number(3, 55) + number(4, 9) + number(5, 2))
DENSE_INFO = message(5, packed(1, [1, 2]) + deltas(2, [1000000000, 1]) + deltas(3, [5, 1]) +
                     deltas(4, [7, -7]) + deltas(5, [2, -2]))


t = Test("read_osm reads every kind of element and refuses a damaged file: a length, a string, "
         "a member type or a number of values that the file does not hold.")
t.control("substitution on")


def write(name, data, rest=""):
    octal = "".join(f"\\{byte:03o}" for byte in data)
    t.statement(f"printf '{octal}' > $__TEST_DIR__/{name}.osm.pbf{rest}", kind="system ok")


def read(name, columns="*"):
    return f"SELECT {columns} FROM read_osm('${{__TEST_DIR__}}/{name}.osm.pbf')"


t.section("One element of every kind, some with their history.")
write("good", osm(node(ID, TAG, COORDINATES), dense(info=DENSE_INFO), way(ID, TAG, INFO, deltas(8, [1, 1, -1])),
                  relation(roles=(1, 0), refs=(5, 1), types=(0, 2))))
t.expect(read("good"), ["kind", "id", "tags", "refs", "lat", "lon", "ref_roles", "ref_types", "version",
                        "changeset", "timestamp", "uid", "user"],
         [["node", -4, '{"(key,value)"}', "NULL", 1, 2, "NULL", "NULL"] + ["NULL"] * 5,
          ["node", 1, '{"(key,value)"}', "NULL", 1, 1, "NULL", "NULL", 1, 5, "2001-09-09 01:46:40+00", 7, "value"],
          ["node", 2, "NULL", "NULL", 2, 2, "NULL", "NULL", 2, 6, "2001-09-09 01:46:41+00", 0, "NULL"],
          ["way", 7, '{"(key,value)"}', "{1,2,1}", "NULL", "NULL", "NULL", "NULL", 3, 55,
           "2001-09-09 01:46:40+00", 9, "value"],
          ["relation", 7, '{"(key,value)"}', "{5,6}", "NULL", "NULL", "{key,NULL}",
           "{node,relation}"] + ["NULL"] * 5])
GOOD = "read_osm('${__TEST_DIR__}/good.osm.pbf')"
t.expect(f"SELECT id, lat FROM {GOOD} WHERE kind = 'node' AND lat < 2 ORDER BY id", ["id", "lat"], [[-4, 1], [1, 1]])
t.expect(f"SELECT kind, id FROM {GOOD} WHERE tags IS NOT NULL AND id > 1", ["kind", "id"], [["way", 7], ["relation", 7]])
t.expect(f"SELECT count(*) AS c FROM {GOOD}", ["c"], [[5]])

t.section("Blobs without compression, several blocks, and several files.")
write("raw", blob(HEADER, b"", is_raw=True) +
      b"".join(blob(DATA, message(1, b"".join(message(1, string) for string in STRINGS)) +
                    message(2, dense(ids=count, lats=count, lons=count, keys_values=())), is_raw=count == 1)
               for count in (3000, 2500, 1)))
t.expect("SELECT count(*) AS c, sum(id) AS s, count(DISTINCT file_row_number) AS rows, count(tags) AS tagged "
         "FROM read_osm('${__TEST_DIR__}/raw.osm.pbf')", ["c", "s", "rows", "tagged"],
         [[5501, 3000 * 3001 // 2 + 2500 * 2501 // 2 + 1, 5501, 0]])
t.expect("SELECT regexp_replace(filename, '.*/', '') AS file, count(*) AS c "
         "FROM read_osm(['${__TEST_DIR__}/raw.osm.pbf', '${__TEST_DIR__}/good.osm.pbf'], filename := true) "
         "GROUP BY 1 ORDER BY 1", ["file", "c"], [["good.osm.pbf", 5], ["raw.osm.pbf", 5501]])

t.section("An inverted index over a view of the files fetches the rows it finds from them.")
t.statement("CREATE VIEW osm_elements AS SELECT * FROM read_osm('${__TEST_DIR__}/*.osm.pbf')")
t.statement("CREATE INDEX osm_idx ON osm_elements USING inverted(id, version)")
t.expect("SELECT kind, id, tags, version, \"user\" FROM osm_idx WHERE version >= 2 ORDER BY id",
         ["kind", "id", "tags", "version", "user"],
         [["node", 2, "NULL", 2, "NULL"], ["way", 7, '{"(key,value)"}', 3, "value"]])
t.expect("SELECT id, count(*) AS c FROM osm_idx WHERE kind = 'node' AND id IN (1, 2600, 2900) GROUP BY id ORDER BY id",
         ["id", "c"], [[1, 4], [2600, 1], [2900, 1]])
t.expect("SELECT count(*) AS c FROM ((SELECT * FROM osm_elements EXCEPT SELECT * FROM osm_idx) UNION ALL "
         "(SELECT * FROM osm_idx EXCEPT SELECT * FROM osm_elements))", ["c"], [[0]])
t.statement("DROP VIEW osm_elements CASCADE")

t.section("Blobs of other compressions, with a long header, and what a newer version of the format may add.")
UNKNOWN = number(77, 5) + message(78, b"new")
for name, options in [("lz4", {"codec": 6}), ("zstd", {"codec": 7}), ("long_header", {"index": b"i" * 500})]:
    write(name, osm(node(ID, TAG, COORDINATES), way(ID, TAG, INFO, deltas(8, [1, 1, -1])), **options))
    t.expect(f"SELECT kind, id, lat, lon, refs FROM read_osm('${{__TEST_DIR__}}/{name}.osm.pbf')",
             ["kind", "id", "lat", "lon", "refs"],
             [["node", -4, 1, 2, "NULL"], ["way", 7, "NULL", "NULL", "{1,2,1}"]])
write("newer", osm(node(ID, TAG, COORDINATES, message(4, number(1, 3) + UNKNOWN), UNKNOWN),
                   message(2, deltas(1, [1]) + deltas(8, [10 ** 7]) + deltas(9, [10 ** 7]) + UNKNOWN),
                   way(ID, deltas(8, [1, 1]), deltas(9, [5, 5]), deltas(10, [6, 6]), UNKNOWN),
                   relation() + UNKNOWN, UNKNOWN, more=UNKNOWN, newer=UNKNOWN))
t.expect("SELECT kind, id, lat, lon, refs, version FROM read_osm('${__TEST_DIR__}/newer.osm.pbf')",
         ["kind", "id", "lat", "lon", "refs", "version"],
         [["node", -4, 1, 2, "NULL", 3], ["node", 1, 1, 1, "NULL", "NULL"], ["way", 7, "NULL", "NULL", "{1,2}", "NULL"],
          ["relation", 7, "NULL", "NULL", "{5}", "NULL"]])

t.section("The history of dense nodes may say more than this: whether an element is visible, "
          "or values for more nodes than there are.")
write("history", osm(dense(info=message(5, packed(1, [1, 2, 9]) + deltas(2, [1000000000, 1, 5]) + packed(6, [1, 0]) +
                                        deltas(4, [7, 2, 4]) + UNKNOWN))))
t.expect("SELECT id, version, timestamp, uid, changeset FROM read_osm('${__TEST_DIR__}/history.osm.pbf')",
         ["id", "version", "timestamp", "uid", "changeset"],
         [[1, 1, "2001-09-09 01:46:40+00", 7, "NULL"], [2, 2, "2001-09-09 01:46:41+00", 9, "NULL"]])

t.section("Coordinates and times in other units, from another origin.")
write("units", osm(node(ID, COORDINATES), dense(info=DENSE_INFO),
                   more=number(17, 1000) + number(18, 1) + number(19, 5 * 10 ** 8) + number(20, -10 ** 9)))
t.expect("SELECT id, lat, lon, timestamp FROM read_osm('${__TEST_DIR__}/units.osm.pbf')",
         ["id", "lat", "lon", "timestamp"],
         [[-4, 10.5, 19, "NULL"], [1, 10.5, 9, "1970-01-12 13:46:40+00"], [2, 20.5, 19, "1970-01-12 13:46:40.001+00"]])

t.section("An index notices neither another content of the same size and time nor the rows that are gone: "
          "it finds the ones that are still there.")


def nodes(count, kind=DATA, index=b""):
    return blob(kind, message(1, b"".join(message(1, string) for string in STRINGS)) +
                message(2, dense(ids=count, lats=count, lons=count, keys_values=())), is_raw=True, index=index)


changing = "SELECT id, lat FROM changing_idx WHERE id >= 2 AND lat < 5 ORDER BY id, lat"
write("changing", blob(HEADER, b"") + nodes(5) + nodes(4))
t.statement("CREATE VIEW changing_elements AS SELECT * FROM read_osm('${__TEST_DIR__}/changing.osm.pbf')")
t.statement("CREATE INDEX changing_idx ON changing_elements USING inverted(id)")
t.expect(changing, ["id", "lat"], [[2, 2], [2, 2], [3, 3], [3, 3], [4, 4], [4, 4]])
fewer = next(fewer for fewer in (nodes(3, index=b"i" * size) for size in range(99)) if len(fewer) == len(nodes(5)))
write("changed", blob(HEADER, b"") + fewer + nodes(4, kind=b"OSMTile"),
      " && cd $__TEST_DIR__ && touch -r changing.osm.pbf changed.osm.pbf && mv changed.osm.pbf changing.osm.pbf")
t.expect(changing, ["id", "lat"], [[2, 2], [3, 3]])
t.statement("DROP VIEW changing_elements CASCADE")

t.section("The granularity and the offsets of a block, each with and without the others.")
for name, block, places in [
    ("offsets", number(19, 10 ** 9) + number(20, -2 * 10 ** 9), [[2, 0], [2, -1]]),
    ("longitude_offset", number(20, 10 ** 9), [[1, 3], [1, 2]]),
    ("granularity", number(17, 1000), [[10, 20], [10, 10]]),
    ("granularity_and_offset", number(17, 1000) + number(19, 5 * 10 ** 8), [[10.5, 20], [10.5, 10]]),
]:
    write(name, osm(node(ID, COORDINATES), dense(ids=1, lats=1, lons=1, keys_values=()), more=block))
    t.expect(read(name, "round(lat, 6) AS lat, round(lon, 6) AS lon"), ["lat", "lon"], places)

t.section("Damaged files.")
for name, data, error in [
    ("empty", b"", "it does not start with an OSMHeader"),
    ("negative_header", b"\xff\xff\xff\xff", "it ends inside the header of a blob"),
    ("empty_header", b"\0\0\0\0", "it ends inside the header of a blob"),
    ("long_header", b"\x7f\xff\xff\xff", "it ends inside the header of a blob"),
    ("negative_blob", blob(HEADER, b"", blob_size=-1), "it ends inside a blob"),
    ("empty_blob", blob(HEADER, b"", blob_size=0), "it ends inside a blob"),
    ("huge_raw_size", blob(HEADER, b"") + blob(DATA, b"", raw_size=2 ** 31 - 1),
     "a blob claims 2147483647 bytes"),
    ("zero_raw_size", blob(HEADER, b"") + blob(DATA, b"", raw_size=0),
     "a blob claims 0 bytes"),
    ("no_data", blob(HEADER, b"") + blob(DATA, b"", codec=0), "a blob has no data"),
    ("lzma", osm(codec=4), "is compressed with LZMA, which is not supported"),
    ("bzip2", osm(codec=5), "is compressed with bzip2, which is not supported"),
    ("text", osm(node(ID, COORDINATES, tags([1], [1])), strings=(b"", b"\xff")), "has a string that is not valid UTF-8"),
    ("no_id", osm(node(COORDINATES)), "an element has no id"),
    ("no_way_id", osm(way(TAG)), "an element has no id"),
    ("no_coordinates", osm(node(ID)), "a node has no coordinates"),
    ("key", osm(node(ID, COORDINATES, tags([3], [2]))), "uses string 3 of a table of 3"),
    ("value", osm(way(ID, tags([1], [2 ** 32 - 1]))), "uses string 4294967295 of a table of 3"),
    ("role", osm(relation(roles=(100000,))), "uses string 100000 of a table of 3"),
    ("negative_role", osm(relation(roles=(-1,))), "uses string 4294967295 of a table of 3"),
    ("fewer_values", osm(node(ID, COORDINATES, tags([1, 1], [2]))),
     "has 2 tag keys and 1 tag values"),
    ("no_values", osm(way(ID, packed(2, [1]))), "has 1 tag keys and 0 tag values"),
    ("member_type", osm(relation(types=(3,))), "a member of the unknown type 3"),
    ("negative_member_type", osm(relation(types=(-1,))), "a member of the unknown type -1"),
    ("fewer_latitudes", osm(dense(ids=1000, lats=1, lons=1000, keys_values=())),
     "has 1000 dense nodes and 1 latitudes"),
    ("fewer_longitudes", osm(dense(ids=2, lons=1, keys_values=())),
     "has 2 dense nodes and 1 longitudes"),
    ("fewer_tags", osm(dense(ids=1000, lats=1000, lons=1000)), "has 1000 dense nodes and the tags of 2"),
    ("dense_key", osm(dense(keys_values=(5, 2, 0, 0))), "uses string 5 of a table of 3"),
    ("tag_without_value", osm(dense(keys_values=(1, 0, 0))), "a tag without a value"),
]:
    write(name, data)
    t.error(read(name), error)

t.section("Several threads read a large file in parts and find the same elements, also in blobs larger than a part.")
STARTS = [1, 1000, 2000, 3000, 4000, 5000, 6000, 7000, 8000]
PADDING = [700_000, 1_900_000, 10, 5_000_000, 300, 2_000_000, 800_000, 2_100_000, 64]
NODES = 300


def padded_block(first, padding):
    """A block of nodes and a field that nobody knows, whose bytes the shell adds."""
    ids = [first] + [1] * (NODES - 1)
    content = message(2, message(2, deltas(1, ids) + deltas(8, [10 ** 7] + [0] * (NODES - 1)) +
                                 deltas(9, [10 ** 7] * NODES)))
    block = content + varint(100 << 3 | 2) + varint(padding)
    data = varint(1 << 3 | 2) + varint(len(block) + padding) + block
    header = message(1, DATA) + number(3, len(data) + padding)
    return struct.pack(">i", len(header)) + header + data


write("large", blob(HEADER, b"", is_raw=True))
for first, padding in zip(STARTS, PADDING):
    octal = "".join(f"\\{byte:03o}" for byte in padded_block(first, padding))
    t.statement(f"(printf '{octal}' && head -c {padding} /dev/zero) >> $__TEST_DIR__/large.osm.pbf", kind="system ok")
total = NODES * len(STARTS)
ids = sum(NODES * first + NODES * (NODES - 1) // 2 for first in STARTS)
for threads in (1, 8):
    t.statement(f"SET threads = {threads}")
    t.expect("SELECT count(*) AS c, sum(id) AS ids, count(DISTINCT file_row_number) AS rows, max(lon) AS lon, "
             "min(lat) AS lat, count(version) AS versions FROM read_osm('${__TEST_DIR__}/large.osm.pbf')",
             ["c", "ids", "rows", "lon", "lat", "versions"], [[total, ids, total, NODES, 1, 0]])
t.statement("RESET threads")
t.statement("CREATE VIEW large_rows AS SELECT * FROM read_osm('${__TEST_DIR__}/large.osm.pbf')")
t.statement("CREATE INDEX large_idx ON large_rows USING inverted(id)")
t.expect("SELECT id, lon FROM large_idx WHERE id IN (1, 300, 3000, 3001, 3299, 8299, 8300) ORDER BY id", ["id", "lon"],
         [[1, 1], [300, 300], [3000, 1], [3001, 2], [3299, 300], [8299, 300]])
t.statement("DROP VIEW large_rows CASCADE")

COUNT = 2 ** 24 + 1
ids = varint(1 << 3 | 2) + varint(COUNT)
group = varint(2 << 3 | 2) + varint(len(ids) + COUNT) + ids
block = varint(2 << 3 | 2) + varint(len(group) + COUNT) + group
content = varint(1 << 3 | 2) + varint(len(block) + COUNT) + block
header = message(1, DATA) + number(3, len(content) + COUNT)
start = blob(HEADER, b"") + struct.pack(">i", len(header)) + header + content
t.statement(f"COPY (SELECT '\\x{start.hex()}'::bytea || convert_to(repeat(chr(2), {COUNT}), 'UTF8')) "
            "TO '${__TEST_DIR__}/dense.osm.pbf' (FORMAT BLOB)")
t.error(read("dense"), "has a block of more than 16777216 elements")
t.write()
