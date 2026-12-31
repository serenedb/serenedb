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


def blob(kind, content, raw_size=None, blob_size=None):
    data = (number(2, len(content) if raw_size is None else raw_size) +
            message(3, zlib.compress(content)))
    header = message(1, kind) + number(3, len(data) if blob_size is None else blob_size)
    return struct.pack(">i", len(header)) + header + data


def osm(*groups, block=b""):
    table = b"".join(message(1, string) for string in STRINGS)
    return (blob(HEADER, b"") +
            blob(DATA, message(1, table) + b"".join(message(2, group) for group in groups) + block))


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


def dense(ids=2, lats=2, lons=2, keys_values=(1, 2, 0, 0)):
    return message(2, deltas(1, [1] * ids) + deltas(8, [10 ** 7] * lats) +
                   deltas(9, [10 ** 7] * lons) + packed(10, keys_values))


t = Test("ST_ReadOSM reads every kind of element and refuses a damaged file: a length, a string, "
         "a member type or a number of values that the file does not hold.")
t.control("substitution on")


def write(name, data):
    octal = "".join(f"\\{byte:03o}" for byte in data)
    t.statement(f"printf '{octal}' > $__TEST_DIR__/{name}.osm.pbf", kind="system ok")


def read(name, columns="*"):
    return f"SELECT {columns} FROM ST_ReadOSM('${{__TEST_DIR__}}/{name}.osm.pbf')"


t.section("One element of every kind.")
write("good", osm(node(ID, TAG, COORDINATES), dense(), way(ID, TAG, deltas(8, [1, 1, -1])),
                  relation(roles=(1, 0), refs=(5, 1), types=(0, 2))))
t.expect(read("good"), ["kind", "id", "tags", "refs", "lat", "lon", "ref_roles", "ref_types"],
         [["node", -4, '{"(key,value)"}', "NULL", 1, 2, "NULL", "NULL"],
          ["node", 1, '{"(key,value)"}', "NULL", 1, 1, "NULL", "NULL"],
          ["node", 2, "NULL", "NULL", 2, 2, "NULL", "NULL"],
          ["way", 7, '{"(key,value)"}', "{1,2,1}", "NULL", "NULL", "NULL", "NULL"],
          ["relation", 7, '{"(key,value)"}', "{5,6}", "NULL", "NULL", "{key,NULL}",
           "{node,relation}"]])

t.section("The granularity and the offsets of a block, each with and without the others.")
for name, block, places in [
    ("offsets", number(19, 10 ** 9) + number(20, -2 * 10 ** 9), [[2, 0], [2, -1]]),
    ("longitude_offset", number(20, 10 ** 9), [[1, 3], [1, 2]]),
    ("granularity", number(17, 1000), [[10, 20], [10, 10]]),
    ("granularity_and_offset", number(17, 1000) + number(19, 5 * 10 ** 8), [[10.5, 20], [10.5, 10]]),
]:
    write(name, osm(node(ID, COORDINATES), dense(ids=1, lats=1, lons=1, keys_values=()), block=block))
    t.expect(read(name, "round(lat, 6) AS lat, round(lon, 6) AS lon"), ["lat", "lon"], places)

t.section("Damaged files.")
for name, data, error in [
    ("empty", b"", "First blob in file is not a header"),
    ("negative_header", b"\xff\xff\xff\xff", "Unexpected end of file when reading BlobHeader"),
    ("empty_header", b"\0\0\0\0", "Unexpected end of file when reading BlobHeader"),
    ("long_header", b"\x7f\xff\xff\xff", "Unexpected end of file when reading BlobHeader"),
    ("negative_blob", blob(HEADER, b"", blob_size=-1), "Unexpected end of file when reading Blob"),
    ("empty_blob", blob(HEADER, b"", blob_size=0), "Unexpected end of file when reading Blob"),
    ("huge_raw_size", blob(HEADER, b"") + blob(DATA, b"", raw_size=2 ** 31 - 1),
     "Invalid uncompressed size 2147483647 in Blob"),
    ("zero_raw_size", blob(HEADER, b"") + blob(DATA, b"", raw_size=0),
     "Invalid uncompressed size 0 in Blob"),
    ("no_id", osm(node(COORDINATES)), "An OSM element has no id"),
    ("no_way_id", osm(way(TAG)), "An OSM element has no id"),
    ("no_coordinates", osm(node(ID)), "An OSM node has no coordinates"),
    ("key", osm(node(ID, COORDINATES, tags([3], [2]))), "uses string 3 of a table of 3"),
    ("value", osm(way(ID, tags([1], [2 ** 32 - 1]))), "uses string 4294967295 of a table of 3"),
    ("role", osm(relation(roles=(100000,))), "uses string 100000 of a table of 3"),
    ("negative_role", osm(relation(roles=(-1,))), "uses string 4294967295 of a table of 3"),
    ("fewer_values", osm(node(ID, COORDINATES, tags([1, 1], [2]))),
     "has 2 tag keys and 1 tag values"),
    ("no_values", osm(way(ID, packed(2, [1]))), "has 1 tag keys and 0 tag values"),
    ("member_type", osm(relation(types=(3,))), "a member of the unknown type 3"),
    ("negative_member_type", osm(relation(types=(-1,))), "a member of the unknown type -1"),
    ("fewer_latitudes", osm(dense(ids=1000, lats=1, lons=1000)),
     "has 1000 dense nodes, 1 latitudes and 1000 longitudes"),
    ("fewer_longitudes", osm(dense(ids=2, lons=1)),
     "has 2 dense nodes, 2 latitudes and 1 longitudes"),
    ("fewer_tags", osm(dense(ids=1000, lats=1000, lons=1000)), "has 1000 dense nodes and the tags of 2"),
    ("dense_key", osm(dense(keys_values=(5, 2, 0, 0))), "uses string 5 of a table of 3"),
    ("tag_without_value", osm(dense(keys_values=(1, 0, 0))), "a tag without a value"),
]:
    write(name, data)
    t.error(read(name), error)
t.write()
