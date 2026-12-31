import struct
import sys
from pathlib import Path


class I64(int):
    pass


def varint(number):
    result = bytearray()
    while number >= 128:
        result.append(128 | (number & 127))
        number >>= 7
    result.append(number)
    return bytes(result)


def compact(value):
    if isinstance(value, bool):
        return (1 if value else 2), b""
    if isinstance(value, int):
        return (6 if isinstance(value, I64) else 5), varint(2 * value if value >= 0 else -2 * value - 1)
    if isinstance(value, bytes):
        return 8, varint(len(value)) + value
    if isinstance(value, list):
        items = [compact(v) for v in value]
        return 9, bytes([len(items) << 4 | items[0][0]]) + b"".join(data for _, data in items)
    result = bytearray()
    previous = 0
    for field, item in sorted(value.items()):
        kind, payload = compact(item)
        delta = field - previous
        if delta < 16:
            result.append(delta << 4 | kind)
        else:
            result.append(kind)
            result.extend(varint(field * 2))
        result.extend(payload)
        previous = field
    result.append(0)
    return 12, bytes(result)


def column(physical=1, converted=None, *, logical=None, width=None, precision=None, name=b"hooks"):
    result = {1: physical, 3: 0, 4: name}
    if width is not None:
        result[2] = width
    if converted is not None:
        result[6] = converted
    if precision is not None:
        result.update({7: 2, 8: precision})
    if logical is not None:
        result[10] = logical
    return result


def match(name, field=None, *, schema=None, data=struct.pack("<i", 322), header=None,
          metadata=None, external=False, index=False):
    field = field or column()
    schema = schema or [{4: b"draft", 5: 1}, field]
    page = {1: 0, 2: len(data), 3: len(data)}
    page.update(header if header is not None else {5: {1: 1, 2: 0, 3: 3, 4: 3}})
    prefix = compact({1: 1, 2: 0, 3: 0, 6: {}})[1] if index else b""
    body = prefix + compact(page)[1] + data
    meta = {1: field[1], 2: [0, 3], 3: [field[4]], 4: 0, 5: I64(1), 6: I64(len(body)),
            7: I64(len(body)), 9: I64(4 + len(prefix))}
    if index:
        meta[10] = I64(4)
    if metadata:
        meta.update(metadata)
    chunk = {2: I64(0), 3: meta}
    if external:
        chunk[1] = b"pord-weather.parquet"
    group = {1: [chunk], 2: I64(len(body)), 3: I64(1)}
    footer = compact({1: 1, 2: schema, 3: I64(1), 4: [group], 7: [{1: {}}]})[1]
    (directory / f"{name}.parquet").write_bytes(b"PAR1" + body + footer + struct.pack("<I", len(footer)) + b"PAR1")


directory = Path(sys.argv[1])
match("index", index=True)
match("millis", column(1, 7), data=struct.pack("<i", 202000))
match("micros", column(2, 8), data=struct.pack("<q", 202000001))
point = struct.pack("<BIdd", 1, 1, 32, 2)
match("roshan", column(6, logical={18: {1: b"OGC:CRS84"}}), data=struct.pack("<I", len(point)) + point)

match("empty", schema=[{4: b"draft", 5: 0}])
match("root", schema=[{4: b"draft", 5: 0}, column()])
match("missing_pick", schema=[{4: b"draft", 5: 2}, column()])
match("short_map", schema=[{4: b"draft", 5: 1, 6: 2}, column()])
match("single_map", schema=[{4: b"draft", 5: 2, 6: 2}, column(name=b"key"), column(name=b"value")])
match("variant", schema=[{4: b"draft", 5: 2, 10: {16: {}}}, column(name=b"metadata"), column(name=b"value")])
match("fixed", column(7))
match("decimal", column(1, 5))
match("decimal_float", column(4, 5, precision=9))
match("utf8", column(1, 0))
match("bson", column(6, 20))
match("wrong_millis", column(2, 7))
match("wrong_micros", column(1, 8))
match("no_time_unit", column(2, logical={7: {1: False, 2: {}}}))
match("no_timestamp_unit", column(2, logical={8: {1: False, 2: {}}}))

match("external", external=True)
match("offset_data", metadata={9: I64(-1)})
match("negative_page", header={2: -1})
match("missing_v1", header={})
match("missing_v2", header={1: 3})
match("encoding", header={5: {1: 1, 2: 4, 3: 3, 4: 3}})
match("compression", metadata={4: 3})
match("levels", header={1: 3, 8: {1: 1, 2: 0, 3: 1, 4: 0, 5: 5, 6: 0, 7: True}}, metadata={4: 1})

for name, field in {
    "BOOLEAN": column(0), "INTEGER": column(), "BIGINT": column(2), "UINTEGER": column(1, 13),
    "UBIGINT": column(2, 14), "FLOAT": column(4), "DOUBLE": column(5),
    "FLOAT16": column(7, logical={15: {}}, width=2), "UUID": column(7, logical={14: {}}, width=16),
    "DATE": column(1, 6), "TIME": column(2, 8), "TIME_NS": column(2, logical={7: {1: False, 2: {3: {}}}}),
    "TIMETZ": column(2, logical={7: {1: True, 2: {2: {}}}}),
    "TIMESTAMP": column(2, 10), "TIMESTAMP_NS": column(2, logical={8: {1: False, 2: {3: {}}}}),
    "INT96": column(3), "decimal32": column(1, 5, precision=9), "decimal64": column(2, 5, precision=18),
}.items():
    size = (1, 4, 8, 12, 4, 8, 4, field.get(2))[field[1]]
    match(f"stats_{name}", field, data=bytes(size), metadata={12: {6: b"mmr"}})
