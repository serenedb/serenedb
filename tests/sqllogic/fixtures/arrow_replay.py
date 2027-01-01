import struct
import sys
from pathlib import Path


class Replay:
    def __init__(self, path):
        self.data = path.read_bytes()
        self.schema_message = self.target(8)
        self.schema = self.target(self.field(self.schema_message, 2))
        self.fields = self.target(self.field(self.schema, 1)) + 4
        second = 16 + self.number(4)
        self.message = self.target(second)
        self.batch = self.target(self.field(self.message, 2))
        self.nodes = self.target(self.field(self.batch, 1))
        self.buffers = self.target(self.field(self.batch, 2))
        self.body = second + self.number(second - 4)

    def number(self, pos, fmt="I"):
        return struct.unpack_from("<" + fmt, self.data, pos)[0]

    def target(self, pos):
        return pos + self.number(pos)

    def slot(self, table, index):
        return table - self.number(table, "i") + 4 + 2 * index

    def field(self, table, index):
        offset = self.number(self.slot(table, index), "H")
        assert offset
        return table + offset

    def column(self, index):
        return self.target(self.fields + 4 * index)

    def type_field(self, index, field=0):
        return self.field(self.target(self.field(self.column(index), 3)), field)

    def node(self, index):
        return self.nodes + 4 + 16 * index

    def buffer(self, index):
        return self.buffers + 4 + 16 * index

    def values(self, index):
        return self.body + self.number(self.buffer(index), "q")

    def change(self, name, pos, fmt, value):
        copy = bytearray(self.data)
        struct.pack_into("<" + fmt, copy, pos, value)
        (directory / f"{name}.arrows").write_bytes(copy)


directory = Path(sys.argv[1])
game = Replay(directory / "draft.arrows")
message = game.schema_message
game.change("bad_table", message, "i", message + 1)
game.change("bad_size", game.slot(message, 0) - 4, "H", 5)
game.change("bad_field", game.slot(message, 1), "H", 65535)
game.change("bad_vector", game.fields - 4, "I", 65535)
game.change("old_version", game.field(message, 0), "h", 2)
game.change("unknown_message", game.field(message, 1), "B", 88)
game.change("no_header", game.slot(message, 2), "H", 0)
game.change("negative_body", game.field(message, 3), "q", -1)
game.change("unknown_type", game.field(game.column(0), 2), "B", 88)
game.change("empty_list", game.field(game.column(0), 2), "B", 12)
game.change("integer_width", game.type_field(0), "i", 24)
game.change("float_precision", game.type_field(1), "h", 9)
game.change("half_float", game.type_field(1), "h", 0)
game.change("decimal_width", game.type_field(2, 2), "i", 24)
game.change("decimal256", game.type_field(2, 2), "i", 256)
game.change("date_unit", game.type_field(3), "h", 9)
game.change("time_unit", game.type_field(4), "h", 9)
game.change("time_width", game.type_field(4, 1), "i", 32)
game.change("interval_unit", game.type_field(5), "h", 9)
game.change("months", game.type_field(5), "h", 0)
game.change("day_time", game.type_field(5), "h", 1)
game.change("union_mode", game.type_field(10), "h", 9)
ids = game.target(game.type_field(10, 1))
game.change("default_tags", ids, "I", 0)
game.change("tag_range", ids + 4, "i", 128)
game.change("negative_rows", game.field(game.batch, 0), "q", -1)
game.change("no_nodes", game.nodes, "I", 0)
game.change("no_buffers", game.buffers, "I", 0)
game.change("null_count", game.node(0) + 8, "q", 3)
game.change("missing_row", game.node(0), "q", 1)
game.change("short_integer", game.buffer(1) + 8, "q", 4)
game.change("short_boolean", game.buffer(13) + 8, "q", 0)
game.change("short_offsets", game.buffer(15) + 8, "q", 4)
game.change("short_names", game.buffer(16) + 8, "q", 1)
game.change("decreasing", game.values(15) + 4, "i", 48)
game.change("short_array", game.node(9), "q", 3)
game.change("short_struct", game.node(11), "q", 1)
game.change("old_union", game.field(game.message, 0), "h", 3)
game.change("short_tags", game.buffer(23) + 8, "q", 1)
game.change("bad_tag", game.values(23), "B", 88)
game.change("short_member", game.node(13), "q", 1)

zipped = Replay(directory / "compressed.arrows")
features = zipped.target(zipped.field(zipped.schema, 3))
zipped.change("dictionary_replacement", features + 4, "q", 1)
compression = zipped.target(zipped.field(zipped.batch, 3))
zipped.change("compression", zipped.field(compression, 1), "B", 1)
zipped.change("codec", zipped.field(compression, 0), "B", 9)
zipped.change("missing_prefix", zipped.buffer(1) + 8, "q", 4)
zipped.change("negative_size", zipped.values(1), "q", -2)
