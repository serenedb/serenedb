import hashlib
import socket
import struct

PROTOCOL = 196608
CANCEL_REQUEST = 80877102


class QueryError(Exception):
    def __init__(self, fields):
        self.fields = fields
        self.sqlstate = fields.get("C", "")
        message = fields.get("M", "query failed")
        detail = fields.get("D")
        super().__init__(f"{message} ({detail})" if detail else message)


class Result:
    def __init__(self, columns, rows, tag):
        self.columns = columns
        self.rows = rows
        self.tag = tag

    def text(self):
        return [tuple(None if v is None else v.decode(errors="replace") for v in row) for row in self.rows]


def _fields(body):
    fields = {}
    for part in body.split(b"\0"):
        if part:
            fields[chr(part[0])] = part[1:].decode(errors="replace")
    return fields


def _row(body):
    count = struct.unpack_from("!H", body)[0]
    pos = 2
    values = []
    for _ in range(count):
        size = struct.unpack_from("!i", body, pos)[0]
        pos += 4
        if size < 0:
            values.append(None)
        else:
            values.append(body[pos:pos + size])
            pos += size
    return tuple(values)


def _columns(body):
    count = struct.unpack_from("!H", body)[0]
    pos = 2
    columns = []
    for _ in range(count):
        end = body.index(b"\0", pos)
        type_oid = struct.unpack_from("!I", body, end + 7)[0]
        columns.append((body[pos:end].decode(errors="replace"), type_oid))
        pos = end + 1 + 18
    return columns


def _message(kind, payload=b""):
    return kind + struct.pack("!I", len(payload) + 4) + payload


class Connection:
    def __init__(self, host, port, user="postgres", database="postgres", password="postgres",
                 timeout=3600.0):
        self.host = host
        self.port = port
        self.pid = None
        self.key = None
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.reader = self.sock.makefile("rb", buffering=1 << 16)
        params = b"".join(k.encode() + b"\0" + v.encode() + b"\0" for k, v in (
            ("user", user), ("database", database), ("application_name", "sdb-bench")))
        body = struct.pack("!I", PROTOCOL) + params + b"\0"
        self.sock.sendall(struct.pack("!I", len(body) + 4) + body)
        while True:
            kind, body = self._read()
            if kind == b"R":
                code = struct.unpack_from("!I", body)[0]
                if code == 3:
                    self.sock.sendall(_message(b"p", password.encode() + b"\0"))
                elif code == 5:
                    inner = hashlib.md5(password.encode() + user.encode()).hexdigest()
                    outer = hashlib.md5(inner.encode() + body[4:8]).hexdigest()
                    self.sock.sendall(_message(b"p", b"md5" + outer.encode() + b"\0"))
                elif code != 0:
                    raise ConnectionError(f"authentication method {code} is not supported: use trust")
            elif kind == b"K":
                self.pid, self.key = struct.unpack_from("!II", body)
            elif kind == b"E":
                raise QueryError(_fields(body))
            elif kind == b"Z":
                return

    def _read(self):
        head = self.reader.read(5)
        if len(head) < 5:
            raise ConnectionError("the server closed the connection")
        size = struct.unpack_from("!I", head, 1)[0] - 4
        body = self.reader.read(size) if size else b""
        if len(body) < size:
            raise ConnectionError("the server closed the connection")
        return head[:1], body

    def settimeout(self, seconds):
        self.sock.settimeout(seconds)

    def query(self, sql):
        self.sock.sendall(_message(b"Q", sql.encode() + b"\0"))
        columns, rows, tag, error = [], [], "", None
        while True:
            kind, body = self._read()
            if kind == b"D":
                rows.append(_row(body))
            elif kind == b"T":
                columns, rows = _columns(body), []
            elif kind == b"C":
                tag = body[:-1].decode(errors="replace")
            elif kind == b"E" and error is None:
                error = QueryError(_fields(body))
            elif kind == b"Z":
                if error:
                    raise error
                return Result(columns, rows, tag)

    def cancel(self):
        if self.pid is None:
            return
        with socket.create_connection((self.host, self.port), timeout=10) as s:
            s.sendall(struct.pack("!IIII", 16, CANCEL_REQUEST, self.pid, self.key))

    def close(self):
        try:
            self.sock.sendall(_message(b"X"))
        except OSError:
            pass
        try:
            self.reader.close()
        finally:
            self.sock.close()
