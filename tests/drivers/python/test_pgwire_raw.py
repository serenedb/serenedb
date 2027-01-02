"""Raw pg-wire v3 protocol tests (no client driver).

Exercises the protocol surface drivers cannot reach or do not pin down:
exact message sequences (ParseComplete/EmptyQueryResponse/PortalSuspended),
Parse semantics (empty query, multi-statement 42601, failed-Parse name
recovery, duplicate 42P05), COPY FROM STDIN framing over both protocols,
cursor paging with max_rows including the paged-then-unlimited drain, and
binary result format.
"""

from __future__ import annotations

import itertools
import json
import select
import socket
import struct
import threading
import time
from datetime import datetime, timedelta

import pytest
from spec_loader import conn_kwargs


def _cstr(x: str) -> bytes:
    return x.encode() + b"\0"


def _frame(t: str, payload: bytes = b"") -> bytes:
    return t.encode() + struct.pack("!I", len(payload) + 4) + payload


class WireConn:
    """Minimal pg-wire v3 client: framed messages, no driver logic."""

    def __init__(self):
        kw = conn_kwargs()
        self.sock = socket.create_connection((kw["host"], kw["port"]))
        params = (
            _cstr("user")
            + _cstr(kw["user"])
            + _cstr("database")
            + _cstr(kw["dbname"])
            + b"\0"
        )
        self.sock.sendall(struct.pack("!II", len(params) + 8, 196608) + params)
        self.cancel_key = b""
        while True:
            t, p = self.read_msg()
            if t == "Z":
                break
            if t == "K":
                self.cancel_key = p
            if t == "E":
                raise RuntimeError(f"startup error: {p!r}")

    def cancel(self):
        """CancelRequest on a connection of its own; returns once the server took it."""
        kw = conn_kwargs()
        with socket.create_connection((kw["host"], kw["port"])) as sock:
            sock.sendall(struct.pack("!II", 8 + len(self.cancel_key), 80877102)
                         + self.cancel_key)
            assert sock.recv(1) == b""

    def close(self):
        try:
            self.send("X")
        finally:
            self.sock.close()

    def _recv_exact(self, n: int) -> bytes:
        buf = b""
        while len(buf) < n:
            chunk = self.sock.recv(n - len(buf))
            if not chunk:
                raise EOFError("connection closed")
            buf += chunk
        return buf

    def read_msg(self):
        t = self._recv_exact(1)
        (ln,) = struct.unpack("!I", self._recv_exact(4))
        return t.decode(), self._recv_exact(ln - 4)

    def send(self, t: str, payload: bytes = b""):
        self.sock.sendall(_frame(t, payload))

    def parse(self, name: str, query: str, oids=()):
        payload = _cstr(name) + _cstr(query) + struct.pack("!H", len(oids))
        for oid in oids:
            payload += struct.pack("!I", oid)
        self.send("P", payload)

    def bind(
        self,
        portal: str,
        stmt: str,
        params=(),
        result_format: int | None = None,
        formats=(),
    ):
        payload = _cstr(portal) + _cstr(stmt) + struct.pack("!H", len(formats))
        for fmt in formats:
            payload += struct.pack("!H", fmt)
        payload += struct.pack("!H", len(params))
        for v in params:
            if v is None:
                payload += struct.pack("!i", -1)
            else:
                payload += struct.pack("!I", len(v)) + v
        if result_format is None:
            payload += struct.pack("!H", 0)
        else:
            payload += struct.pack("!HH", 1, result_format)
        self.send("B", payload)

    def describe(self, what: str, name: str = ""):
        # what: 'S' (prepared statement) or 'P' (portal).
        self.send("D", what.encode() + _cstr(name))

    def execute(self, portal: str, max_rows: int = 0):
        self.send("E", _cstr(portal) + struct.pack("!I", max_rows))

    def sync(self):
        self.send("S")

    def drain_to_ready(self):
        msgs = []
        while True:
            t, p = self.read_msg()
            msgs.append((t, p))
            if t == "Z":
                return msgs

    def run(self, query: str):
        """Extended-protocol round trip for setup statements."""
        self.parse("", query)
        self.bind("", "")
        self.execute("")
        self.sync()
        return self.drain_to_ready()

    def run_ok(self, query: str):
        msgs = self.run(query)
        assert not errors(msgs), (query, errors(msgs))
        return msgs


def types(msgs):
    return [t for t, _ in msgs]


def errors(msgs):
    out = []
    for t, p in msgs:
        if t != "E":
            continue
        fields = {}
        for part in p.split(b"\0"):
            if part:
                fields[chr(part[0])] = part[1:].decode()
        out.append(fields)
    return out


def rows(msgs):
    return [p for t, p in msgs if t == "D"]


def tags(msgs):
    return [p for t, p in msgs if t == "C"]


def statuses(msgs):
    """ReadyForQuery transaction-status bytes: 'I' idle, 'T' in txn, 'E' aborted."""
    return [chr(p[0]) for t, p in msgs if t == "Z"]


def notices(msgs):
    """NoticeResponse ('N') messages decoded into field dicts."""
    out = []
    for t, p in msgs:
        if t != "N":
            continue
        fields = {}
        for part in p.split(b"\0"):
            if part:
                fields[chr(part[0])] = part[1:].decode()
        out.append(fields)
    return out


def sqlstates(msgs):
    return [e.get("C") for e in errors(msgs)]


def param_status(msgs):
    """ParameterStatus ('S') messages as (name, value) pairs."""
    out = []
    for t, p in msgs:
        if t == "S":
            parts = p.split(b"\0")
            out.append((parts[0].decode(), parts[1].decode()))
    return out


def described_columns(msgs):
    """RowDescription ('T') columns as (name, table_oid, attnum, type_oid,
    type_len, type_modifier, format) tuples."""
    for t, p in msgs:
        if t == "T":
            (ncols,) = struct.unpack("!H", p[:2])
            off, cols = 2, []
            for _ in range(ncols):
                e = p.index(b"\0", off)
                name = p[off:e].decode()
                off = e + 1
                cols.append((name, *struct.unpack("!IhIhih", p[off : off + 18])))
                off += 18
            return cols
    return None


def row_description(msgs):
    """RowDescription ('T') columns as (name, type_oid, type_modifier) tuples."""
    cols = described_columns(msgs)
    return cols and [(name, oid, typmod) for name, _, _, oid, _, typmod, _ in cols]


def await_copied(poller, table, count, at_least=False):
    deadline = time.time() + 10
    op = ">=" if at_least else "="
    while first_field(poller.run(
            "select count(*) from pg_stat_progress_copy "
            f"where relid = '{table}'::regclass and tuples_processed {op} {count}")) != b"1":
        assert time.time() < deadline, f"COPY into {table} never took {count} rows"
        time.sleep(0.05)


def first_field(msgs):
    """First column of the first DataRow as raw bytes (text format)."""
    r = rows(msgs)[0]
    (ncols,) = struct.unpack("!H", r[:2])
    assert ncols >= 1, r
    (ln,) = struct.unpack("!i", r[2:6])
    return r[6 : 6 + ln]


def all_fields(msgs):
    """All columns of the first DataRow as raw bytes; None for SQL NULL."""
    r = rows(msgs)[0]
    (ncols,) = struct.unpack("!H", r[:2])
    out = []
    off = 2
    for _ in range(ncols):
        (ln,) = struct.unpack("!i", r[off : off + 4])
        off += 4
        if ln == -1:
            out.append(None)
        else:
            out.append(r[off : off + ln])
            off += ln
    return out


PGCOPY_SIGNATURE = b"PGCOPY\n\xff\r\n\x00"


@pytest.fixture()
def conn():
    c = WireConn()
    yield c
    c.close()


def test_query_of_a_vanished_client_ends(conn):
    query = "SELECT i, repeat('x', 100) FROM range(3000000) t(i) ORDER BY i -- vanished"
    victim = WireConn()
    victim.send("Q", _cstr(query))
    victim.sock.close()
    probe = (
        "SELECT count(*) FROM pg_stat_activity "
        "WHERE query LIKE '%-- vanished' AND pid <> pg_backend_pid()"
    )
    deadline = time.monotonic() + 60
    while first_field(conn.run_ok(probe)) != b"0":
        assert time.monotonic() < deadline, "the query outlived its client"
        time.sleep(0.2)


@pytest.mark.parametrize("leave", ["close", "half-close", "reset"])
def test_a_query_that_writes_nothing_ends_with_its_client(conn, leave):
    marker = f"-- quiet {leave}"
    victim = WireConn()
    victim.send("Q", _cstr(
        f"SELECT sum(i) FROM range(9000000000000000000) t(i) {marker}"))
    probe = (
        "SELECT count(*) FROM pg_stat_activity WHERE state = 'active' "
        f"AND query LIKE '%{marker}' AND pid <> pg_backend_pid()"
    )
    try:
        deadline = time.monotonic() + 30
        while first_field(conn.run_ok(probe)) == b"0":
            assert time.monotonic() < deadline, "the query never started"
            time.sleep(0.05)
        left = time.monotonic()
        if leave == "half-close":
            victim.sock.shutdown(socket.SHUT_WR)
        elif leave == "reset":
            victim.sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER,
                                   struct.pack("ii", 1, 0))
            victim.sock.close()
        else:
            victim.sock.close()
        while first_field(conn.run_ok(probe)) != b"0":
            assert time.monotonic() - left < 10, "the query outlived its client"
            time.sleep(0.01)
    finally:
        victim.sock.close()


def test_startup_rejects_missing_user():
    # PG requires a user name in the startup packet (SQLSTATE 28000); without it
    # the server must not silently fall back to a default user.
    kw = conn_kwargs()
    sock = socket.create_connection((kw["host"], kw["port"]))
    try:

        def recv_exact(n: int) -> bytes:
            buf = b""
            while len(buf) < n:
                chunk = sock.recv(n - len(buf))
                if not chunk:
                    raise EOFError("connection closed")
                buf += chunk
            return buf

        params = _cstr("database") + _cstr(kw["dbname"]) + b"\0"
        sock.sendall(struct.pack("!II", len(params) + 8, 196608) + params)
        msg_type = recv_exact(1)
        assert msg_type == b"E", f"expected ErrorResponse, got {msg_type!r}"
        (length,) = struct.unpack("!I", recv_exact(4))
        body = recv_exact(length - 4)
        fields = {
            chr(f[0]): f[1:].decode("latin1", "replace")
            for f in body.split(b"\0")
            if f
        }
        assert fields.get("C") == "28000", fields
    finally:
        sock.close()


def _startup_packet(protocol: int, *params: str, end: bytes = b"\0") -> bytes:
    body = struct.pack("!I", protocol) + b"".join(map(_cstr, params)) + end
    return struct.pack("!I", len(body) + 4) + body


SSL_REQUEST = struct.pack("!II", 8, 80877103)
GSS_REQUEST = struct.pack("!II", 8, 80877104)


@pytest.mark.parametrize(
    "packets, code, message",
    [
        ([_startup_packet(196608, "user", "postgres", "replication", "maybe")],
         "22023", 'invalid value for parameter "replication": "maybe"'),
        ([_startup_packet(196608, "user", "postgres", "replication", "database")],
         "0A000", "replication connections are not supported by SereneDB"),
        ([_startup_packet(2 << 16, "user", "postgres")],
         "0A000", "unsupported frontend protocol 2.0: server supports 3.0 to 3.2"),
        ([_startup_packet(196608, "user", "postgres", end=b"")],
         "08P01", "invalid startup packet layout: expected terminator as last byte"),
        ([_startup_packet(196608, "user", "postgres", end=b"\0\0")],
         "08P01", "invalid startup packet layout: expected terminator as last byte"),
        ([_startup_packet(196608, end=b"user\0postgres")],
         "08P01", "invalid startup packet layout: expected terminator as last byte"),
        ([GSS_REQUEST, GSS_REQUEST], "08P01", "received duplicate GSSENCRequest"),
        ([SSL_REQUEST, SSL_REQUEST], "08P01", "received duplicate SSLRequest"),
    ],
)
def test_startup_refusals_say_why(packets, code, message):
    kw = conn_kwargs()
    with socket.create_connection((kw["host"], kw["port"]), timeout=30) as sock:
        for packet in packets[:-1]:
            sock.sendall(packet)
            if (answer := sock.recv(1)) != b"N":
                pytest.skip(f"the server answers {answer!r}: it has TLS")
        sock.sendall(packets[-1])
        reply = b""
        while chunk := sock.recv(4096):
            reply += chunk
    assert reply[:1] == b"E", reply
    (refused,) = errors([("E", reply[5:])])
    assert (refused["S"], refused["C"], refused["M"]) == ("FATAL", code, message)


def _startup_collect(extra_params: dict[str, str], user: str | None = None):
    """Open a raw trust connection with extra startup params; collect every
    message from AuthenticationOk through the terminating ReadyForQuery (or an
    ErrorResponse if the connection is refused)."""
    kw = conn_kwargs()
    sock = socket.create_connection((kw["host"], kw["port"]))

    def recv_exact(n: int) -> bytes:
        buf = b""
        while len(buf) < n:
            chunk = sock.recv(n - len(buf))
            if not chunk:
                raise EOFError("connection closed")
            buf += chunk
        return buf

    params = (
        _cstr("user")
        + _cstr(user or kw["user"])
        + _cstr("database")
        + _cstr(kw["dbname"])
    )
    for k, v in extra_params.items():
        params += _cstr(k) + _cstr(v)
    params += b"\0"
    sock.sendall(struct.pack("!II", len(params) + 8, 196608) + params)
    msgs = []
    try:
        while True:
            t = recv_exact(1).decode()
            (ln,) = struct.unpack("!I", recv_exact(4))
            msgs.append((t, recv_exact(ln - 4)))
            if t in ("Z", "E"):
                return msgs
    finally:
        sock.close()


def test_startup_non_utf8_client_encoding_accepted_with_warning():
    # A valid-but-non-UTF8 client_encoding (LATIN1) is a normal startup GUC every
    # PG client may send (JDBC/.NET/psql). serenedb is UTF8-only and cannot
    # transcode, but PG accepts it -- so the session must NOT be refused. serenedb
    # keeps UTF8 (reported in the burst) and emits a WARNING NoticeResponse before
    # ReadyForQuery. Regression: serenedb dropped the whole connection (08000-ish
    # ErrorResponse) over a parameter PG honors.
    m = _startup_collect({"client_encoding": "LATIN1"})
    t = types(m)
    assert "Z" in t and "E" not in t, t  # connection survived to ReadyForQuery
    # client_encoding is reported as UTF8 in the startup burst (not LATIN1).
    assert dict(param_status(m)).get("client_encoding") == "UTF8", param_status(m)
    # Exactly one WARNING NoticeResponse names the ignored encoding.
    warns = [n for n in notices(m) if "client_encoding" in n.get("M", "")]
    assert len(warns) == 1, notices(m)
    assert warns[0].get("S") == "WARNING" and warns[0].get("C") == "01000", warns
    assert "LATIN1" in warns[0]["M"] and "UTF8" in warns[0]["M"], warns


def test_startup_refused_role_setting_is_a_warning(conn):
    login, group = "drv_refused_role_setting", "drv_refused_role_group"
    conn.run_ok(f"DROP ROLE IF EXISTS {login}, {group}")
    conn.run_ok(f"CREATE ROLE {login} LOGIN")
    conn.run_ok(f"CREATE ROLE {group}")
    try:
        conn.run_ok(f"GRANT {group} TO {login}")
        conn.run_ok(f"ALTER ROLE {login} SET role = '{group}'")
        conn.run_ok(f"ALTER ROLE {login} SET application_name = 'stored'")
        conn.run_ok(f"REVOKE {group} FROM {login}")
        m = _startup_collect({}, user=login)
        assert "Z" in types(m) and "E" not in types(m), errors(m)
        status = dict(param_status(m))
        assert status.get("application_name") == "stored", status
        warns = notices(m)
        assert [n.get("S") for n in warns] == ["WARNING"], warns
        assert group in warns[0]["M"], warns
    finally:
        conn.run_ok(f"DROP ROLE {login}, {group}")


def test_startup_options_apply_settings():
    m = _startup_collect(
        {
            "options": r"-c statement_timeout=5000 --application-name=raw\ options"
            r" -cIntervalStyle=iso_8601 -c DateStyle=SQL,\ DMY"
        }
    )
    assert "Z" in types(m) and "E" not in types(m), errors(m)
    status = dict(param_status(m))
    assert status.get("application_name") == "raw options", status
    assert status.get("IntervalStyle") == "iso_8601", status
    assert status.get("DateStyle") == "SQL, DMY", status


@pytest.mark.parametrize(
    "options, message",
    [
        ("-x", "invalid command-line argument for server process: -x"),
        (
            "statement_timeout=1",
            "invalid command-line argument for server process: statement_timeout=1",
        ),
        ("-c statement_timeout", "-c statement_timeout requires a value"),
        ("--statement-timeout", "--statement-timeout requires a value"),
        ("-c", "invalid command-line argument for server process: -c"),
    ],
)
def test_startup_options_refuse_bad_switches(options, message):
    m = _startup_collect({"options": options})
    assert [(e.get("S"), e.get("C"), e.get("M")) for e in errors(m)] == [
        ("FATAL", "42601", message)
    ]


def test_startup_options_bad_value_is_fatal():
    m = _startup_collect({"options": "-c statement_timeout=nan"})
    assert [(e.get("S"), e.get("C")) for e in errors(m)] == [("FATAL", "22023")]


def test_startup_parameter_bad_value_is_fatal():
    m = _startup_collect({"statement_timeout": "nan"})
    assert [(e.get("S"), e.get("C")) for e in errors(m)] == [("FATAL", "22023")]


def _versioned_session(protocol: int, *options: str):
    """A session with this protocol version: its socket, its pid and cancel key,
    and the NegotiateProtocolVersion messages."""
    kw = conn_kwargs()
    sock = socket.create_connection((kw["host"], kw["port"]), timeout=30)
    sock.sendall(_startup_packet(protocol, "user", kw["user"],
                                 "database", kw["dbname"], *options))
    messages = _until_ready(sock)
    assert not errors(messages), errors(messages)
    (key,) = [body for t, body in messages if t == "K"]
    return sock, *struct.unpack("!I", key[:4]), key[4:], [
        body for t, body in messages if t == "v"]


def _until_ready(sock):
    received = sock.makefile("rb")
    messages = []
    while not messages or messages[-1][0] not in "ZE":
        kind, size = struct.unpack("!cI", received.read(5))
        messages.append((kind.decode(), received.read(size - 4)))
    return messages


def _request_cancel(pid: int, key: bytes):
    kw = conn_kwargs()
    with socket.create_connection((kw["host"], kw["port"]), timeout=30) as sock:
        sock.sendall(struct.pack("!III", 12 + len(key), 80877102, pid) + key)
        assert sock.recv(1) == b"", "a cancel request gets no answer"


@pytest.mark.parametrize("protocol, options, key_size, negotiated", [
    (196608, (), 4, []),
    (196609, (), 4, []),
    (196610, (), 32, []),
    (196608 + 9999, (), 32, [struct.pack("!ii", 196610, 0)]),
    (196610, ("_pq_.x", "1"), 32, [struct.pack("!ii", 196610, 1) + _cstr("_pq_.x")]),
])
def test_cancel_keys_are_long_from_protocol_3_2_on(protocol, options, key_size,
                                                   negotiated):
    sock, pid, key, versions = _versioned_session(protocol, *options)
    with sock:
        assert len(key) == key_size
        assert versions == negotiated
        sock.sendall(_frame("Q", _cstr("select pg_backend_pid()")))
        assert int(first_field(_until_ready(sock))) == pid


@pytest.mark.parametrize("protocol", [196608, 196610])
def test_only_the_whole_key_cancels(conn, protocol):
    sock, pid, key, _ = _versioned_session(protocol)
    with sock:
        sock.sendall(_frame("Q", _cstr("select pg_sleep(60)")))
        running = f"select 1 from pg_stat_activity where pid = {pid} and state = 'active'"
        deadline = time.monotonic() + 30
        while not rows(conn.run(running)):
            assert time.monotonic() < deadline, "the query never started"
            time.sleep(0.05)
        wrong = bytes([key[0] ^ 1]) + key[1:]
        for other in (b"", key[:3], key[:4] if len(key) > 4 else key + bytes(28),
                      key + b"\0", wrong, bytes(300)):
            _request_cancel(pid, other)
        _request_cancel(pid ^ 1, key)
        time.sleep(0.2)
        assert rows(conn.run(running)), "a wrong key stopped the query"
        _request_cancel(pid, key)
        (canceled,) = errors(_until_ready(sock))
        assert canceled["C"] == "57014"


def test_startup_unrecognized_protocol_option_is_negotiated():
    m = _startup_collect({"_pq_.sdb_unknown": "on"})
    assert "Z" in types(m) and "E" not in types(m), errors(m)
    assert [body for t, body in m if t == "v"] == [
        struct.pack("!ii", 196608, 1) + _cstr("_pq_.sdb_unknown")
    ]


def test_startup_utf8_client_encoding_no_warning():
    # The matching encoding (UTF8 and its aliases) applies cleanly: connection up,
    # no client_encoding NoticeResponse.
    for enc in ("UTF8", "utf-8"):
        m = _startup_collect({"client_encoding": enc})
        assert "Z" in types(m) and "E" not in types(m), (enc, types(m))
        assert [n for n in notices(m) if "client_encoding" in n.get("M", "")] == [], (
            enc,
            notices(m),
        )


def test_startup_role_parameter_sets_the_current_role():
    other = WireConn()
    try:
        other.run_ok("CREATE ROLE ns_startup_role")
        try:
            m = _startup_collect({"role": "ns_startup_role"})
            assert "Z" in types(m) and "E" not in types(m), types(m)
            assert dict(param_status(m)).get("is_superuser") == "off", param_status(m)
        finally:
            other.run_ok("DROP ROLE ns_startup_role")
    finally:
        other.close()


def test_startup_search_path_parameter_applies():
    m = _startup_collect({"search_path": "pg_catalog"})
    assert "Z" in types(m) and "E" not in types(m), types(m)
    assert dict(param_status(m)).get("search_path") == "pg_catalog", param_status(m)


def _run_with(conn, query: str, params=()):
    conn.parse("", query)
    conn.bind("", "", params=params)
    conn.execute("")
    conn.sync()
    msgs = conn.drain_to_ready()
    assert not errors(msgs), (query, errors(msgs))
    return msgs


def test_execute_in_a_named_statement_runs_the_statement_as_it_is_now(conn):
    conn.run_ok("DROP TABLE IF EXISTS named_exec_kv")
    conn.run_ok("CREATE TABLE named_exec_kv (k INT PRIMARY KEY, v TEXT)")
    conn.run_ok("INSERT INTO named_exec_kv VALUES (1, 'one'), (2, 'two')")
    conn.run_ok(
        "PREPARE named_exec_byk(INT) AS SELECT v FROM named_exec_kv WHERE k = $1")
    conn.parse("named_exec_s1", "EXECUTE named_exec_byk(1)")
    conn.sync()
    assert not errors(conn.drain_to_ready())

    def run_named():
        conn.bind("", "named_exec_s1")
        conn.execute("")
        conn.sync()
        msgs = conn.drain_to_ready()
        assert not errors(msgs), errors(msgs)
        return all_fields(msgs)

    def executions(name: str) -> bytes:
        return first_field(conn.run_ok(
            "SELECT generic_plans + custom_plans FROM pg_prepared_statements "
            f"WHERE name = '{name}'"))

    assert run_named() == [b"one"]
    conn.run_ok("EXECUTE named_exec_byk(2)")
    assert run_named() == [b"one"]
    assert executions("named_exec_byk") == b"3"
    conn.run_ok("DEALLOCATE named_exec_byk")
    conn.run_ok(
        "PREPARE named_exec_byk(INT) AS "
        "SELECT upper(v) FROM named_exec_kv WHERE k = $1")
    assert run_named() == [b"ONE"]
    assert run_named() == [b"ONE"]
    assert executions("named_exec_byk") == b"2"
    conn.run_ok("DEALLOCATE named_exec_byk")
    conn.run_ok(
        "PREPARE named_exec_byk(INT) AS "
        "UPDATE named_exec_kv SET v = 'uno' WHERE k = $1")
    conn.bind("", "named_exec_s1")
    conn.execute("")
    conn.sync()
    msgs = conn.drain_to_ready()
    assert not errors(msgs), errors(msgs)
    assert tags(msgs) == [b"UPDATE 1\x00"], tags(msgs)

    conn.run_ok("PREPARE named_exec_now AS SELECT now() IS NOT NULL AS ok")
    assert all_fields(_run_with(conn, "EXECUTE named_exec_now")) == [b"t"]
    assert all_fields(_run_with(conn, "EXECUTE named_exec_now")) == [b"t"]
    assert executions("named_exec_now") == b"2"
    conn.run_ok("DEALLOCATE ALL")
    conn.run_ok("DROP TABLE named_exec_kv")


def test_untyped_parameters_keep_their_numeric_value(conn):
    conn.run_ok("DROP TABLE IF EXISTS untyped_price")
    conn.run_ok("CREATE TABLE untyped_price (price NUMERIC(5,2))")
    conn.run_ok("INSERT INTO untyped_price VALUES (100.00)")
    assert all_fields(_run_with(
        conn, "SELECT price * $1 = 15 FROM untyped_price", (b"0.15",))) == [b"t"]
    assert all_fields(_run_with(
        conn, "SELECT price + $1 = 1100.255 FROM untyped_price",
        (b"1000.255",))) == [b"t"]
    assert all_fields(_run_with(
        conn, "SELECT 1.5 + $1 = 1001.75", (b"1000.25",))) == [b"t"]
    assert all_fields(_run_with(
        conn, "SELECT $1 * price = 15 FROM untyped_price", (b"0.15",))) == [b"t"]
    assert all_fields(_run_with(
        conn, "SELECT price - $1 = 99.001 FROM untyped_price",
        (b"0.999",))) == [b"t"]
    assert all_fields(_run_with(
        conn, "SELECT price % $1 = 0.1 FROM untyped_price", (b"0.3",))) == [b"t"]
    assert all_fields(_run_with(
        conn, "SELECT mod(price, $1) = 0.1 FROM untyped_price",
        (b"0.3",))) == [b"t"]
    _run_with(conn, "UPDATE untyped_price SET price = price * $1", (b"1.10",))
    assert first_field(conn.run_ok("SELECT price FROM untyped_price")) == b"110.00"
    conn.run_ok("DROP TABLE untyped_price")


def test_untyped_parameters_compared_with_a_column_take_its_type(conn):
    conn.run_ok("DROP TABLE IF EXISTS untyped_scale")
    conn.run_ok("CREATE TABLE untyped_scale (price NUMERIC(5,2))")
    conn.run_ok("INSERT INTO untyped_scale VALUES (100.00)")
    assert all_fields(_run_with(
        conn, "SELECT price = $1 FROM untyped_scale", (b"100.001",))) == [b"t"]
    assert all_fields(_run_with(
        conn, "SELECT price = ANY($1) FROM untyped_scale",
        (b"{100.001}",))) == [b"t"]
    assert all_fields(_run_with(
        conn, "SELECT price <> ALL($1) FROM untyped_scale",
        (b"{100.001}",))) == [b"f"]
    assert all_fields(_run_with(
        conn, "SELECT price = $1::numeric FROM untyped_scale",
        (b"100.001",))) == [b"f"]
    conn.run_ok("DROP TABLE untyped_scale")


def test_a_null_parameter_declared_numeric_is_a_bare_numeric(conn):
    numeric_38_10 = ((38 << 16) | 10) + 4
    for query, oid in (("SELECT $1", 1700), ("SELECT $1", 1231)):
        conn.parse("", query, oids=(oid,))
        conn.bind("", "", params=(None,))
        conn.describe("P", "")
        conn.execute("")
        conn.sync()
        msgs = conn.drain_to_ready()
        assert not errors(msgs), errors(msgs)
        assert row_description(msgs) == [("?column?", oid, numeric_38_10)]
        assert all_fields(msgs) == [None]


def test_an_untyped_token_list_parameter_is_text(conn):
    assert all_fields(_run_with(
        conn, "SELECT filter_tokens($1, lambda x: length(x) > 1)",
        (b"{a,bb}",))) == [b"{bb}"]


def test_geometry_parameters_take_what_the_server_sends(conn):
    point = "0101000000000000000000F03F0000000000000040"
    conn.run_ok("DROP TABLE IF EXISTS geometry_params")
    conn.run_ok("CREATE TABLE geometry_params (id INT, g geometry, a geometry[])")
    _run_with(conn, "INSERT INTO geometry_params VALUES (1, $1, $2)",
              (point.encode(), b"{POINT(3 4):NULL}"))
    conn.parse("", "INSERT INTO geometry_params VALUES (2, $1, NULL)")
    conn.bind("", "", params=(bytes.fromhex(point),), formats=(1,))
    conn.execute("")
    conn.sync()
    assert not errors(conn.drain_to_ready())
    assert all_fields(conn.run_ok(
        "SELECT ST_AsText(g), a FROM geometry_params WHERE id = 1")) == [
            b"POINT (1 2)", b"{010100000000000000000008400000000000001040:NULL}"]
    assert all_fields(conn.run_ok(
        "SELECT ST_AsText(g), a FROM geometry_params WHERE id = 2")) == [
            b"POINT (1 2)", None]
    conn.run_ok("DROP TABLE geometry_params")


def test_sql_execute_of_an_empty_statement_is_0a000(conn):
    conn.parse("sql_empty", "")
    conn.sync()
    assert not errors(conn.drain_to_ready())
    assert [e["C"] for e in errors(conn.run("execute sql_empty"))] == ["0A000"]
    assert rows(conn.run_ok("select 1"))


def test_empty_query_extended(conn):
    conn.parse("", "")
    conn.bind("", "")
    conn.send("D", b"S" + _cstr(""))
    conn.send("D", b"P" + _cstr(""))
    conn.execute("")
    conn.sync()
    assert types(conn.drain_to_ready()) == ["1", "2", "t", "n", "n", "I", "Z"]


def test_multi_statement_parse_is_42601(conn):
    conn.parse("", "select 1; select 2")
    conn.sync()
    errs = errors(conn.drain_to_ready())
    assert len(errs) == 1
    assert errs[0].get("C") == "42601"
    assert "multiple commands" in errs[0].get("M", "")


def test_failed_parse_does_not_define_name(conn):
    conn.parse("stale_test", "selecct 1 frommm nowhere(")
    conn.sync()
    assert errors(conn.drain_to_ready())
    # PG precedence: the failed Parse must not have defined the name.
    conn.parse("stale_test", "select 42")
    conn.bind("", "stale_test")
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert "E" not in types(m)
    assert len(rows(m)) == 1 and rows(m)[0].endswith(b"42")


def test_missing_unnamed_statement_and_portal(conn):
    for send, expected in (
        (lambda: conn.bind("", ""), ("26000", "unnamed prepared statement does not exist")),
        (lambda: conn.describe("S", ""), ("26000", "unnamed prepared statement does not exist")),
        (lambda: conn.execute(""), ("34000", 'portal "" does not exist')),
    ):
        send()
        conn.sync()
        m = conn.drain_to_ready()
        assert [(e["C"], e["M"]) for e in errors(m)] == [expected], errors(m)


def test_duplicate_named_statement_is_42p05(conn):
    conn.parse("dup_test", "select 1")
    conn.sync()
    assert not errors(conn.drain_to_ready())
    conn.parse("dup_test", "select 2")
    conn.sync()
    errs = errors(conn.drain_to_ready())
    assert len(errs) == 1 and errs[0].get("C") == "42P05"


def test_activity_shows_the_statement_a_bind_or_a_parse_refuses(conn):
    session = WireConn()
    try:
        pid = first_field(session.run_ok("select pg_backend_pid()")).decode()
        prepared = "SELECT $1::int AS refused_param"
        session.parse("refused_named", prepared)
        session.sync()
        assert not errors(session.drain_to_ready())

        def refused(send, sqlstate, query):
            session.run_ok("SELECT 'other statement'")
            send()
            session.sync()
            assert sqlstates(session.drain_to_ready()) == [sqlstate]
            assert first_field(conn.run_ok(
                f"select query from pg_stat_activity where pid = {pid}")) == query.encode()

        refused(lambda: session.bind("", "refused_named", params=(b"abc",)),
                "22P02", prepared)
        refused(lambda: session.bind("", "refused_named"), "08P01", prepared)
        refused(lambda: session.parse("refused_named", "SELECT 1 AS refused_duplicate"),
                "42P05", "SELECT 1 AS refused_duplicate")
        refused(lambda: session.parse("", "PIVOT refused_missing ON c USING sum(v)"),
                "42P01", "PIVOT refused_missing ON c USING sum(v)")
    finally:
        session.close()


def test_describe_of_a_select_in_a_failed_transaction_is_25p02(conn):
    conn.parse("aborted_describe", "select 1")
    conn.sync()
    assert not errors(conn.drain_to_ready())
    conn.run_ok("begin")
    m = conn.run("select * from no_such_table_for_describe")
    assert errors(m) and statuses(m) == ["E"]
    conn.describe("S", "aborted_describe")
    conn.sync()
    m = conn.drain_to_ready()
    assert [e["C"] for e in errors(m)] == ["25P02"], errors(m)
    assert "t" not in types(m) and statuses(m) == ["E"]
    conn.run_ok("rollback")


def _list_of_parameters(count: int) -> str:
    return "select [" + ", ".join(f"${i}::int" for i in range(1, count + 1)) + "]"


@pytest.mark.faults
@pytest.mark.usefixtures("own_server")
def test_describe_of_more_parameters_than_the_limit_is_54000(conn):
    conn.run_ok("set GLOBAL sdb_faults='parameter_limit_100'")
    conn.parse("widest_params", _list_of_parameters(100))
    conn.describe("S", "widest_params")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    (description,) = [p for t, p in m if t == "t"]
    assert struct.unpack("!H", description[:2])[0] == 100
    conn.parse("too_many_params", _list_of_parameters(101))
    conn.describe("S", "too_many_params")
    conn.sync()
    m = conn.drain_to_ready()
    assert [(e["C"], e["M"]) for e in errors(m)] == [
        ("54000", "statement exceeds maximum allowed number of parameters (100)")
    ], errors(m)
    assert "t" not in types(m)
    m = conn.run_ok("select 42")
    assert rows(m)[0].endswith(b"42")


def test_parameterized_select_with_type_hint(conn):
    conn.parse("", "select $1::int4 + 1", oids=(23,))
    conn.bind("", "", params=(b"41",))
    conn.send("D", b"P" + _cstr(""))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert len(rows(m)) == 1 and rows(m)[0].endswith(b"42")


def test_bind_param_count_mismatch_is_08p01(conn):
    # PG rejects a Bind whose parameter count differs from the prepared
    # statement's at Bind time (08P01, ERRCODE_PROTOCOL_VIOLATION), before
    # BindComplete -- not later at Execute. Regression: serenedb used to emit
    # BindComplete and surface the mismatch only at Execute with XX000.
    conn.parse("pc_mismatch", "select $1::int4")
    conn.sync()
    assert not errors(conn.drain_to_ready())

    # Too few parameters: error at Bind, no BindComplete.
    conn.bind("", "pc_mismatch", params=())
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert "2" not in types(m)
    errs = errors(m)
    assert len(errs) == 1 and errs[0].get("C") == "08P01"
    assert errs[0].get("M") == (
        'bind message supplies 0 parameters, '
        'but prepared statement "pc_mismatch" requires 1'
    )

    # Too many parameters: same rejection, still no BindComplete.
    conn.bind("", "pc_mismatch", params=(b"1", b"2"))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert "2" not in types(m)
    assert sqlstates(m) == ["08P01"]

    # The matching count still binds and executes (statement survives the error).
    conn.bind("", "pc_mismatch", params=(b"7",))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert "E" not in types(m), errors(m)
    assert "2" in types(m) and len(rows(m)) == 1 and rows(m)[0].endswith(b"7")


@pytest.mark.parametrize(
    "message, payload, problem",
    [
        ("P", b"unterminated", "malformed Parse message"),
        ("P", _cstr("s") + b"select 1", "malformed Parse message"),
        ("P", _cstr("s") + _cstr("select 1") + b"\0", "malformed Parse message"),
        ("P", _cstr("s") + _cstr("select 1") + b"\0\2" + b"\0" * 7,
         "malformed Parse message"),
        ("B", _cstr("") + b"unterminated", "malformed Bind message"),
        ("B", _cstr("") + _cstr("one") + b"\0", "malformed Bind message"),
        ("B", _cstr("") + _cstr("one") + b"\0\1\0", "malformed Bind message"),
        ("B", _cstr("") + _cstr("one") + b"\0\1\0\2", "invalid format code: 2"),
        ("B", _cstr("") + _cstr("one") + b"\0\0", "malformed Bind message"),
        ("B", _cstr("") + _cstr("one") + b"\0\0\0\1\0\0", "malformed Bind message"),
        ("B", _cstr("") + _cstr("one") + b"\0\0\0\1" + struct.pack("!i", 2) + b"1",
         "invalid parameter length: 2"),
        ("B", _cstr("") + _cstr("one") + b"\0\0\0\1" + struct.pack("!i", -2),
         "invalid parameter length: -2"),
        ("B", _cstr("") + _cstr("one") + b"\0\0\0\1" + struct.pack("!i", 1) + b"1",
         "malformed Bind message"),
        ("D", b"", "malformed Describe message"),
        ("D", b"Sone", "malformed Describe message"),
        ("D", b"S" + _cstr("one") + b"\0", "malformed Describe message"),
        ("D", b"X" + _cstr("one"), "invalid Describe target"),
        ("E", b"unterminated", "malformed Execute message"),
        ("E", _cstr("") + b"\0\0", "malformed Execute message"),
        ("C", b"P", "malformed Close message"),
        ("C", b"X" + _cstr("one"), "invalid Close target"),
    ],
)
def test_a_broken_message_is_refused_and_the_session_goes_on(
        conn, message, payload, problem):
    conn.parse("one", "select $1::int4")
    conn.send(message, payload)
    conn.sync()
    refused = errors(conn.drain_to_ready())
    assert [(e["C"], e["M"]) for e in refused] == [("08P01", problem)]
    assert first_field(conn.run_ok("select 7")) == b"7"


def test_a_message_over_the_size_limit_ends_the_session():
    conn = WireConn()
    with conn.sock:
        conn.sock.sendall(b"Q" + struct.pack("!I", 0x7FFFFFFF))
        (refused,) = errors([conn.read_msg()])
        assert (refused["S"], refused["C"], refused["M"]) == (
            "FATAL", "54000", "incoming message exceeds maximum size")
        assert conn.sock.recv(1) == b""


def test_fast_path_function_call_rejected_gracefully(conn):
    # The legacy fast-path FunctionCall ('F') sub-protocol is unsupported. The
    # server must reject it with 0A000 and KEEP the connection (PG keeps it on a
    # fast-path error), not FATAL-close as it would for an unknown message type.
    # Body: function oid 0, 0 arg-format codes, 0 args, result-format 0.
    conn.send("F", struct.pack("!IHHH", 0, 0, 0, 0))
    m = conn.drain_to_ready()
    assert sqlstates(m) == ["0A000"]
    # Connection survives: a subsequent query still runs.
    m2 = conn.run("select 1")
    assert "E" not in types(m2), errors(m2)
    assert rows(m2) and rows(m2)[0].endswith(b"1")


def test_invalid_message_type_is_fatal_then_closed():
    c = WireConn()
    try:
        c.send("z")
        t, p = c.read_msg()
        assert t == "E", (t, p)
        assert b"SFATAL\0" in p and b"C08P01\0" in p, p
        c.sock.settimeout(5)
        assert c.sock.recv(1) == b""
    finally:
        c.sock.close()


def test_terminate_closes_a_client_that_is_not_reading(conn):
    # pg_terminate_backend on a session whose client stopped reading mid-result:
    # once the client reads again it gets the rest and then EOF. The stop used to
    # share one wake with the session's last write, so the send writer finished
    # that write, went back to waiting, and never closed the socket.
    victim = WireConn()
    try:
        pid = int(first_field(victim.run("select pg_backend_pid()")))
        victim.send("Q", _cstr("select repeat('x', 1000) from range(40000)"))
        assert select.select([victim.sock], [], [], 10)[0], "the result never started"
        assert "E" not in types(conn.run(f"select pg_terminate_backend({pid})"))
        victim.sock.settimeout(10)
        while victim.sock.recv(1 << 20):
            pass
    finally:
        victim.sock.close()


@pytest.mark.parametrize("signal, created", [
    ("cancel", [b"raw_behind_next", b"raw_behind_pipelined"]),
    ("terminate", []),
])
def test_what_arrived_behind_a_statement_runs_after_a_cancel_only(conn, signal,
                                                                 created):
    tables = ("raw_behind_same", "raw_behind_next", "raw_behind_pipelined")
    victim = WireConn()
    try:
        pid = int(first_field(victim.run("select pg_backend_pid()")))
        session = f"from pg_stat_activity where pid = {pid}"
        victim.sock.sendall(
            _frame("Q", _cstr(f"select pg_sleep(60); create table {tables[0]}(a int)"))
            + _frame("Q", _cstr(f"create table {tables[1]}(a int)"))
            + _frame("P", _cstr("") + _cstr(f"create table {tables[2]}(a int)") + bytes(2))
            + _frame("B", bytes(8))
            + _frame("E", bytes(5))
            + _frame("S"))
        deadline = time.monotonic() + 30
        while first_field(conn.run_ok(
                f"select count(*) {session} and state = 'active' "
                "and query like 'select pg_sleep%'")) == b"0":
            assert time.monotonic() < deadline, "the statement never started"
            time.sleep(0.05)
        conn.run_ok(f"select pg_{signal}_backend({pid})")
        if signal == "cancel":
            assert sqlstates(victim.drain_to_ready()) == ["57014"]
            for _ in created:
                assert tags(victim.drain_to_ready()) == [b"CREATE TABLE\0"]
        else:
            while first_field(conn.run_ok(f"select count(*) {session}")) != b"0":
                assert time.monotonic() < deadline, "the session never ended"
                time.sleep(0.05)
        found = conn.run_ok(
            f"select relname from pg_class where relname in {tables} order by relname")
        assert [first_field([("D", row)]) for row in rows(found)] == created
    finally:
        victim.sock.close()
        for table in tables:
            conn.run_ok(f"drop table if exists {table}")


@pytest.mark.parametrize("query", ["", "select pg_sleep(30)"])
def test_terminated_session_learns_why(conn, query):
    # As PostgreSQL: the last message of a session that an administrator ends is
    # a FATAL 57P01, whether it waited for a command or was running one.
    victim = WireConn()
    try:
        pid = int(first_field(victim.run("select pg_backend_pid()")))
        if query:
            victim.send("Q", _cstr(query))
            running = f"select 1 from pg_stat_activity where pid = {pid} and state = 'active'"
            deadline = time.time() + 10
            while not rows(conn.run(running)):
                assert time.time() < deadline, "the query never started"
                time.sleep(0.05)
        conn.run_ok(f"select pg_terminate_backend({pid})")
        victim.sock.settimeout(10)
        received = [victim.read_msg()]
        while received[-1][0] != "E":
            received.append(victim.read_msg())
        [error] = errors(received)
        assert (error["S"], error["C"]) == ("FATAL", "57P01"), error
        assert error["M"] == "terminating connection due to administrator command"
        assert victim.sock.recv(1) == b""
    finally:
        victim.sock.close()


def test_set_local_revert_not_reported(conn):
    # PG emits GUC ParameterStatus only at ReadyForQuery, after the implicit
    # block commit reverts a SET LOCAL -- so a set-then-reverted SET LOCAL nets
    # to no message. Regression: serenedb reported the value per-dispatch (before
    # the revert) and never corrected it, so the client saw a reverted GUC as set.
    try:
        # Simple multi-statement => implicit block; SET LOCAL reverts at commit.
        conn.send("Q", _cstr("set local search_path = 'sl_probe'; select 1"))
        m = conn.drain_to_ready()
        assert "E" not in types(m), errors(m)
        assert "search_path" not in dict(param_status(m)), param_status(m)

        # Extended: the SET LOCAL Execute must NOT emit ParameterStatus before
        # Sync (reporting is batched to ReadyForQuery), and the Sync commit
        # reverts it with no report.
        conn.parse("", "set local search_path = 'sl_probe2'")
        conn.bind("", "")
        conn.execute("")
        conn.send("H")  # Flush: force the accumulated replies out before Sync
        pre_sync = []
        while True:
            t, p = conn.read_msg()
            pre_sync.append((t, p))
            if t == "C":  # CommandComplete for the SET -- stop before Sync
                break
        assert "search_path" not in dict(param_status(pre_sync)), param_status(pre_sync)
        conn.sync()
        m2 = conn.drain_to_ready()
        assert "search_path" not in dict(param_status(m2)), param_status(m2)

        # A persistent SET is still reported (at ReadyForQuery).
        m3 = conn.run("set search_path = 'sl_keep'")
        assert dict(param_status(m3)).get("search_path") == "sl_keep", param_status(m3)
    finally:
        conn.run_ok("reset search_path")


def test_rowdescription_domain_sends_base_type(conn):
    # A domain is sent as its base type, so clients decode it without knowing the domain, a domain over a domain as
    # the bottom base, and an array of a domain as the base's array type (PG sends the array type of the domain).
    setup = [
        "create type wire_dom_enum as enum ('x', 'y')",
        "create domain wire_dom_int as int4",
        "create domain wire_dom_over as wire_dom_int",
        "create domain wire_dom_e as wire_dom_enum",
    ]
    try:
        for sql in setup:
            m = conn.run(sql)
            assert "E" not in types(m), errors(m)
        enum_oid = int(first_field(conn.run("select 'wire_dom_enum'::regtype::oid")))
        conn.send("Q", _cstr(
            "select 1::wire_dom_int as a, 2::wire_dom_over as b, 'x'::wire_dom_e as c, array[1]::wire_dom_int[] as d"))
        m = conn.drain_to_ready()
        assert "E" not in types(m), errors(m)
        cols = row_description(m)
        assert cols == [("a", 23, -1), ("b", 23, -1), ("c", enum_oid, -1), ("d", 1007, -1)], cols
    finally:
        for name in ("wire_dom_e", "wire_dom_over", "wire_dom_int"):
            conn.run(f"drop domain if exists {name}")
        conn.run("drop type if exists wire_dom_enum")


def test_rowdescription_numeric_typmod(conn):
    # PG sends the real atttypmod; for numeric(p,s) it's ((p<<16)|s)+4 so clients
    # (JDBC getPrecision/getScale, psycopg .precision/.scale) recover the declared
    # precision/scale. Regression: serenedb hardcoded -1. An array reports its
    # element's modifier; varchar/temporal stay -1 (DuckDB doesn't retain those).
    def typmods(sql):
        conn.send("Q", _cstr(sql))
        return row_description(conn.drain_to_ready())

    assert typmods("select 1.23::numeric(10,2) as n") == [("n", 1700, 655366)]
    assert typmods("select [1.5::numeric(8,3)] as a") == [("a", 1231, 524295)]
    assert typmods("select 1::int4 as i") == [("i", 23, -1)]
    assert typmods("select 'x'::text as t") == [("t", 25, -1)]


def test_char_oid18_param_roundtrip(conn):
    # "char" (OID 18) must decode a bound parameter as a 1-byte char, symmetric
    # with how a result of that type is rendered. Regression: Oid2Type(18)
    # returned TINYINT, so binding 'A' failed with 22P02 (can't parse "A" as int).
    conn.parse("", "select $1", oids=(18,))
    conn.bind("", "", params=(b"A",))
    conn.send("D", b"P" + _cstr(""))  # Describe portal -> RowDescription
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert "E" not in types(m), errors(m)
    cols = row_description(m)
    assert cols and cols[0][1] == 18, cols  # result type oid 18 ("char")
    assert first_field(m) == b"A"


@pytest.mark.parametrize(
    "param, text",
    [(b"A", b"A"), (b"\0", b""), (b"\xc3", b"\\303")],
)
def test_char_oid18_binary_param(conn, param, text):
    conn.parse("", "select $1::text", oids=(18,))
    conn.bind("", "", params=(param,), formats=(1,))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert "E" not in types(m), errors(m)
    assert first_field(m) == text


@pytest.mark.parametrize(
    "query, value",
    [
        ("select 'A'::\"char\"", b"A"),
        ("select 'abc'::\"char\"", b"a"),
        ("select ''::\"char\"", b"\0"),
        ("select '\\303'::\"char\"", b"\xc3"),
    ],
)
def test_char_oid18_binary_result(conn, query, value):
    conn.parse("", query)
    conn.bind("", "", result_format=1)
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert "E" not in types(m), errors(m)
    assert first_field(m) == value


@pytest.mark.parametrize(
    "param, text",
    [(b"abc", b"a"), (b"\\101", b"A"), (b"\xc3\xa9", b"\\303"), (b"", b"")],
)
def test_char_oid18_text_param(conn, param, text):
    conn.parse("", "select $1::text", oids=(18,))
    conn.bind("", "", params=(param,))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert "E" not in types(m), errors(m)
    assert first_field(m) == text


@pytest.mark.parametrize(
    "oid, fmt, param, sqlstate",
    [
        (27, 0, b"abc", "22P02"),
        (18, 1, b"ab", "22P03"),
        (1562, 1, b"\x00\x00\x00", "22P03"),
        (1562, 1, struct.pack("!i", -1), "22P03"),
        (1562, 1, struct.pack("!i", 9) + b"\xff", "22P03"),
        (3904, 0, b"garbage", "22P02"),
        (3904, 1, b"", "22P03"),
        (3904, 1, b"\x02", "22P03"),
        (3904, 1, b"\x02\xff\xff\xff\xfe", "22P03"),
        (4451, 0, b"{garbage}", "22P02"),
        (4451, 0, b"garbage", "22P02"),
        (4451, 1, b"\x00\x00\x00", "22P03"),
        (4451, 1, b"\xff\xff\xff\xff", "22P03"),
        (4451, 1, b"\x00\x00\x00\x01", "22P03"),
        (4451, 1, b"\x00\x00\x00\x01\xff\xff\xff\xfe", "22P03"),
        (22, 0, b"a b", "22P02"),
        (1007, 0, b"{{1,2},{3,4}}", "22P02"),
        (1020, 0, b'{"(1,1),(0,0)","(2,2),(1,1)"}', "22P02"),
        (1033, 0, b"garbage", "22P02"),
        (1033, 0, b"nobody_missing=r/postgres", "42704"),
        (2205, 0, b"no_such_table_x", "42P01"),
        (114, 0, b"x", "22P02"),
        (114, 0, b"[1] 2", "22P02"),
        (114, 1, b"{x}", "22P02"),
        (3802, 1, b"\x01[1 2]", "22P02"),
        (1700, 1, b"\x00", "08P01"),
        (1231, 0, b"{1,2", "22P02"),
        (1231, 0, b"{" * 100000 + b"1" + b"}" * 100000, "54001"),
        (1231, 1, struct.pack("!iiI", 100000, 0, 1700) +
         struct.pack("!ii", 1, 1) * 100000 + struct.pack("!i", -1), "54001"),
    ],
)
def test_malformed_parameter_is_refused(conn, oid, fmt, param, sqlstate):
    conn.parse("", "select $1::text", oids=(oid,))
    conn.bind("", "", params=(param,), formats=(fmt,))
    conn.execute("")
    conn.sync()
    assert sqlstates(conn.drain_to_ready()) == [sqlstate]


@pytest.mark.parametrize("levels", [6000, 9000, 12000, 16000, 25000])
@pytest.mark.parametrize("query", [
    "select $1 is null",
    "select $1 = $1",
    "select $1 < $1",
    "select distinct $1",
    "select $1 as a order by a",
    "select count(*) from deep_arrays where x = $1",
    "select count(*) from deep_arrays where x <> $1",
    "explain select count(*) from deep_arrays where x = $1",
])
def test_a_deeply_nested_array_never_ends_the_server(conn, query, levels):
    conn.send("Q", _cstr("CREATE TEMP TABLE deep_arrays (x numeric[]); "
                         "INSERT INTO deep_arrays VALUES ('{1,2}')"))
    conn.drain_to_ready()
    param = (struct.pack("!iiI", levels, 0, 1700) + struct.pack("!ii", 1, 1) * levels
             + struct.pack("!i", -1))
    conn.parse("", query, oids=(1231,))
    conn.bind("", "", params=(param,), formats=(1,))
    conn.execute("")
    conn.sync()
    assert sqlstates(conn.drain_to_ready()) in ([], ["54001"], ["42846"])


def test_the_text_of_a_deeply_nested_array_never_ends_the_server(conn):
    levels = 25000
    conn.parse("", "select $1 is null", oids=(1231,))
    conn.bind("", "", params=(b"{" * levels + b"1" + b"}" * levels,))
    conn.execute("")
    conn.sync()
    assert sqlstates(conn.drain_to_ready()) in ([], ["54001"])


@pytest.mark.parametrize(
    "sql, param, sqlstate, message",
    [
        ("select $1::int4", b"abc", "22P02",
         'invalid input syntax for type integer: "abc"'),
        ("select $1::int2", b"99999", "22003",
         'value "99999" is out of range for type smallint'),
        ("select $1::date", b"2024-13-01", "22008",
         'date/time field value out of range: "2024-13-01"'),
    ],
)
def test_malformed_typed_parameter_names_the_value(conn, sql, param, sqlstate,
                                                   message):
    conn.parse("", sql, oids=(0,))
    conn.bind("", "", params=(param,))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert sqlstates(m) == [sqlstate]
    assert [(e.get("M"), e.get("W")) for e in errors(m)] == [
        (message, "unnamed portal parameter $1 = '...'")
    ]


@pytest.mark.parametrize(
    "sql, oid, fmt, param, message",
    [
        ("select $1::text", 25, 0, b"a\x00b",
         'invalid byte sequence for encoding "UTF8": 0x00'),
        ("select $1::text", 25, 1, b"a\x00b",
         'invalid byte sequence for encoding "UTF8": 0x00'),
        ("select $1::text", 25, 0, b"a\xffb",
         'invalid byte sequence for encoding "UTF8": 0xff'),
        ("select $1::text", 25, 1, b"a\xffb",
         'invalid byte sequence for encoding "UTF8": 0xff'),
        ("select $1::int4", 23, 0, b"1\x00",
         'invalid byte sequence for encoding "UTF8": 0x00'),
        ("select $1::text", 25, 1, b"a" * 10 + b"\x00" + b"a" * 89,
         'invalid byte sequence for encoding "UTF8": 0x00'),
        ("select $1::text", 25, 1, b"a" * 70 + b"\x00" + b"a" * 29,
         'invalid byte sequence for encoding "UTF8": 0x00'),
        ("select $1::text", 25, 1, b"a" * 10 + b"\xff" + b"a" * 89,
         'invalid byte sequence for encoding "UTF8": 0xff'),
        ("select $1::text", 25, 1, b"a" * 70 + b"\xff" + b"a" * 29,
         'invalid byte sequence for encoding "UTF8": 0xff'),
        ("select $1::text", 25, 1, b"a" * 63 + b"\xc3",
         'invalid byte sequence for encoding "UTF8": 0xc3'),
        ("select $1::text", 25, 1, b"a" * 300 + b"\x00" + b"a" * 299,
         'invalid byte sequence for encoding "UTF8": 0x00'),
        ("select $1::text", 25, 1, b"a" * 300 + b"\xff" + b"a" * 299,
         'invalid byte sequence for encoding "UTF8": 0xff'),
        ("select $1::text", 25, 1,
         b"a" * 100 + "\u00e9".encode() + b"a" * 200 + b"\xff" + b"a" * 297,
         'invalid byte sequence for encoding "UTF8": 0xff'),
        ("select $1::text", 25, 1, b"a" * 599 + b"\xc3",
         'invalid byte sequence for encoding "UTF8": 0xc3'),
        ("select $1::json", 114, 1, b'"a\xffb"',
         'invalid byte sequence for encoding "UTF8": 0xff'),
        ("select $1::jsonb", 3802, 1, b'\x01"a\x00b"',
         'invalid byte sequence for encoding "UTF8": 0x00'),
        ("select $1::xml", 142, 1, b"<a>\xff</a>",
         'invalid byte sequence for encoding "UTF8": 0xff'),
        ("select $1::text[]", 1009, 1,
         struct.pack("!6i", 1, 0, 25, 1, 1, 3) + b"a\xffb",
         'invalid byte sequence for encoding "UTF8": 0xff'),
        ("select $1::text[]", 1009, 1,
         struct.pack("!6i", 1, 0, 25, 1, 1, 3) + b"a\x00b",
         'invalid byte sequence for encoding "UTF8": 0x00'),
        ("select $1::tsquery::text", 0, 1, b"a\x00b",
         'invalid byte sequence for encoding "UTF8": 0x00'),
        ("select $1::tsquery::text", 0, 1, b"a\xffb",
         'invalid byte sequence for encoding "UTF8": 0xff'),
    ],
)
def test_parameter_text_must_be_utf8_without_zero_bytes(conn, sql, oid, fmt,
                                                        param, message):
    conn.parse("", sql, oids=(oid,))
    conn.bind("", "", params=(param,), formats=(fmt,))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert sqlstates(m) == ["22021"]
    assert [(e.get("M"), e.get("W")) for e in errors(m)] == [
        (message, "unnamed portal parameter $1 = '...'")
    ]


@pytest.mark.parametrize(
    "param",
    [
        b"a" * 64,
        b"a" * 100,
        b"a" * 63 + "\u00e9".encode() + b"a" * 35,
        "\u00e9".encode() * 100,
        b"a" * 600,
        b"a" * 300 + "\u00e9".encode() + b"a" * 298,
        "\u00e9".encode() * 300,
    ],
)
def test_binary_text_parameter_of_any_length_arrives_whole(conn, param):
    conn.parse("", "select $1::text", oids=(25,))
    conn.bind("", "", params=(param,), formats=(1,))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert errors(m) == []
    assert first_field(m) == param


def test_malformed_parameter_of_a_named_portal_names_the_portal(conn):
    conn.parse("", "select $1::int4", oids=(0,))
    conn.bind("p1", "", params=(b"abc",))
    conn.execute("p1")
    conn.sync()
    m = conn.drain_to_ready()
    assert sqlstates(m) == ["22P02"]
    assert [(e.get("M"), e.get("W")) for e in errors(m)] == [
        ('invalid input syntax for type integer: "abc"',
         "portal \"p1\" parameter $1 = '...'")
    ]


@pytest.mark.parametrize(
    "param, sqlstate, message",
    [
        (b"abc", "22P02", 'invalid input syntax for type numeric: "abc"'),
        (b"123456", "22003", "numeric field overflow"),
    ],
)
def test_malformed_column_parameter_is_refused(conn, param, sqlstate, message):
    conn.run_ok("drop table if exists raw_bad_numeric_param")
    conn.run_ok("create table raw_bad_numeric_param (n numeric(5,2))")
    conn.parse("", "insert into raw_bad_numeric_param values ($1)", oids=(0,))
    conn.bind("", "", params=(param,))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert sqlstates(m) == [sqlstate], errors(m)
    assert errors(m)[0]["M"] == message
    assert first_field(
        conn.run_ok("select count(*) from raw_bad_numeric_param")) == b"0"
    conn.run_ok("drop table raw_bad_numeric_param")


def test_malformed_map_parameter_is_refused(conn):
    conn.parse("", "select $1::MAP(INT, INT)::text", oids=(0,))
    conn.bind("", "", params=(b'{"(1,2)"x}',), formats=(0,))
    conn.execute("")
    conn.sync()
    assert sqlstates(conn.drain_to_ready()) == ["22P02"]


def _micros_since_2000(*parts):
    return (datetime(*parts) - datetime(2000, 1, 1)) // timedelta(microseconds=1)


def _record(*fields):
    out = struct.pack("!i", len(fields))
    for oid, value in fields:
        out += struct.pack("!Ii", oid, len(value)) + value
    return out


def _array_of(oid, *elements):
    out = struct.pack("!iiIii", 1, 0, oid, len(elements), 1)
    for element in elements:
        out += struct.pack("!i", len(element)) + element
    return out


@pytest.mark.parametrize("nbits", [0, 1, 7, 8, 9, 63, 64, 65, 88, 89, 137])
def test_binary_bit_parameter_and_array_element(conn, nbits):
    payload = (b"\x95\x3b\xe7" * 6)[:(nbits + 7) // 8]
    bits = struct.pack("!i", nbits) + payload
    expected = "".join(f"{byte:08b}" for byte in payload)[:nbits].encode()
    conn.parse("", "SELECT a, b, bit_count(b) FROM "
                   "(SELECT $1::varbit AS a, ($2::varbit[])[2] AS b) t")
    conn.bind("", "", params=(bits, _array_of(1562, struct.pack("!i", 0), bits)),
              formats=(1,))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert all_fields(m) == [expected, expected, str(expected.count(b"1")).encode()]


_TS = _micros_since_2000(2024, 1, 2, 3, 4, 5)
_TS_MS = _micros_since_2000(2024, 1, 2, 3, 4, 5, 123000)
_TS_US = _micros_since_2000(2024, 1, 2, 3, 4, 5, 123456)


@pytest.mark.parametrize(
    "sql, fmt, param, expected",
    [
        ("select $1::tinyint = -5::tinyint", 0, b"-5", b"t"),
        ("select $1::utinyint = 200::utinyint", 0, b"200", b"t"),
        ("select $1::usmallint = 60000::usmallint", 0, b"60000", b"t"),
        ("select $1::uinteger = 4000000000::uinteger", 0, b"4000000000", b"t"),
        ("select $1::hugeint = '170141183460469231731687303715884105727'::hugeint",
         0, b"170141183460469231731687303715884105727", b"t"),
        ("select $1::uhugeint = '340282366920938463463374607431768211455'::uhugeint",
         0, b"340282366920938463463374607431768211455", b"t"),
        ("select $1::time_ns = '01:02:03.123456789'::time_ns", 0,
         b"01:02:03.123456789", b"t"),
        ("select $1::timestamp_s = '2024-01-02 03:04:05'::timestamp_s", 0,
         b"2024-01-02 03:04:05", b"t"),
        ("select $1::timestamp_ms = '2024-01-02 03:04:05.123'::timestamp_ms", 0,
         b"2024-01-02 03:04:05.123", b"t"),
        ("select $1::timestamp_ns = '2024-01-02 03:04:05.123456789'::timestamp_ns",
         0, b"2024-01-02 03:04:05.123456789", b"t"),
        ("select $1::timestamptz_ns = "
         "'2024-01-02 03:04:05.123456789+00'::timestamptz_ns",
         0, b"2024-01-02 03:04:05.123456789+00", b"t"),
        ("select ($1::STRUCT(a INTEGER, b VARCHAR)).b", 0, b"(1,x)", b"x"),
        ("select $1::bignum = '123'::bignum", 0, b"123", b"t"),
        ("select $1::tinyint = -5::tinyint", 1, struct.pack("!h", -5), b"t"),
        ("select $1::utinyint = 200::utinyint", 1, struct.pack("!h", 200), b"t"),
        ("select $1::usmallint = 60000::usmallint", 1, struct.pack("!i", 60000),
         b"t"),
        ("select $1::uinteger = 4000000000::uinteger", 1,
         struct.pack("!q", 4000000000), b"t"),
        ("select $1::money = '12.34'::money", 1, struct.pack("!q", 1234), b"t"),
        ("select $1::time_ns = '01:02:03.123456'::time_ns", 1,
         struct.pack("!q", 3723123456), b"t"),
        ("select $1::timestamp_s = '2024-01-02 03:04:05'::timestamp_s", 1,
         struct.pack("!q", _TS), b"t"),
        ("select $1::timestamp_ms = '2024-01-02 03:04:05.123'::timestamp_ms", 1,
         struct.pack("!q", _TS_MS), b"t"),
        ("select $1::timestamp_ns = '2024-01-02 03:04:05.123456'::timestamp_ns", 1,
         struct.pack("!q", _TS_US), b"t"),
        ("select $1::timestamptz_ns = "
         "'2024-01-02 03:04:05.123456+00'::timestamptz_ns", 1,
         struct.pack("!q", _TS_US), b"t"),
        ("select $1::macaddr = '08:00:2b:01:02:03'::macaddr", 1,
         bytes.fromhex("08002b010203"), b"t"),
        ("select $1::macaddr8 = '08:00:2b:01:02:03:04:05'::macaddr8", 1,
         bytes.fromhex("08002b0102030405"), b"t"),
        ("select $1::bit(3) = B'101'", 1, struct.pack("!i", 3) + b"\xa0", b"t"),
        ("select ($1::STRUCT(a INTEGER, b VARCHAR)).b", 1,
         _record((23, struct.pack("!i", 1)), (25, b"x")), b"x"),
        ("select ($1::MAP(VARCHAR, INTEGER))['k']", 1,
         _array_of(2249, _record((25, b"k"), (23, struct.pack("!i", 1)))), b"1"),
        ("select $1::bignum = '123'::bignum", 1, struct.pack("!hhHhh", 1, 0, 0, 0, 123), b"t"),
        ("select $1::bignum = '123'::bignum", 1, b"\x00\x01", "08P01"),
    ],
)
def test_parameter_of_a_duckdb_type(conn, sql, fmt, param, expected):
    conn.parse("", sql, oids=(0,))
    conn.bind("", "", params=(param,), formats=(fmt,))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    if isinstance(expected, str):
        assert sqlstates(m) == [expected], errors(m)
        return
    assert "E" not in types(m), errors(m)
    assert first_field(m) == expected, first_field(m)


_INET_LOCALHOST = bytes([2, 32, 0, 4, 127, 0, 0, 1])


@pytest.mark.parametrize(
    "sql, fmt, params, expected",
    [
        ("select $1::STRUCT(a INTEGER), $2::STRUCT(a DATE)", 1,
         (_record((23, struct.pack("!i", 1))),
          _record((1082, struct.pack("!i", 8766)))),
         [b"(1)", b"(2024-01-01)"]),
        ("select $1::STRUCT(a INET), $2::STRUCT(a BIGINT)", 1,
         (_record((869, _INET_LOCALHOST)), _record((20, _INET_LOCALHOST))),
         [b"(127.0.0.1)", b"(153122406641172481)"]),
        ("select $1::STRUCT(a INTEGER), $2::STRUCT(a DATE)", 0,
         (b"(1)", b"(2024-01-01)"),
         [b"(1)", b"(2024-01-01)"]),
        ("select ($1::MAP(VARCHAR, INTEGER))['k'], "
         "($2::MAP(VARCHAR, DATE))['k']", 1,
         (_array_of(2249, _record((25, b"k"), (23, struct.pack("!i", 1)))),
          _array_of(2249, _record((25, b"k"),
                                  (1082, struct.pack("!i", 8766))))),
         [b"1", b"2024-01-01"]),
    ],
)
def test_record_parameters_of_different_types_in_one_bind(conn, sql, fmt,
                                                          params, expected):
    conn.parse("", sql, oids=(0, 0))
    conn.bind("", "", params=params, formats=(fmt, fmt))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert "E" not in types(m), errors(m)
    assert all_fields(m) == expected, all_fields(m)


@pytest.mark.parametrize("declared", [False, True])
def test_composite_type_parameters_of_different_types_in_one_bind(conn,
                                                                  declared):
    conn.run_ok("drop type if exists raw_bind_ci")
    conn.run_ok("drop type if exists raw_bind_cd")
    conn.run_ok("create type raw_bind_ci as (a int4)")
    conn.run_ok("create type raw_bind_cd as (a date)")
    try:
        sql, oids = "select $1::raw_bind_ci, $2::raw_bind_cd", (0, 0)
        if declared:
            sql, oids = "select $1, $2", tuple(
                int(first_field(conn.run_ok(f"select '{name}'::regtype::oid")))
                for name in ("raw_bind_ci", "raw_bind_cd")
            )
        conn.parse("", sql, oids=oids)
        conn.bind("", "", params=(
            _record((23, struct.pack("!i", 1))),
            _record((1082, struct.pack("!i", 8766))),
        ), formats=(1, 1))
        conn.execute("")
        conn.sync()
        m = conn.drain_to_ready()
        assert "E" not in types(m), errors(m)
        assert all_fields(m) == [b"(1)", b"(2024-01-01)"], all_fields(m)
    finally:
        conn.run("drop type if exists raw_bind_ci")
        conn.run("drop type if exists raw_bind_cd")


def test_aclitem_text_param_is_canonical(conn):
    conn.parse("", "select $1::text", oids=(1033,))
    conn.bind("", "", params=(b'"postgres"=r/postgres',))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert "E" not in types(m), errors(m)
    assert first_field(m) == b"postgres=r/postgres"


@pytest.mark.parametrize(
    "query, param, expected",
    [
        ("select $1::regclass::text", b"pg_class", b"pg_class"),
        ("select $1::regclass::text", b"1259", b"pg_class"),
        ("select $1::regtype::text", b"integer", b"integer"),
        ("select $1::regnamespace::text", b"pg_catalog", b"pg_catalog"),
        ("select $1::regproc::text", b"now", b"now"),
        ("select $1::regrole::text", b"-", b"-"),
        ("select $1::regprocedure::text", b"now()", b"now()"),
        ("select $1::regcollation::text", b'"C"', b'"C"'),
        ("select $1::regconfig::text", b"-", b"-"),
        ("select $1::regdictionary::text", b"-", b"-"),
    ],
)
def test_reg_text_param(conn, query, param, expected):
    conn.parse("", query)
    conn.bind("", "", params=(param,))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert "E" not in types(m), errors(m)
    assert first_field(m) == expected


def test_reg_text_param_names_a_missing_object(conn):
    conn.parse("", "select $1::regclass")
    conn.bind("", "", params=(b"raw_no_such_relation",))
    conn.execute("")
    conn.sync()
    assert sqlstates(conn.drain_to_ready()) == ["42P01"]


@pytest.mark.parametrize(
    "query, param, sqlstate",
    [
        ("select $1::regoper", b"@#@", "42883"),
        ("select $1::regoperator", b"@#@(integer,integer)", "42883"),
        ("select $1::regoperator", b"-", "22P02"),
    ],
)
def test_reg_text_param_names_a_missing_operator(conn, query, param, sqlstate):
    conn.parse("", query)
    conn.bind("", "", params=(param,))
    conn.execute("")
    conn.sync()
    assert sqlstates(conn.drain_to_ready()) == [sqlstate]


def test_int2vector_array_text_param(conn):
    conn.parse("", "select array_to_string($1, ',')", oids=(1006,))
    conn.bind("", "", params=(b'{"1 2","3"}',))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert "E" not in types(m), errors(m)
    assert first_field(m) == b"1 2,3"


GEOMETRIC_PARAMS = [
    (600, b"(1,2)", struct.pack("!dd", 1, 2), b"(1,2)"),
    (601, b"[(1,2),(3,4)]", struct.pack("!dddd", 1, 2, 3, 4), b"[(1,2),(3,4)]"),
    (
        602,
        b"((1,2),(3,4))",
        struct.pack("!Bidddd", 1, 2, 1, 2, 3, 4),
        b"((1,2),(3,4))",
    ),
    (603, b"(1,2),(3,4)", struct.pack("!dddd", 3, 4, 1, 2), b"(3,4),(1,2)"),
    (604, b"((1,2),(3,4))", struct.pack("!idddd", 2, 1, 2, 3, 4), b"((1,2),(3,4))"),
    (628, b"{1,2,3}", struct.pack("!ddd", 1, 2, 3), b"{1,2,3}"),
    (718, b"<(1,2),3>", struct.pack("!ddd", 1, 2, 3), b"<(1,2),3>"),
]


@pytest.mark.parametrize("oid, text_param, binary_param, text", GEOMETRIC_PARAMS)
@pytest.mark.parametrize("binary", [False, True])
def test_geometric_param(conn, oid, text_param, binary_param, text, binary):
    conn.parse("", "select $1::text", oids=(oid,))
    if binary:
        conn.bind("", "", params=(binary_param,), formats=(1,))
    else:
        conn.bind("", "", params=(text_param,))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert "E" not in types(m), errors(m)
    assert first_field(m) == text


@pytest.mark.parametrize(
    "oid, sqlstate, message",
    [
        (3, "XX000", "cache lookup failed for type 3"),
        (2970, "0A000", "type txid_snapshot is not supported"),
    ],
)
def test_parse_param_oid_without_a_type(conn, oid, sqlstate, message):
    conn.parse("", "select $1", oids=(oid,))
    conn.sync()
    m = conn.drain_to_ready()
    assert sqlstates(m) == [sqlstate], errors(m)
    assert errors(m)[0]["M"] == message


def check_user_type_params(conn, name, in_transaction):
    conn.run_ok(f"create type {name} as enum ('sad', 'ok')")
    conn.run_ok(f"create table {name}_table (a int)")
    try:
        oid, array = (
            int(v)
            for v in all_fields(
                conn.run_ok(
                    f"select oid, typarray from pg_type where typname = '{name}'"
                )
            )
        )
        table = int(
            first_field(conn.run_ok(f"select '{name}_table'::regclass::oid"))
        )
        for type_oid, param, text in (
            (oid, b"ok", b"ok"),
            (array, b"{sad,ok}", b"{sad,ok}"),
        ):
            if in_transaction:
                conn.run_ok("begin")
            conn.parse("", "select $1", oids=(type_oid,))
            conn.bind("", "", params=(param,))
            conn.execute("")
            conn.sync()
            m = conn.drain_to_ready()
            if in_transaction:
                conn.run_ok("commit")
            assert "E" not in types(m), errors(m)
            assert first_field(m) == text
        for missing in (table, 1000000000):
            if in_transaction:
                conn.run_ok("begin")
            conn.parse("", "select $1", oids=(missing,))
            conn.sync()
            m = conn.drain_to_ready()
            if in_transaction:
                conn.run("rollback")
            assert sqlstates(m) == ["XX000"], errors(m)
            assert errors(m)[0]["M"] == f"cache lookup failed for type {missing}"
    finally:
        conn.run("rollback")
        conn.run(f"drop table if exists {name}_table")
        conn.run(f"drop type if exists {name}")


def test_parse_param_oid_of_user_types_in_transaction(conn):
    check_user_type_params(conn, "raw_param_mood_txn", True)


def test_parse_param_oid_of_user_types(conn):
    check_user_type_params(conn, "raw_param_mood", False)


def test_parse_param_oid_unknown_is_inferred(conn):
    conn.parse("", "select $1::int4 + 1", oids=(705,))
    conn.bind("", "", params=(b"41",))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert "E" not in types(m), errors(m)
    assert first_field(m) == b"42"


def test_parse_skipped_parameter_number_needs_a_declared_type(conn):
    conn.parse("", "select $2::int4")
    conn.sync()
    m = conn.drain_to_ready()
    assert sqlstates(m) == ["42P18"], errors(m)
    assert errors(m)[0]["M"] == "could not determine data type of parameter $1"
    conn.parse("", "select $3::int4", oids=(25,))
    conn.sync()
    m = conn.drain_to_ready()
    assert sqlstates(m) == ["42P18"], errors(m)
    assert errors(m)[0]["M"] == "could not determine data type of parameter $2"
    conn.parse("", "select $2::int4", oids=(25,))
    conn.describe("S", "")
    conn.bind("", "", params=(b"unused", b"7"))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert "E" not in types(m), errors(m)
    assert parameter_types(m) == [25, 23], parameter_types(m)
    assert first_field(m) == b"7"


def test_a_void_parameter_that_is_not_used(conn):
    conn.parse("", "select abs($2)", oids=(2278, 23))
    conn.describe("S", "")
    conn.bind("", "", params=(None, b"-7"))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert "E" not in types(m), errors(m)
    assert parameter_types(m) == [2278, 23], parameter_types(m)
    assert first_field(m) == b"7"


def test_parse_with_an_unknown_type_oid_does_not_define_the_name(conn):
    conn.parse("raw_bad_oid", "select $1", oids=(1000000000,))
    conn.sync()
    m = conn.drain_to_ready()
    assert sqlstates(m) == ["XX000"], errors(m)
    conn.parse("raw_bad_oid", "select $1::int4")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    conn.send("C", b"S" + _cstr("raw_bad_oid"))
    conn.sync()
    conn.drain_to_ready()


@pytest.mark.parametrize(
    "query, expected",
    [("select $1", b"abc"), ("select $1 || 'x'", b"abcx")],
)
def test_parse_param_oid_unknown_reads_as_text(conn, query, expected):
    conn.parse("", query, oids=(705,))
    conn.bind("", "", params=(b"abc",))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert "E" not in types(m), errors(m)
    assert first_field(m) == expected


def numeric_send(text):
    sign = 0x4000 if text.startswith("-") else 0
    whole, _, fraction = text.lstrip("-").partition(".")
    whole = whole.lstrip("0")
    whole = "0" * (-len(whole) % 4) + whole
    padded = fraction + "0" * (-len(fraction) % 4)
    groups = [int(whole[i : i + 4]) for i in range(0, len(whole), 4)]
    groups += [int(padded[i : i + 4]) for i in range(0, len(padded), 4)]
    weight = len(whole) // 4 - 1
    while groups and groups[0] == 0:
        groups.pop(0)
        weight -= 1
    while groups and groups[-1] == 0:
        groups.pop()
    return struct.pack(
        f"!hhHH{len(groups)}h", len(groups), weight, sign, len(fraction), *groups
    )


@pytest.mark.parametrize(
    "query, param, fmt, expected",
    [
        ("select $1 = 1.23456", b"1.23456", 0, b"t"),
        ("select $1 > 1", b"1.0001", 0, b"t"),
        ("select round($1, 2)", b"1.23456", 0, b"1.23"),
        ("select $1::text", b"1.23456", 0, b"1.23456"),
        (
            "select $1::text",
            b"123456789012345678901234.5",
            0,
            b"123456789012345678901234.5",
        ),
        ("select $1 = 1.23456", numeric_send("1.23456"), 1, b"t"),
        ("select $1::text", numeric_send("-0.000123"), 1, b"-0.000123"),
    ],
)
def test_parse_param_oid_numeric_keeps_its_digits(conn, query, param, fmt, expected):
    conn.parse("", query, oids=(1700,))
    conn.bind("", "", params=(param,), formats=(fmt,))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    if isinstance(expected, str):
        assert sqlstates(m) == [expected], errors(m)
        return
    assert "E" not in types(m), errors(m)
    assert first_field(m) == expected, first_field(m)


@pytest.mark.parametrize(
    "oid, param",
    [(3802, b'\x01{"a": 1}'), (114, b'{"a": 1}')],
)
def test_binary_json_param(conn, oid, param):
    conn.parse("", "select $1::text, $1->>'a'", oids=(oid,))
    conn.bind("", "", params=(param,), formats=(1,))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert "E" not in types(m), errors(m)
    assert all_fields(m) == [b'{"a": 1}', b"1"], all_fields(m)


def test_numeric_param_rounds_into_its_column(conn):
    conn.run_ok("drop table if exists raw_numeric_param")
    conn.run_ok("create table raw_numeric_param (n numeric(10,4))")
    conn.parse("", "insert into raw_numeric_param values ($1)", oids=(1700,))
    conn.bind("", "", params=(b"1.23456",))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert "E" not in types(m), errors(m)
    assert first_field(conn.run_ok("select n::text from raw_numeric_param")) == (
        b"1.2346"
    )
    conn.run_ok("drop table raw_numeric_param")


def execute_named(conn, stmt, params, describe=False):
    conn.bind("", stmt, params=params)
    if describe:
        conn.describe("P")
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert "E" not in types(m), errors(m)
    return m


def test_bind_uses_the_current_zone_for_local_dates_and_times(conn):
    conn.run_ok("SET TIME ZONE 'America/New_York'")
    conn.parse(
        "zone",
        "SELECT $1 AT TIME ZONE 'UTC', $2 AT TIME ZONE 'UTC', $3, $4",
        oids=(1184, 1184, 1266, 1266),
    )
    params = (b"2024-07-01 12:00+02", b"2024-07-01 12:00",
              b"2024-01-15 12:00", b"12:00 UTC")
    assert all_fields(execute_named(conn, "zone", params)) == [
        b"2024-07-01 10:00:00", b"2024-07-01 16:00:00", b"12:00:00-05", b"12:00:00+00"
    ]
    conn.run_ok("SET TIME ZONE 'UTC'")
    assert all_fields(execute_named(conn, "zone", params)) == [
        b"2024-07-01 10:00:00", b"2024-07-01 12:00:00", b"12:00:00+00", b"12:00:00+00"
    ]


def test_untyped_params_run_one_statement_many_times(conn):
    conn.run_ok("drop table if exists raw_untyped_reuse")
    conn.run_ok("create table raw_untyped_reuse (id int, s text)")
    conn.parse("ins", "insert into raw_untyped_reuse values ($1, 'v' || $2)")
    for i in range(3):
        execute_named(conn, "ins", (str(i).encode(), f"x{i}".encode()), i != 1)
    m = conn.run_ok(
        "select string_agg(id::text || s, ',' order by id) from raw_untyped_reuse"
    )
    assert first_field(m) == b"0vx0,1vx1,2vx2"
    conn.run_ok("drop table raw_untyped_reuse")


def test_numeric_params_of_any_scale_on_one_statement(conn):
    conn.parse("num", "select $1::text", oids=(1700,))
    for value in (b"1.5", b"123.4567", b"7", b"1.5"):
        assert first_field(execute_named(conn, "num", (value,))) == value


def test_untyped_params_follow_a_recreated_table(conn):
    conn.run_ok("drop table if exists raw_untyped_ddl")
    conn.run_ok("create table raw_untyped_ddl (a text)")
    conn.parse("cnt", "select count(*) from raw_untyped_ddl where a = 'p' || $1")
    assert first_field(execute_named(conn, "cnt", (b"x",))) == b"0"
    conn.run_ok("drop table raw_untyped_ddl")
    conn.run_ok("create table raw_untyped_ddl (a text, b int)")
    conn.run_ok("insert into raw_untyped_ddl values ('px', 1)")
    assert first_field(execute_named(conn, "cnt", (b"x",), True)) == b"1"
    conn.run_ok("drop table raw_untyped_ddl")


def parameter_types(msgs):
    for t, p in msgs:
        if t == "t":
            (count,) = struct.unpack("!H", p[:2])
            return list(struct.unpack(f"!{count}I", p[2 : 2 + 4 * count]))
    return None


@pytest.mark.parametrize(
    "query, oids, expected",
    [
        ("select $1::int4 + 1", (705,), [705]),
        (
            "select table_name from information_schema.tables "
            "where table_name = $1",
            (),
            [19],
        ),
        ("select $1::pg_lsn", (3220,), [3220]),
    ],
)
def test_describe_reports_resolved_param_types(conn, query, oids, expected):
    conn.parse("", query, oids=oids)
    conn.describe("S", "")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert parameter_types(m) == expected, parameter_types(m)


@pytest.mark.parametrize(
    "query, param, columns, found",
    [
        ("select * from unnest($1::text[])", b"{x,y}", [("unnest", 25)], [[b"x"], [b"y"]]),
        (
            "select u.ord - 1 as at, u.k from unnest($1::int8[]) with ordinality as u(k, ord)",
            b"{7,8}",
            [("at", 20), ("k", 20)],
            [[b"0", b"7"], [b"1", b"8"]],
        ),
        ("select * from generate_series(1::int8, $1::int8) as g(n)", b"2", [("n", 20)], [[b"1"], [b"2"]]),
    ],
)
def test_describe_of_a_function_over_a_parameter(conn, query, param, columns, found):
    conn.parse("over_param", query)
    conn.describe("S", "over_param")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert [(name, oid) for name, oid, _ in row_description(m)] == columns
    m = execute_named(conn, "over_param", (param,))
    assert [_data_row(row) for row in rows(m)] == found


@pytest.mark.parametrize(
    "oid, param, check",
    [
        (1700, b"1.5", lambda value: float(value) == 1.5),
        (1042, b"ab", lambda value: value == b"ab"),
        (3802, b'{"a": 1}', lambda value: json.loads(value) == {"a": 1}),
    ],
)
def test_parse_param_oid_numeric_bpchar_jsonb(conn, oid, param, check):
    conn.parse("", "select $1", oids=(oid,))
    conn.bind("", "", params=(param,))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert "E" not in types(m), errors(m)
    assert check(first_field(m)), first_field(m)


def test_bytea_text_param_decodes_input_syntax(conn):
    cases = [
        (b"abc\\001", b"\\x61626301"),
        (b"a\\\\b", b"\\x615c62"),
        (b"\\x de ad\tbe\nef", b"\\xdeadbeef"),
        (b"\\001" * 20, b"\\x" + b"01" * 20),
        (b"no escapes", b"\\x6e6f2065736361706573"),
        (b"\\x" + b"ab" * 12, b"\\x" + b"ab" * 12),
        (b"\\x" + b"ab" * 13, b"\\x" + b"ab" * 13),
        (b"x" * 11 + b"\\001", b"\\x" + b"78" * 11 + b"01"),
        (b"x" * 12 + b"\\001", b"\\x" + b"78" * 12 + b"01"),
        (b"\\x" + b"cd" * 5000, b"\\x" + b"cd" * 5000),
    ]
    for text, expected in cases:
        conn.parse("", "select $1", oids=(17,))
        conn.bind("", "", params=(text,))
        conn.execute("")
        conn.sync()
        m = conn.drain_to_ready()
        assert "E" not in types(m), (text, errors(m))
        assert first_field(m) == expected, text

    first = b"y" * 40 + b"\\001"
    second = b"\\x" + b"ef" * 40
    conn.parse("", "select $1, $2", oids=(17, 17))
    conn.bind("", "", params=(first, second))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert "E" not in types(m), errors(m)
    assert all_fields(m) == [b"\\x" + b"79" * 40 + b"01", second]

    conn.parse("", "select $1", oids=(17,))
    conn.bind("", "", params=(b"a\\9",))
    conn.execute("")
    conn.sync()
    assert sqlstates(conn.drain_to_ready()) == ["22P02"]


def test_inet_binary_param_and_result_roundtrip(conn):
    v6 = bytes([3, 64, 0, 16]) + bytes.fromhex("20010db8000000000000000000000001")
    conn.parse("", "select $1::inet", oids=(869,))
    conn.bind("", "", params=(v6,), formats=(1,), result_format=1)
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert "E" not in types(m), errors(m)
    (row,) = rows(m)
    ncols, length = struct.unpack("!hi", row[:6])
    assert ncols == 1 and row[6 : 6 + length] == v6


@pytest.mark.parametrize(
    "value",
    [
        bytes([9, 24, 0, 4, 10, 0, 0, 1]),
        bytes([2, 33, 0, 4, 10, 0, 0, 1]),
        bytes([3, 24, 0, 4, 10, 0, 0, 1]),
        bytes([2, 24, 0, 4, 10, 0, 0]),
    ],
    ids=["family", "bits", "length", "truncated"],
)
def test_inet_binary_param_rejects_malformed(conn, value):
    conn.parse("", "select $1::inet", oids=(869,))
    conn.bind("", "", params=(value,), formats=(1,))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert sqlstates(m) == ["22P03"], errors(m)


def test_bytea_binary_param_keeps_its_bytes(conn):
    for value in (b"", bytes(range(12)), bytes(range(13)),
                  bytes(range(256)) * 40):
        conn.parse("", "select $1", oids=(17,))
        conn.bind("", "", params=(value,), formats=(1,))
        conn.execute("")
        conn.sync()
        m = conn.drain_to_ready()
        assert "E" not in types(m), errors(m)
        assert first_field(m) == b"\\x" + value.hex().encode(), len(value)


def test_bytea_array_text_param(conn):
    conn.parse("", "select encode($1[1], 'hex'), encode($1[2], 'hex'), "
               "$1[3] is null, encode($1[4], 'hex')", oids=(1001,))
    conn.bind("", "", params=(
        b'{"\\\\x000102030405060708090a0b0c0d0e0f",'
        b'"abcdefghijklmnop\\\\001",NULL,"\\\\x"}',))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert "E" not in types(m), errors(m)
    assert all_fields(m) == [b"000102030405060708090a0b0c0d0e0f",
                             b"6162636465666768696a6b6c6d6e6f7001", b"t", b""]


def test_bytea_input_errors(conn):
    cases = [
        ("select '\\xzz'::bytea", "22023", 'invalid hexadecimal digit: "z"'),
        ("select '\\xé0'::bytea", "22023", 'invalid hexadecimal digit: "é"'),
        ("select '\\x0'::bytea", "22023",
         "invalid hexadecimal data: odd number of digits"),
        ("select 'a\\9'::bytea", "22P02", "invalid input syntax for type bytea"),
        ("select 'x\\400'::bytea", "22P02",
         "invalid input syntax for type bytea"),
    ]
    for sql, code, message in cases:
        errs = errors(conn.run(sql))
        assert [(e.get("C"), e.get("M")) for e in errs] == [(code, message)], sql


def test_describe_resolves_deferred_param_output(conn):
    # A bare projected parameter carries no type until it is known, so duckdb
    # leaves the prepared statement's output type UNKNOWN. Describe must
    # probe-plan to fill it in: statement Describe ('S') synthesizes a
    # placeholder value, portal Describe ('P') reuses the bound one. Both must
    # report the resolved type (text, OID 25) and the projected alias, not the
    # UNKNOWN template. Regression: WriteResolvedRowDescription.
    conn.parse("deferred", "select $1 as label")
    conn.describe("S", "deferred")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert row_description(m) == [("label", 25, -1)], row_description(m)

    conn.bind("", "deferred", params=(b"hello",))
    conn.describe("P", "")
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert row_description(m) == [("label", 25, -1)], row_description(m)
    assert first_field(m) == b"hello", rows(m)


def test_timestamp_date_infinity_wire(conn):
    # PG sends +/-infinity timestamps/dates as the raw INT*_MAX/MIN sentinels.
    # Regression: serenedb applied the epoch-gap shift unconditionally (a finite
    # garbage value / signed-overflow), and DATE text rendered a bogus year for
    # infinity instead of 'infinity'.
    INT64_MAX, INT64_MIN = (1 << 63) - 1, -(1 << 63)
    INT32_MAX, INT32_MIN = (1 << 31) - 1, -(1 << 31)

    def binval(sql):
        conn.parse("", sql)
        conn.bind("", "", result_format=1)
        conn.execute("")
        conn.sync()
        m = conn.drain_to_ready()
        assert "E" not in types(m), errors(m)
        return all_fields(m)[0]

    assert struct.unpack("!q", binval("select 'infinity'::timestamp"))[0] == INT64_MAX
    assert struct.unpack("!q", binval("select '-infinity'::timestamp"))[0] == INT64_MIN
    assert struct.unpack("!q", binval("select 'infinity'::timestamptz"))[0] == INT64_MAX
    assert struct.unpack("!q", binval("select '-infinity'::timestamptz"))[0] == INT64_MIN
    assert struct.unpack("!i", binval("select 'infinity'::date"))[0] == INT32_MAX
    assert struct.unpack("!i", binval("select '-infinity'::date"))[0] == INT32_MIN
    # Finite values keep the epoch-gap shift (2000-01-01 is the wire zero).
    assert struct.unpack("!q", binval("select '2000-01-01 00:00:00'::timestamp"))[0] == 0
    assert struct.unpack("!i", binval("select '2000-01-01'::date"))[0] == 0

    def textval(sql):
        conn.send("Q", _cstr(sql))
        return first_field(conn.drain_to_ready())

    assert textval("select 'infinity'::date") == b"infinity"
    assert textval("select '-infinity'::date") == b"-infinity"


def _decode_pg_numeric(b):
    """Decode a PG numeric binary field holding an integer to a Python int."""
    ndig, weight, sign, _dscale = struct.unpack("!hhHh", b[:8])
    val = 0
    for i in range(ndig):
        val = val * 10000 + struct.unpack("!h", b[8 + 2 * i : 10 + 2 * i])[0]
    if ndig:
        val *= 10000 ** (weight - (ndig - 1))
    return -val if sign == 0x4000 else val


def test_hugeint_min_numeric_binary(conn):
    # INT128_MIN (-2^127) is a valid HUGEINT; its numeric-binary encoding must
    # not negate-overflow. Regression: serenedb negated in the signed type, so
    # the minimum flipped sign (decoded positive).
    int128_min = -(1 << 127)
    int128_max = (1 << 127) - 1
    for v in (int128_min, int128_max, int128_min + 1, 0, -1, 12345):
        conn.parse("", f"select ({v})::hugeint")
        conn.bind("", "", result_format=1)
        conn.execute("")
        conn.sync()
        m = conn.drain_to_ready()
        assert "E" not in types(m), errors(m)
        assert _decode_pg_numeric(all_fields(m)[0]) == v, v


def _pg_numeric(groups, weight, sign=0x0000, dscale=0):
    return struct.pack("!hhHH", len(groups), weight, sign, dscale) + b"".join(
        struct.pack("!H", g) for g in groups
    )


def _pg_numeric_int(v):
    groups = []
    rest = abs(v)
    while rest:
        groups.insert(0, rest % 10000)
        rest //= 10000
    return _pg_numeric(groups, len(groups) - 1, 0x4000 if v < 0 else 0x0000)


def _bind_insert(conn, table, value):
    conn.parse("", f"insert into {table} values ($1)")
    conn.bind("", "", params=(value,), formats=(1,))
    conn.execute("")
    conn.sync()
    return conn.drain_to_ready()


def _column_text(conn, table):
    conn.send(
        "Q",
        _cstr(
            f"select coalesce(string_agg(a::varchar, ',' order by a), '') "
            f"from {table}"
        ),
    )
    return first_field(conn.drain_to_ready()).decode()


def _error(msgs):
    (e,) = errors(msgs)
    return e.get("C"), e.get("M"), e.get("D")


def test_binary_numeric_param_rejects_nan_and_infinity(conn):
    sign = ("22P03", 'invalid sign in external "numeric" value', None)
    tables = {
        "bin_num_dec": (
            "decimal(10, 2)",
            "42.00",
            "Could not cast value {} to DECIMAL(10,2)",
            "22003",
        ),
        "bin_num_huge": (
            "hugeint",
            "42",
            "Failed to cast decimal value {} to type INT128",
            "0A000",
        ),
        "bin_num_uhuge": (
            "uhugeint",
            "42",
            "Failed to cast decimal value {} to type UINT128",
            "0A000",
        ),
        "bin_num_ubig": (
            "ubigint",
            "42",
            "Failed to cast decimal value {} to type UINT64",
            "0A000",
        ),
    }
    for table, (column_type, *_) in tables.items():
        conn.run_ok(f"drop table if exists {table}")
        conn.run_ok(f"create table {table} (a {column_type})")
    try:
        for table, (_, stored, message, infinity) in tables.items():
            for word, expected in (
                (0xD000, (infinity, message.format("Infinity"), None)),
                (0xF000, (infinity, message.format("-Infinity"), None)),
                (0xC000, ("0A000", message.format("NaN"), None)),
                (0x1234, sign),
            ):
                m = _bind_insert(conn, table, _pg_numeric([], 0, word))
                assert _error(m) == expected, (table, hex(word))
            m = _bind_insert(conn, table, _pg_numeric_int(42))
            assert not errors(m), (table, errors(m))
            assert _column_text(conn, table) == stored, table
    finally:
        for table in tables:
            conn.run_ok(f"drop table if exists {table}")


def test_binary_numeric_param_rejects_out_of_range(conn):
    huge_min = -(1 << 127)
    uhuge_max = (1 << 128) - 1
    tables = {
        "bin_num_dec38": "decimal(38, 0)",
        "bin_num_huge": "hugeint",
        "bin_num_uhuge": "uhugeint",
    }
    wrapped = (1 << 128) + 42

    def huge(value):
        return ("22003", f"Failed to cast decimal value {value} to type INT128", None)

    def uhuge(value):
        return ("22003", f"Failed to cast decimal value {value} to type UINT128", None)

    refused = [
        (
            "bin_num_dec38",
            _pg_numeric_int(wrapped),
            ("22003", f"Could not cast value {wrapped} to DECIMAL(38,0)", None),
        ),
        ("bin_num_huge", _pg_numeric_int(wrapped), huge(wrapped)),
        ("bin_num_uhuge", _pg_numeric_int(wrapped), uhuge(wrapped)),
        ("bin_num_uhuge", _pg_numeric_int(uhuge_max + 1), uhuge(uhuge_max + 1)),
        ("bin_num_huge", _pg_numeric_int(huge_min - 1), huge(huge_min - 1)),
        ("bin_num_huge", _pg_numeric([1], 100), huge(10**400)),
        (
            "bin_num_huge",
            _pg_numeric([10000], 0),
            ("22P03", 'invalid digit in external "numeric" value', None),
        ),
    ]
    stored = [
        ("bin_num_uhuge", _pg_numeric_int(uhuge_max)),
        ("bin_num_huge", _pg_numeric_int(huge_min)),
        ("bin_num_huge", _pg_numeric([], 32767)),
    ]
    for table, column_type in tables.items():
        conn.run_ok(f"drop table if exists {table}")
        conn.run_ok(f"create table {table} (a {column_type})")
    try:
        for table, value, expected in refused:
            m = _bind_insert(conn, table, value)
            assert _error(m) == expected, (table, value.hex())
        for table, value in stored:
            m = _bind_insert(conn, table, value)
            assert not errors(m), (table, value.hex(), errors(m))
        assert _column_text(conn, "bin_num_dec38") == ""
        assert _column_text(conn, "bin_num_huge") == f"{huge_min},0"
        assert _column_text(conn, "bin_num_uhuge") == str(uhuge_max)
    finally:
        for table in tables:
            conn.run_ok(f"drop table if exists {table}")


def test_binary_numeric_param_drops_digits_past_its_dscale(conn):
    conn.run_ok("drop table if exists bin_num_dscale")
    conn.run_ok("create table bin_num_dscale (a decimal(10, 3))")
    try:
        for dscale, stored in ((2, "1.230"), (3, "1.234"), (4, "1.235")):
            conn.run_ok("delete from bin_num_dscale")
            m = _bind_insert(
                conn, "bin_num_dscale", _pg_numeric([1, 2345], 0, dscale=dscale)
            )
            assert not errors(m), (dscale, errors(m))
            assert _column_text(conn, "bin_num_dscale") == stored, dscale
        refused = [
            (
                _pg_numeric([1], 0, dscale=0x4000),
                ("22P03", 'invalid scale in external "numeric" value', None),
            ),
            (
                _pg_numeric([1, 2345], 0)[:-2],
                ("08P01", "insufficient data left in message", None),
            ),
            (
                _pg_numeric([1], 0)[:7],
                ("08P01", "insufficient data left in message", None),
            ),
            (
                _pg_numeric([1], 0) + b"\0",
                ("22P03", "incorrect binary data format in bind parameter 1", None),
            ),
        ]
        conn.run_ok("delete from bin_num_dscale")
        for value, expected in refused:
            m = _bind_insert(conn, "bin_num_dscale", value)
            assert _error(m) == expected, value.hex()
        assert _column_text(conn, "bin_num_dscale") == ""
    finally:
        conn.run_ok("drop table if exists bin_num_dscale")


def test_declared_numeric_parameter_keeps_the_described_row_type(conn):
    conn.parse("dnum", "select $1 as v", oids=(1700,))
    conn.describe("S", "dnum")
    for value in (b"1.5", b"2.25", b"-7"):
        conn.bind("", "dnum", params=(value,))
        conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    values = []
    for r in rows(m):
        (length,) = struct.unpack("!i", r[2:6])
        values.append(r[6 : 6 + length])
    assert values == [b"1.5", b"2.25", b"-7"]
    conn.run_ok("deallocate dnum")


@pytest.mark.parametrize(
    "query, params, expected",
    [
        ("select $1 * 2 as v", (None, b"1.4", b"3"), [None, 2.8, 6]),
        ("select coalesce($1, 0) as v", (b"1.5", None), [1.5, 0]),
        ("select greatest($1, 2) as v", (b"1.5", b"2.5"), [2, 2.5]),
        ("select round($1, 1) as v", (b"1.44", b"7"), [1.4, 7]),
        (
            "select sum(i * $1) as v from generate_series(1, 2) g(i)",
            (b"1.5", b"2"),
            [4.5, 6],
        ),
    ],
)
def test_a_parameter_declared_numeric_is_described_as_numeric(
        conn, query, params, expected):
    conn.parse("dnum", query, oids=(1700,))
    conn.describe("S", "dnum")
    for value in params:
        conn.bind("", "dnum", params=(value,))
        conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert [(name, oid) for name, oid, _ in row_description(m)] == [("v", 1700)]
    values = [_data_row(row)[0] for row in rows(m)]
    assert [value and float(value) for value in values] == expected
    conn.run_ok("deallocate dnum")


def test_binary_jsonb_parameter(conn):
    conn.parse("", "select $1::text", oids=(3802,))
    conn.bind("", "", params=(b'\x01{"a": [1, "x"]}',), formats=(1,))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert first_field(m) == b'{"a": [1, "x"]}'


def test_float_special_values_text(conn):
    # PG renders float infinity/NaN as Infinity / -Infinity / NaN in text.
    def textval(sql):
        conn.send("Q", _cstr(sql))
        return first_field(conn.drain_to_ready())

    assert textval("select 'infinity'::float8") == b"Infinity"
    assert textval("select '-infinity'::float8") == b"-Infinity"
    assert textval("select 'nan'::float8") == b"NaN"
    assert textval("select 'infinity'::float4") == b"Infinity"
    assert textval("select '-infinity'::float4") == b"-Infinity"


def test_dml_command_complete_count_after_select(conn):
    # An extended-protocol UPDATE/DELETE reports its own affected-row count, even
    # after a full-drained prepared SELECT earlier in the session.
    conn.run_ok("drop table if exists t_dml")
    assert "E" not in types(conn.run("create table t_dml(i int)"))
    try:
        conn.run_ok("insert into t_dml select i from range(7) g(i)")
        conn.parse("sel_c", "select i from t_dml")
        conn.bind("", "sel_c")
        conn.execute("", 0)
        conn.sync()
        assert any(b"SELECT 7" in t for t in tags(conn.drain_to_ready()))
        conn.parse("upd_c", "update t_dml set i = i + 1")
        conn.bind("", "upd_c")
        conn.execute("", 0)
        conn.sync()
        assert any(b"UPDATE 7" in t for t in tags(conn.drain_to_ready()))
        conn.parse("del_c", "delete from t_dml")
        conn.bind("", "del_c")
        conn.execute("", 0)
        conn.sync()
        assert any(b"DELETE 7" in t for t in tags(conn.drain_to_ready()))
    finally:
        conn.run_ok("drop table if exists t_dml")


def test_binary_result_format(conn):
    conn.parse("", "select 41 + 1")
    conn.bind("", "", result_format=1)
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert "E" not in types(m), errors(m)
    (row,) = rows(m)
    # DataRow payload: int16 ncols, then per column int32 len + value;
    # binary int4 is 4 big-endian bytes.
    ncols, length = struct.unpack("!hi", row[:6])
    assert ncols == 1 and length == 4
    assert struct.unpack("!i", row[6:10])[0] == 42


@pytest.mark.parametrize(
    "column, source",
    [
        ("acldefault('r', 10)", ""),
        ("table_name", " from information_schema.tables limit 1"),
    ],
)
def test_binary_record_field_type_matches_row_description(conn, column, source):
    def binary_first_field(query):
        conn.parse("", query)
        conn.bind("", "", result_format=1)
        conn.describe("P", "")
        conn.execute("")
        conn.sync()
        m = conn.drain_to_ready()
        assert "E" not in types(m), errors(m)
        ((_, oid, _),) = row_description(m)
        return oid, all_fields(m)[0]

    column_oid, _ = binary_first_field(f"select {column}{source}")
    _, record = binary_first_field(f"select row({column}){source}")
    fields, field_oid = struct.unpack("!iI", record[:8])
    assert (fields, field_oid) == (1, column_oid)


def test_portal_paging_and_unlimited_drain(conn):
    conn.parse("", "SELECT i FROM generate_series(1,10) g(i)")
    conn.bind("", "")
    conn.execute("", max_rows=3)
    conn.execute("", max_rows=0)
    conn.sync()
    m = conn.drain_to_ready()
    assert "E" not in types(m), errors(m)
    assert len(rows(m)) == 10
    # First Execute suspends after 3 rows; the second drains the remaining 7
    # (resuming from the carried chunk) and reports only its own row count.
    assert types(m).count("s") == 1
    assert [t for t in tags(m)] == [b"SELECT 7\x00"]


def test_paged_portal_flush_pages_sync_drops(conn):
    # PG ends the implicit transaction at every Sync and drops the portal it owns
    # (PreCommit_Portals), so a paged cursor is pulled with Flush -- which does
    # NOT commit -- between Execute calls; an Execute after a Sync hits 34000.
    # Both halves verified byte-identical to PostgreSQL.
    conn.run_ok("drop table if exists smoke_page")
    assert "E" not in types(conn.run("create table smoke_page(i int)"))
    try:
        conn.run_ok("insert into smoke_page select i from generate_series(1,7) g(i)")
        # Paging via Flush keeps the portal alive across pages -> all 7 rows.
        conn.parse("", "SELECT i FROM smoke_page ORDER BY i")
        conn.bind("", "")
        conn.sync()
        assert statuses(conn.drain_to_ready()) == ["I"]
        collected, suspends = [], 0
        for _ in range(20):  # 7 rows / 2 per page -> 4 pages
            conn.execute("", max_rows=2)
            conn.send("H")  # Flush, not Sync
            page = []
            while True:
                t, p = conn.read_msg()
                page.append((t, p))
                if t in ("s", "C"):
                    break
            collected += rows(page)
            if any(t == "s" for t, _ in page):
                suspends += 1
            if any(t == "C" for t, _ in page):
                break
        conn.sync()
        assert statuses(conn.drain_to_ready()) == ["I"]
        assert len(collected) == 7 and suspends >= 1, (len(collected), suspends)
        vals = sorted(int(first_field([("D", r)])) for r in collected)
        assert vals == list(range(1, 8)), vals
        # A Sync between Execute calls ends the txn and drops the portal (PG).
        conn.parse("", "SELECT i FROM smoke_page ORDER BY i")
        conn.bind("", "")
        conn.execute("", max_rows=2)
        conn.sync()
        m = conn.drain_to_ready()
        assert "s" in types(m) and statuses(m) == ["I"], types(m)
        conn.execute("", max_rows=2)
        conn.sync()
        m2 = conn.drain_to_ready()
        assert sqlstates(m2) == ["34000"], (types(m2), sqlstates(m2))
    finally:
        conn.run_ok("drop table if exists smoke_page")


def test_paged_one_row_at_a_time(conn):
    # A single DuckDB chunk (10 rows) fetched one row per Execute (max_rows=1)
    # via Flush. This stresses mid-chunk suspend/resume: the server must emit
    # row K of the chunk, suspend, then resume at row K+1 of the SAME chunk on
    # the next Execute -- no duplicates, no skips, exact order, ending in
    # CommandComplete after the last row.
    conn.parse("", "SELECT i FROM generate_series(1,10) g(i)")
    conn.bind("", "")
    conn.sync()
    assert statuses(conn.drain_to_ready()) == ["I"]
    collected, suspends, done = [], 0, False
    for _ in range(50):
        conn.execute("", max_rows=1)
        conn.send("H")  # Flush keeps the portal alive across pages
        page = []
        while True:
            t, p = conn.read_msg()
            page.append((t, p))
            if t in ("s", "C"):
                break
        r = rows(page)
        assert len(r) <= 1, len(r)
        collected += r
        if any(t == "s" for t, _ in page):
            suspends += 1
        if any(t == "C" for t, _ in page):
            done = True
            break
    conn.sync()
    assert statuses(conn.drain_to_ready()) == ["I"]
    assert done, "never reached CommandComplete"
    vals = [int(first_field([("D", r)])) for r in collected]
    assert vals == list(range(1, 11)), vals
    assert suspends == 10, suspends


def _numbers(msgs):
    return [int(first_field([row])) for row in msgs if row[0] == "D"]


@pytest.mark.parametrize("scroll", ["", "SCROLL"])
def test_paged_fetch_moves_its_cursor_once(conn, scroll):
    conn.run_ok("BEGIN")
    conn.run_ok(f"DECLARE cur {scroll} CURSOR FOR SELECT i FROM generate_series(1, 20) AS t(i)")
    conn.parse("", "FETCH 5 FROM cur")
    conn.bind("fetched", "")
    conn.describe("P", "fetched")
    for _ in range(2):
        conn.execute("fetched", max_rows=2)
    conn.sync()
    msgs = conn.drain_to_ready()
    assert types(msgs) == ["1", "2", "T", "D", "D", "s", "D", "D", "s", "Z"], msgs
    assert _numbers(msgs) == [1, 2, 3, 4]

    assert _numbers(conn.run_ok("FETCH NEXT FROM cur")) == [6]

    conn.execute("fetched", max_rows=2)
    conn.sync()
    msgs = conn.drain_to_ready()
    assert _numbers(msgs) == [5] and tags(msgs) == [_cstr("FETCH 1")], msgs

    msgs = conn.run_ok("MOVE 4 FROM cur")
    assert not rows(msgs) and tags(msgs) == [_cstr("MOVE 4")], msgs
    conn.parse("", "FETCH ALL FROM cur")
    conn.bind("", "")
    conn.execute("", max_rows=100)
    conn.sync()
    msgs = conn.drain_to_ready()
    assert _numbers(msgs) == list(range(11, 21)), msgs
    assert tags(msgs) == [_cstr("FETCH 10")], msgs
    conn.run_ok("ROLLBACK")


def test_a_declared_cursor_is_a_portal(conn):
    conn.run_ok("BEGIN")
    conn.parse("", "DECLARE cur CURSOR FOR SELECT i, 'row ' || i AS name FROM generate_series(1, $1) AS t(i)", (23,))
    conn.bind("", "", (b"3",))
    conn.describe("P")
    conn.execute("")
    conn.describe("P", "cur")
    conn.sync()
    msgs = conn.drain_to_ready()
    assert types(msgs) == ["1", "2", "n", "C", "T", "Z"], msgs
    assert [name for name, _, _ in row_description(msgs)] == ["i", "name"]

    conn.execute("cur", max_rows=2)
    conn.sync()
    msgs = conn.drain_to_ready()
    assert _numbers(msgs) == [1, 2] and types(msgs)[-2] == "s", msgs
    conn.execute("cur", max_rows=2)
    conn.sync()
    msgs = conn.drain_to_ready()
    assert _numbers(msgs) == [3] and tags(msgs) == [_cstr("SELECT 1")], msgs
    conn.send("C", b"P" + _cstr("cur"))
    conn.sync()
    assert types(conn.drain_to_ready()) == ["3", "Z"]
    assert sqlstates(conn.run("FETCH cur")) == ["34000"]
    conn.run_ok("ROLLBACK")


def test_a_portal_of_the_protocol_is_a_cursor(conn):
    def bind(rows, result_format=None):
        conn.parse("", "SELECT i::int4 AS i FROM generate_series(1, $1) AS t(i)", (23,))
        conn.bind("p", "", (rows,), result_format)

    def execute(max_rows):
        conn.execute("p", max_rows)
        conn.sync()
        return conn.drain_to_ready()

    conn.run_ok("BEGIN")
    bind(b"9")
    assert _numbers(execute(2)) == [1, 2]
    assert tags(conn.run("MOVE 3 FROM p")) == [_cstr("MOVE 3")]
    assert _numbers(conn.run("FETCH p")) == [6]
    msgs = execute(2)
    assert _numbers(msgs) == [7, 8] and types(msgs)[-2] == "s", msgs
    msgs = execute(2)
    assert _numbers(msgs) == [9] and tags(msgs) == [_cstr("SELECT 1")], msgs
    assert tags(conn.run("MOVE 1 FROM p")) == [_cstr("MOVE 0")]
    assert sqlstates(conn.run("FETCH PRIOR FROM p")) == ["55000"]
    conn.run_ok("ROLLBACK")

    conn.run_ok("BEGIN")
    bind(b"5")
    assert tags(conn.run("MOVE ABSOLUTE 2 FROM p")) == [_cstr("MOVE 1")]
    assert _numbers(execute(0)) == [3, 4, 5]
    assert tags(conn.run("MOVE ALL FROM p")) == [_cstr("MOVE 0")]
    conn.run_ok("ROLLBACK")

    conn.run_ok("BEGIN")
    bind(b"5", result_format=1)
    assert first_field(execute(1)) == struct.pack("!i", 1)
    msgs = _simple(conn, "FETCH p")
    assert types(msgs) == ["T", "D", "C", "Z"] and _numbers(msgs) == [2], msgs
    assert first_field(execute(1)) == struct.pack("!i", 3)
    assert tags(conn.run("CLOSE p")) == [_cstr("CLOSE CURSOR")]
    assert sqlstates(execute(1)) == ["34000"]
    conn.run_ok("ROLLBACK")


def test_paged_portal_stops_at_chunk_boundary(conn):
    conn.run("drop sequence if exists smoke_page_seq")
    assert "E" not in types(conn.run("create sequence smoke_page_seq"))
    try:
        conn.parse("", "SELECT nextval('smoke_page_seq') FROM range(4096)")
        conn.bind("", "")
        conn.execute("", max_rows=2048)
        conn.send("H")
        page = []
        while True:
            t, p = conn.read_msg()
            page.append((t, p))
            if t in ("s", "C", "E"):
                break
        assert len(rows(page)) == 2048 and page[-1][0] == "s", types(page)[-3:]
        conn.send("C", b"P" + _cstr(""))
        conn.sync()
        m = conn.drain_to_ready()
        assert "E" not in types(m), errors(m)
        m = conn.run("SELECT currval('smoke_page_seq')")
        assert first_field(m) == b"2048", first_field(m)
    finally:
        conn.run("drop sequence if exists smoke_page_seq")


RECORD_LISTS = (
    "SELECT i, "
    "[{{'title': 'Senior Software Engineer ' || i, "
    "'company': 'Company number ' || i, 'city': 'Berlin district ' || i}}] "
    "AS positions, "
    "[{{'start_year': 2000 + i % 20, 'school': 'Technical University ' || i}}] "
    "AS educations, "
    "[{{'level': i % 5, 'since': DATE '2015-01-01' + i::INTEGER, "
    "'name': 'language ' || i}}] AS languages "
    "FROM range({rows}) t(i)"
)

OTHER_RECORD_LISTS = (
    "SELECT [{'a': 'other record text ' || i, 'b': i, 'c': [i, i + 1]}], "
    "[{'d': i::DOUBLE, 'e': 'more record text ' || i}] FROM range(20000) t(i)"
)


def _record_lists_text(i):
    since = (datetime(2015, 1, 1) + timedelta(days=i)).date().isoformat()
    return [
        str(i).encode(),
        b'{"(\\"Senior Software Engineer %d\\",\\"Company number %d\\",'
        b'\\"Berlin district %d\\")"}' % (i, i, i),
        b'{"(%d,\\"Technical University %d\\")"}' % (2000 + i % 20, i),
        b'{"(%d,%s,\\"language %d\\")"}' % (i % 5, since.encode(), i),
    ]


def _record_lists_binary(i):
    since = (datetime(2015, 1, 1) - datetime(2000, 1, 1)).days + i
    return [
        struct.pack("!q", i),
        [[(25, b"Senior Software Engineer %d" % i),
          (25, b"Company number %d" % i),
          (25, b"Berlin district %d" % i)]],
        [[(20, struct.pack("!q", 2000 + i % 20)),
          (25, b"Technical University %d" % i)]],
        [[(20, struct.pack("!q", i % 5)), (1082, struct.pack("!i", since)),
          (25, b"language %d" % i)]],
    ]


def _binary_records(value):
    ndim, _, _ = struct.unpack("!iiI", value[:12])
    assert ndim == 1, ndim
    count, _ = struct.unpack("!ii", value[12:20])
    off, out = 20, []
    for _ in range(count):
        (size,) = struct.unpack("!i", value[off:off + 4])
        record = value[off + 4:off + 4 + size]
        off += 4 + size
        (fields,) = struct.unpack("!i", record[:4])
        at, items = 4, []
        for _ in range(fields):
            oid, length = struct.unpack("!Ii", record[at:at + 8])
            items.append((oid, record[at + 8:at + 8 + length]))
            at += 8 + length
        out.append(items)
    return out


@pytest.mark.parametrize("result_format", [0, 1])
def test_paged_record_lists_keep_their_fields(conn, result_format):
    rows = 7000
    other = WireConn()
    try:
        conn.parse("", RECORD_LISTS.format(rows=rows))
        conn.bind("", "", result_format=result_format)
        got = []
        for page in (1000, 777, 2049, 1, 3000, 1500, 999, 2048, 4096):
            conn.execute("", max_rows=page)
            conn.send("H")
            while True:
                t, p = conn.read_msg()
                if t == "D":
                    got.append(_data_row(p))
                if t in ("s", "C", "E"):
                    break
            assert t != "E", errors([(t, p)])
            if t == "C":
                break
            assert not errors(other.run(OTHER_RECORD_LISTS))
        conn.sync()
        assert statuses(conn.drain_to_ready()) == ["I"]
    finally:
        other.close()
    assert len(got) == rows
    for row in got:
        i = struct.unpack("!q", row[0])[0] if result_format else int(row[0])
        if result_format:
            decoded = [row[0]] + [_binary_records(v) for v in row[1:]]
            assert decoded == _record_lists_binary(i), i
        else:
            assert row == _record_lists_text(i), i


RECORD_SHAPES = (
    "SELECT i, "
    "[{{'a': 'text field number one ' || i, 'b': 'text field number two ' || i, "
    "'c': 'text field number three ' || i}}] AS texts, "
    "[{{'x': 1000 + i, 'y': 2000 + i, 'z': 3000 + i}}] AS numbers, "
    "[{{'since': DATE '2015-01-01' + (i % 900)::INTEGER, "
    "'name': 'a language with a long name ' || i}}] AS mixed, "
    "{{'inner': {{'p': 'nested text value ' || i, 'q': i}}, 'tag': 'tag ' || i}} "
    "AS nested, "
    "MAP {{'k' || (i % 3): {{'v': i * 2, 'w': 'map value text ' || i}}}} AS map, "
    "[[{{'deep': 'deep text value ' || i}}]] AS deep, "
    "array_value({{'a': 'array text value ' || i, 'b': i}}, "
    "{{'a': 'second array text ' || i, 'b': -i}}) AS pair "
    "FROM range({rows}) t(i) WHERE i % 7 <> 3"
)


def _read_all(conn, query, result_format):
    conn.parse("", query)
    conn.bind("", "", result_format=result_format)
    conn.execute("")
    conn.sync()
    msgs = conn.drain_to_ready()
    assert not errors(msgs), errors(msgs)
    return {_data_row(p)[0]: p for p in rows(msgs)}


def _page_through(conn, query, result_format, pages, between=None):
    conn.parse("", query)
    conn.bind("", "", result_format=result_format)
    got = []
    for page in pages:
        conn.execute("", max_rows=page)
        conn.send("H")
        while True:
            t, p = conn.read_msg()
            if t == "D":
                got.append(p)
            if t in ("s", "C", "E"):
                break
        assert t != "E", errors([(t, p)])
        if t == "C":
            break
        if between:
            between()
    conn.sync()
    assert statuses(conn.drain_to_ready()) == ["I"]
    return got


@pytest.mark.parametrize("result_format", [0, 1])
def test_paged_records_of_every_shape_match_an_unpaged_read(conn, result_format):
    query = RECORD_SHAPES.format(rows=6000)
    other = WireConn()
    try:
        expected = _read_all(other, query, result_format)
        pages = [1000, 777, 2049, 1, 3000, 1500, 999, 2048, 4096, 6000]
        got = _page_through(conn, query, result_format, pages,
                            lambda: other.run_ok(OTHER_RECORD_LISTS))
    finally:
        other.close()
    assert len(got) == len(expected)
    for payload in got:
        key = _data_row(payload)[0]
        assert payload == expected[key], key


def _soak(conn, query, others, seconds=15, clients=()):
    references = {fmt: _read_all(conn, query, fmt) for fmt in (0, 1)}
    stop = threading.Event()
    failures = []

    def check(fmt, payloads):
        for payload in payloads:
            key = _data_row(payload)[0]
            if payload != references[fmt].get(key):
                failures.append((fmt, key))
                return False
        return True

    def session(work):
        try:
            c = WireConn()
            try:
                rounds = 0
                while not stop.is_set() and work(c, rounds):
                    rounds += 1
            finally:
                c.close()
        except Exception as e:
            failures.append(repr(e))

    def pager(seed):
        sizes = [1, 7, 100, 999, 1500, 2047, 2049, 3000]

        def work(c, rounds):
            fmt = (seed + rounds) % 2
            pages = [sizes[(seed * 7 + rounds * 3 + k) % len(sizes)]
                     for k in range(64)] + [0]
            return check(fmt, _page_through(c, query, fmt, pages))

        return work

    def reader(seed):
        def work(c, rounds):
            fmt = (seed + rounds) % 2
            got = _read_all(c, query, fmt)
            if len(got) != len(references[fmt]):
                failures.append((fmt, len(got)))
                return False
            return check(fmt, got.values())

        return work

    def other(c, rounds):
        c.run_ok(others[rounds % len(others)])
        return True

    works = [pager(s) for s in range(3)] + [reader(s) for s in range(2)]
    works += [other] * 3 + [client(check) for client in clients]
    threads = [threading.Thread(target=session, args=(w,)) for w in works]
    for t in threads:
        t.start()
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline and not failures:
        time.sleep(0.2)
    stop.set()
    for t in threads:
        t.join(timeout=120)
    assert not failures, failures[:5]
    assert first_field(conn.run_ok("SELECT 1")) == b"1"


def test_paged_records_stay_intact_while_other_sessions_run(conn):
    _soak(conn, RECORD_SHAPES.format(rows=20000),
          [OTHER_RECORD_LISTS, RECORD_SHAPES.format(rows=3000)])


def test_record_results_from_a_table_stay_intact_while_other_sessions_run(conn):
    conn.run_ok("DROP TABLE IF EXISTS paged_record_shapes")
    conn.run_ok("CREATE TABLE paged_record_shapes AS "
                + RECORD_SHAPES.format(rows=60000))
    try:
        _soak(conn, "SELECT * FROM paged_record_shapes WHERE i % 5 <> 2", [
            "SELECT texts, numbers FROM paged_record_shapes WHERE i % 11 = 4",
            "SELECT nested, map, pair FROM paged_record_shapes WHERE i % 13 <> 1",
            OTHER_RECORD_LISTS,
        ])
    finally:
        conn.run_ok("DROP TABLE IF EXISTS paged_record_shapes")


@pytest.mark.parametrize("rendering", ["duckdb", "postgres"])
def test_paged_records_match_an_unpaged_read_in_each_rendering(conn, rendering):
    query = RECORD_SHAPES.format(rows=6000)
    other = WireConn()
    try:
        for c in (conn, other):
            c.run_ok(f"SET sdb_rendering = '{rendering}'")
        expected = _read_all(other, query, 0)
        pages = [1000, 777, 2049, 1, 3000, 1500, 999, 2048, 4096, 6000]
        got = _page_through(conn, query, 0, pages,
                            lambda: other.run_ok(OTHER_RECORD_LISTS))
    finally:
        other.close()
    assert len(got) == len(expected)
    for payload in got:
        key = _data_row(payload)[0]
        assert payload == expected[key], key


def _copy_rows(data, binary):
    if not binary:
        return sorted(data.split(b"\n"))
    assert data.startswith(PGCOPY_SIGNATURE), data[:16]
    (extension,) = struct.unpack("!I", data[15:19])
    off = 19 + extension
    tuples = []
    while True:
        (fields,) = struct.unpack("!h", data[off:off + 2])
        if fields == -1:
            return sorted(tuples)
        start = off
        off += 2
        for _ in range(fields):
            (size,) = struct.unpack("!i", data[off:off + 4])
            off += 4 + max(size, 0)
        tuples.append(data[start:off])


def _copy_out(c, sql, binary):
    c.send("Q", _cstr(sql))
    msgs = c.drain_to_ready()
    assert not errors(msgs), errors(msgs)
    return _copy_rows(b"".join(p for t, p in msgs if t == "d"), binary)


@pytest.mark.parametrize("options", ["", "(FORMAT binary)", "(FORMAT csv)",
                                     "(RENDERING duckdb)"])
def test_copy_of_records_stays_intact_while_other_sessions_run(conn, options):
    sql = f"COPY ({RECORD_SHAPES.format(rows=6000)}) TO STDOUT {options}"
    binary = "binary" in options
    expected = _copy_out(conn, sql, binary)
    assert len(expected) > 5000
    stop = threading.Event()
    failures = []

    def copier():
        try:
            c = WireConn()
            try:
                while not stop.is_set():
                    if _copy_out(c, sql, binary) != expected:
                        failures.append(options)
                        return
            finally:
                c.close()
        except Exception as e:
            failures.append(repr(e))

    def other_sessions():
        try:
            c = WireConn()
            try:
                while not stop.is_set():
                    c.run_ok(OTHER_RECORD_LISTS)
            finally:
                c.close()
        except Exception as e:
            failures.append(repr(e))

    threads = [threading.Thread(target=copier) for _ in range(3)]
    threads += [threading.Thread(target=other_sessions) for _ in range(2)]
    for t in threads:
        t.start()
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline and not failures:
        time.sleep(0.2)
    stop.set()
    for t in threads:
        t.join(timeout=120)
    assert not failures, failures[:5]


RECORD_PARAMETERS = [
    ("STRUCT(a INTEGER, b INTEGER)", b"(1,2)",
     [(23, struct.pack("!i", 1)), (23, struct.pack("!i", 2))]),
    ("STRUCT(s VARCHAR, t VARCHAR)", b"(x,y)", [(25, b"x"), (25, b"y")]),
    ("STRUCT(d DATE, n BIGINT)", b"(2024-01-02,7)",
     [(1082, struct.pack("!i", 8767)), (20, struct.pack("!q", 7))]),
]


def _binary_record_parameter(fields):
    body = struct.pack("!i", len(fields))
    for oid, data in fields:
        body += struct.pack("!Ii", oid, len(data)) + data
    return body


@pytest.mark.parametrize("fmt", [0, 1])
def test_record_parameters_of_several_types_in_one_bind(conn, fmt):
    for order in itertools.permutations(RECORD_PARAMETERS):
        sql = "SELECT " + ", ".join(
            f"${i + 1}::{decl} AS p{i}" for i, (decl, _, _) in enumerate(order))
        params = [text if fmt == 0 else _binary_record_parameter(fields)
                  for _, text, fields in order]
        conn.parse("", sql)
        conn.bind("", "", params, formats=[fmt])
        conn.execute("")
        conn.sync()
        m = conn.drain_to_ready()
        assert not errors(m), (sql, errors(m))
        rows = [_data_row(p) for t, p in m if t == "D"]
        assert rows == [[text for _, text, _ in order]], (sql, rows)


# --- portal lifetime: independent of the statement, scoped to the txn --------
# PG/CockroachDB/pgwire-rs all bind a portal to a refcounted plan, NOT to the
# prepared-statement entry, so Close/re-Parse of the statement leaves a bound
# portal working; and a non-holdable portal is dropped at the txn boundary.


def test_close_statement_keeps_bound_portal(conn):
    # Closing prepared statement S must NOT destroy a portal already bound from
    # it -- the portal co-owns the plan (PG GetCachedPlan refcount). Regression:
    # serenedb cascade-dropped the portal, so Execute hit 34000.
    conn.parse("s_keep", "select 42")
    conn.bind("p_keep", "s_keep")
    conn.send("C", b"S" + _cstr("s_keep"))  # Close statement S
    conn.execute("p_keep")  # the portal must still run
    conn.sync()
    m = conn.drain_to_ready()
    assert "E" not in types(m), errors(m)
    assert "3" in types(m), types(m)  # CloseComplete for the statement
    assert rows(m) and rows(m)[0].endswith(b"42"), rows(m)


def test_reparse_unnamed_keeps_bound_portal(conn):
    # Re-Parse of the unnamed statement drops the prior unnamed source, but a
    # portal already bound from it keeps its own plan. Regression: serenedb
    # Reset()'d the anon statement in place, orphaning the portal -> it returned
    # the NEW statement's result (8 instead of 7).
    conn.parse("", "select 7")
    conn.bind("p_anon", "")
    conn.parse("", "select 8")  # re-Parse unnamed
    conn.execute("p_anon")  # must still yield 7
    conn.sync()
    m = conn.drain_to_ready()
    assert "E" not in types(m), errors(m)
    assert rows(m) and rows(m)[0].endswith(b"7"), rows(m)


def test_portal_dropped_at_committing_sync(conn):
    # A non-holdable portal bound in the implicit block is dropped when the block
    # commits at Sync (PG PreCommit_Portals; CockroachDB closes all wire portals
    # at the txn boundary). Re-Execute -> 34000. Regression: serenedb kept portals
    # until session teardown, so a re-Executed DML portal reported "INSERT 0 0".
    conn.run_ok("drop table if exists t_pdrop")
    assert "E" not in types(conn.run("create table t_pdrop(id int)"))
    try:
        conn.parse("ins_pd", "insert into t_pdrop values (1)")
        conn.bind("pp_pd", "ins_pd")
        conn.execute("pp_pd")
        conn.sync()  # commits the implicit block -> drops pp_pd
        m1 = conn.drain_to_ready()
        assert "E" not in types(m1), errors(m1)
        conn.execute("pp_pd")  # portal is gone now
        conn.sync()
        m2 = conn.drain_to_ready()
        assert sqlstates(m2) == ["34000"], (types(m2), tags(m2), errors(m2))
    finally:
        conn.run_ok("drop table if exists t_pdrop")


@pytest.mark.parametrize("extended", [False, True])
@pytest.mark.parametrize("end", ["COMMIT", "ROLLBACK"])
def test_chained_transaction_drops_the_portals_of_the_last_one(conn, end, extended):
    def run(sql):
        if extended:
            return conn.run(sql)
        conn.send("Q", _cstr(sql))
        return conn.drain_to_ready()

    assert statuses(run("BEGIN")) == ["T"]
    conn.parse("", "SELECT * FROM generate_series(1, 5)")
    conn.bind("chained_p", "")
    conn.execute("chained_p", 1)
    conn.sync()
    m = conn.drain_to_ready()
    assert len(rows(m)) == 1 and "s" in types(m), (types(m), errors(m))
    m = run(f"{end} AND CHAIN")
    assert tags(m) == [end.encode() + b"\x00"], errors(m)
    assert statuses(m) == ["T"]
    conn.execute("chained_p")
    conn.sync()
    m = conn.drain_to_ready()
    assert sqlstates(m) == ["34000"], (types(m), errors(m))
    assert statuses(m) == ["E"]
    m = run("COMMIT AND CHAIN")
    assert tags(m) == [b"ROLLBACK\x00"], errors(m)
    assert statuses(m) == ["T"]
    assert statuses(run("ROLLBACK")) == ["I"]


@pytest.mark.faults
@pytest.mark.usefixtures("own_server")
def test_implicit_block_commit_error_replaces_command_complete(conn):
    # PG commits the implicit block in finish_xact_command BEFORE EndCommand
    # (postgres.c:1304-1314), so a commit-time failure is reported as an
    # ErrorResponse *instead of* the final statement's CommandComplete -- never
    # one then the other. Regression: serenedb committed in CommitAndReportReady
    # after RunSimpleQuery had already emitted every CommandComplete, so the
    # client saw C,C,E. Triggered deterministically via the implicit_block_commit
    # fault (commit failures are otherwise unreachable -- DuckDB has no deferred
    # constraints).
    def simple(sql):
        conn.send("Q", _cstr(sql))
        return conn.drain_to_ready()

    assert "E" not in types(simple("set GLOBAL sdb_faults='implicit_block_commit'"))
    try:
        assert "E" not in types(simple("drop table if exists t_c5"))
        assert "E" not in types(simple("create table t_c5(id int)"))
        # Single-statement autocommit DDL above never opens an implicit block, so
        # the fault only trips on the multi-statement block below.
        m = simple("insert into t_c5 values (1); insert into t_c5 values (2)")
        assert sqlstates(m) == ["40001"], (types(m), sqlstates(m))
        assert types(m).count("C") == 1, (
            "commit error must replace the last CommandComplete",
            types(m),
        )
        assert tags(m) == [b"INSERT 0 1\x00"], tags(m)
        assert statuses(m) == ["I"], statuses(m)
        # Failed commit rolled the whole block back: no rows survived.
        assert first_field(simple("select count(*) from t_c5")) == b"0"
    finally:
        simple("set GLOBAL sdb_faults='-implicit_block_commit'")
        simple("drop table if exists t_c5")


def test_copy_from_stdin_extended(conn):
    conn.run_ok("drop table if exists smoke_copy_ext")
    assert "E" not in types(conn.run("create table smoke_copy_ext(a int, b text)"))
    try:
        conn.parse("", "copy smoke_copy_ext from stdin")
        conn.bind("", "")
        conn.execute("")
        assert conn.read_msg()[0] == "1"
        assert conn.read_msg()[0] == "2"
        assert conn.read_msg()[0] == "G"  # CopyInResponse before Sync
        conn.send("d", b"1\tone\n")
        conn.send("d", b"2\ttwo\n")
        conn.send("c")
        conn.sync()
        m = conn.drain_to_ready()
        assert any(b"COPY 2" in t for t in tags(m)), types(m)

        m = conn.run("select count(*), min(b) from smoke_copy_ext")
        assert len(rows(m)) == 1
        assert b"2" in rows(m)[0] and b"one" in rows(m)[0]
    finally:
        conn.run_ok("drop table if exists smoke_copy_ext")


def test_copy_from_stdin_answers_a_hidden_table_as_a_missing_one(conn):
    conn.run_ok("drop table if exists copy_hidden_t")
    conn.run_ok("drop role if exists copy_hidden_reader")
    conn.run_ok("create table copy_hidden_t(a int, b text, c int)")
    conn.run_ok("create role copy_hidden_reader")
    try:
        conn.run_ok("set role copy_hidden_reader")
        answers = {}
        for table in ("copy_hidden_t", "copy_hidden_missing"):
            for columns in ("", " (zzz)"):
                conn.parse("", f"copy {table}{columns} from stdin")
                conn.bind("", "")
                conn.execute("")
                assert conn.read_msg()[0] == "1"
                assert conn.read_msg()[0] == "2"
                t, payload = conn.read_msg()
                assert t == "G"
                conn.send("c")
                conn.sync()
                found = errors(conn.drain_to_ready())
                assert found
                message = found[0]["M"].split("\n")[0].replace(table, "<table>")
                answers.setdefault(table, []).append((payload, found[0]["C"], message))
        assert answers["copy_hidden_t"] == answers["copy_hidden_missing"]
    finally:
        conn.run_ok("reset role")
        conn.run_ok("drop table if exists copy_hidden_t")
        conn.run_ok("drop role if exists copy_hidden_reader")


def test_copy_from_stdin_quoted_upper_case_format(conn):
    conn.run_ok("drop table if exists smoke_copy_fmt_case")
    conn.run_ok("create table smoke_copy_fmt_case(a int, b text)")
    try:
        conn.send("Q", _cstr("copy smoke_copy_fmt_case from stdin (format 'TEXT')"))
        assert conn.read_msg()[0] == "G"
        conn.send("d", b"1\tone\n2\ttw")
        conn.send("d", b"o\n")
        conn.send("c")
        m = conn.drain_to_ready()
        assert any(b"COPY 2" in t for t in tags(m)), errors(m)

        conn.send("Q", _cstr("copy smoke_copy_fmt_case from stdin (format 'CSV')"))
        assert conn.read_msg()[0] == "G"
        conn.send("d", b'3,""\n')
        conn.send("c")
        m = conn.drain_to_ready()
        assert any(b"COPY 1" in t for t in tags(m)), errors(m)

        m = conn.run("select string_agg(a || ':' || coalesce(b, 'NULL'), ' ' order by a) from smoke_copy_fmt_case")
        assert first_field(m) == b"1:one 2:two 3:", rows(m)
    finally:
        conn.run_ok("drop table if exists smoke_copy_fmt_case")


@pytest.mark.faults
@pytest.mark.usefixtures("own_server")
def test_copy_feeder_error_ends_the_copy(conn):
    # A throw in the COPY FROM STDIN feeder, the io coroutine that hands the
    # client's CopyData to the COPY, fails the COPY and closes the connection,
    # whose place in the client's stream is lost. The throw used to end the
    # feeder without telling the COPY: the worker waited for data forever, and
    # the client for the COPY's answer.
    conn.run_ok("set GLOBAL sdb_faults='copy_feeder_throw'")
    c = WireConn()
    try:
        c.run_ok("drop table if exists t_copy_feeder")
        c.run_ok("create table t_copy_feeder(a int)")
        c.send("Q", _cstr("copy t_copy_feeder from stdin"))
        assert c.read_msg()[0] == "G"
        c.sock.settimeout(10)
        with pytest.raises((EOFError, ConnectionError)):
            c.send("d", b"1\n")
            c.send("c")
            while True:
                c.read_msg()
        assert first_field(conn.run("select count(*) from t_copy_feeder")) == b"0"
    finally:
        conn.run("set GLOBAL sdb_faults='-copy_feeder_throw'")
        c.sock.close()
        conn.run("drop table if exists t_copy_feeder")


@pytest.mark.faults
@pytest.mark.usefixtures("own_server")
def test_copy_takes_rows_while_the_client_waits(conn):
    conn.run_ok("set GLOBAL sdb_faults='pause_copy_take_blocked'")
    c = WireConn()
    try:
        conn.run_ok("drop table if exists t_copy_taken")
        conn.run_ok("create table t_copy_taken(a int)")
        c.send("Q", _cstr("copy t_copy_taken from stdin"))
        assert c.read_msg()[0] == "G"
        deadline = time.time() + 10
        while "E" in types(conn.run("set GLOBAL sdb_faults='-pause_copy_take_blocked:parked'")):
            assert time.time() < deadline, "the COPY never waited for data"
            time.sleep(0.05)
        conn.run_ok("set GLOBAL sdb_faults='pause_copy_take_blocked:release'")
        c.send("d", b"1\n2\n")
        await_copied(conn, "t_copy_taken", 2)
        c.send("c")
        m = c.drain_to_ready()
        assert tags(m) == [b"COPY 2\x00"], errors(m)
    finally:
        conn.run("reset GLOBAL sdb_faults")
        c.close()
        conn.run("drop table if exists t_copy_taken")


@pytest.mark.faults
@pytest.mark.usefixtures("own_server")
def test_copy_readers_waiting_for_data_leave_their_threads_to_other_sessions(conn):
    c = WireConn()
    try:
        conn.run_ok("drop table if exists t_copy_slots")
        conn.run_ok("create table t_copy_slots(a int)")
        c.send("Q", _cstr("copy t_copy_slots from stdin (format csv)"))
        assert c.read_msg()[0] == "G"
        c.send("d", b"1\n2\n")
        await_copied(conn, "t_copy_slots", 2)
        conn.run_ok("set GLOBAL sdb_faults='pause_copy_take_blocked'")
        c.send("d", b"3\n4\n")
        deadline = time.time() + 10
        while "E" in types(conn.run("set GLOBAL sdb_faults='-pause_copy_take_blocked:parked'")):
            assert time.time() < deadline, "the COPY never waited for data again"
            time.sleep(0.05)
        conn.run_ok("set GLOBAL sdb_faults='pause_copy_take_blocked:release'")
        c.send("c")
        m = c.drain_to_ready()
        assert tags(m) == [b"COPY 4\x00"], errors(m)
    finally:
        conn.run("reset GLOBAL sdb_faults")
        c.close()
        conn.run("drop table if exists t_copy_slots")


@pytest.mark.faults
@pytest.mark.usefixtures("own_server")
def test_copy_takes_rows_that_arrive_while_earlier_rows_are_held(conn):
    c = WireConn()
    try:
        conn.run_ok("drop table if exists t_copy_held")
        conn.run_ok("create table t_copy_held(a int)")
        conn.run_ok("set GLOBAL sdb_faults='pause_copy_from_mid_stream'")
        c.send("Q", _cstr("copy t_copy_held from stdin"))
        assert c.read_msg()[0] == "G"
        c.send("d", b"1\n2\n")
        await_copied(conn, "t_copy_held", 2)
        conn.run_ok("set GLOBAL sdb_faults='pause_copy_take_blocked'")
        c.send("d", b"3\n4\n")
        deadline = time.time() + 10
        while "E" in types(conn.run("set GLOBAL sdb_faults='-pause_copy_take_blocked:parked'")):
            assert time.time() < deadline, "the COPY never waited for more data"
            time.sleep(0.05)
        conn.run_ok("set GLOBAL sdb_faults='pause_copy_take_blocked:release'")
        conn.run_ok("set GLOBAL sdb_faults='-pause_copy_from_mid_stream'")
        await_copied(conn, "t_copy_held", 4)
        c.send("c")
        m = c.drain_to_ready()
        assert tags(m) == [b"COPY 4\x00"], errors(m)
    finally:
        conn.run("reset GLOBAL sdb_faults")
        c.close()
        conn.run("drop table if exists t_copy_held")


@pytest.mark.faults
@pytest.mark.usefixtures("own_server")
def test_copy_stops_reading_while_its_rows_wait(conn):
    block = b"1234567890\n" * 6000
    blocks = 800
    sent = 0
    finished = threading.Event()
    c = WireConn()

    def write():
        nonlocal sent
        try:
            for _ in range(blocks):
                c.send("d", block)
                sent += 1
        finally:
            finished.set()

    conn.run_ok("set GLOBAL sdb_faults='pause_copy_from_mid_stream'")
    try:
        c.run_ok("set threads = 1")
        c.run_ok("drop table if exists t_copy_backlog")
        c.run_ok("create table t_copy_backlog(a bigint)")
        c.send("Q", _cstr("copy t_copy_backlog from stdin"))
        assert c.read_msg()[0] == "G"
        writer = threading.Thread(target=write, daemon=True)
        writer.start()
        deadline = time.time() + 60
        last = -1
        while sent != last:
            assert time.time() < deadline, "the client never stopped sending"
            last = sent
            time.sleep(1)
        assert not finished.is_set() and sent < blocks
        conn.run_ok("set GLOBAL sdb_faults='-pause_copy_from_mid_stream'")
        writer.join(timeout=120)
        assert finished.is_set()
        c.send("c")
        m = c.drain_to_ready()
        assert tags(m) == [b"COPY %d\x00" % (blocks * 6000)], errors(m)
    finally:
        conn.run("reset GLOBAL sdb_faults")
        c.close()
        conn.run("drop table if exists t_copy_backlog")


def test_copy_disconnect_ends_the_session(conn):
    c = WireConn()
    try:
        conn.run_ok("drop table if exists t_copy_done_wake")
        conn.run_ok("create table t_copy_done_wake(a int)")
        c.send("Q", _cstr("copy t_copy_done_wake from stdin"))
        assert c.read_msg()[0] == "G"
        c.send("d", b"1\n")
        await_copied(conn, "t_copy_done_wake", 1)
        c.sock.close()
        deadline = time.time() + 10
        while first_field(conn.run(
                "select count(*) from pg_stat_activity "
                "where query like 'copy t_copy_done_wake%'")) != b"0":
            assert time.time() < deadline, "the COPY session never ended"
            time.sleep(0.1)
        assert first_field(conn.run("select count(*) from t_copy_done_wake")) == b"0"
    finally:
        c.sock.close()
        conn.run("drop table if exists t_copy_done_wake")


def await_full_socket(sock):
    unread = -1
    while (now := len(sock.recv(1 << 24, socket.MSG_PEEK))) != unread:
        unread = now
        time.sleep(0.2)


@pytest.mark.faults
@pytest.mark.usefixtures("own_server_two_io_threads")
def test_terminate_closes_a_session_that_waits_for_its_canceled_write():
    ctl = WireConn()
    victim = WireConn()
    try:
        pid = int(first_field(victim.run("select pg_backend_pid()")))
        victim.send("Q", _cstr("select repeat('x', 1000) from range(40000)"))
        await_full_socket(victim.sock)
        ctl.run_ok("set GLOBAL sdb_faults='pause_write_completed'")
        ctl.run_ok(f"select pg_terminate_backend({pid})")
        deadline = time.time() + 10
        while "E" in types(ctl.run("set GLOBAL sdb_faults='-pause_write_completed:parked'")):
            assert time.time() < deadline, "the write was never canceled"
            time.sleep(0.05)
        time.sleep(0.5)
        ctl.run_ok("set GLOBAL sdb_faults='pause_write_completed:release'")
        victim.sock.settimeout(10)
        while victim.sock.recv(1 << 20):
            pass
    finally:
        ctl.run("reset GLOBAL sdb_faults")
        ctl.close()
        victim.sock.close()


@pytest.mark.faults
@pytest.mark.usefixtures("own_server_two_io_threads")
def test_bytes_read_while_a_query_runs_keep_their_place():
    ctl = WireConn()
    c = WireConn()
    try:
        c.send("Q", _cstr("set GLOBAL sdb_faults='pause_recv_completed'; select pg_sleep(1)"))
        time.sleep(0.3)
        c.send("Q", _cstr("select 1"))
        first = c.drain_to_ready()
        assert not errors(first), errors(first)
        deadline = time.time() + 10
        while "E" in types(ctl.run("set GLOBAL sdb_faults='-pause_recv_completed:parked'")):
            assert time.time() < deadline, "the read never completed"
            time.sleep(0.05)
        ctl.run_ok("set GLOBAL sdb_faults='pause_recv_completed:release'")
        assert first_field(c.drain_to_ready()) == b"1"
        for i in range(2, 6):
            c.send("Q", _cstr(f"select {i}"))
            msgs = c.drain_to_ready()
            assert not errors(msgs), errors(msgs)
            assert first_field(msgs) == str(i).encode()
    finally:
        ctl.run("reset GLOBAL sdb_faults")
        ctl.close()
        c.close()


@pytest.mark.parametrize("options,row,rows,taken", [
    ("format csv, sample_size 1000", b"%d,%s\n", 3072, 3072),
    ("format csv, auto_detect false", b"%d,%s\n", 3072, 3072),
    ("format json", b'{"a": %d, "b": "%s"}\n', 3072, 3072),
])
def test_copy_from_stdin_takes_rows_before_its_stream_ends(conn, options, row, rows, taken):
    c = WireConn()
    try:
        conn.run_ok("drop table if exists t_copy_open")
        conn.run_ok("create table t_copy_open(a int, b text)")
        c.send("Q", _cstr(f"copy t_copy_open from stdin ({options})"))
        assert c.read_msg()[0] == "G"
        c.send("d", b"".join(row % (i, b"x" * 1000) for i in range(rows)))
        await_copied(conn, "t_copy_open", taken, at_least=True)
        c.send("c")
        m = c.drain_to_ready()
        assert tags(m) == [b"COPY %d\x00" % rows], errors(m)
    finally:
        c.close()
        conn.run("drop table if exists t_copy_open")


def test_copy_from_stdin_takes_avro_blocks_before_its_stream_ends(conn):
    rows = 3072
    written = conn.run(
        f"copy (select i::int as a, repeat('x', 1000) as b from range({rows}) t(i)) "
        "to stdout (format avro)")
    payload = b"".join(p for t, p in written if t == "d")
    assert len(payload) > 2 << 20, len(payload)
    c = WireConn()
    try:
        conn.run_ok("drop table if exists t_copy_open_avro")
        conn.run_ok("create table t_copy_open_avro(a int, b text)")
        c.send("Q", _cstr("copy t_copy_open_avro from stdin (format avro)"))
        assert c.read_msg()[0] == "G"
        c.send("d", payload)
        await_copied(conn, "t_copy_open_avro", rows)
        c.send("c")
        m = c.drain_to_ready()
        assert tags(m) == [b"COPY %d\x00" % rows], errors(m)
    finally:
        c.close()
        conn.run("drop table if exists t_copy_open_avro")


def test_copy_to_stdout_extended(conn):
    # COPY ... TO STDOUT over the extended protocol: Parse/Bind/Execute must
    # route to the wire collector and emit CopyOutResponse(H) + CopyData(d) +
    # CopyDone(c) + CommandComplete("COPY N"), not a normal RowDescription path.
    conn.run_ok("drop table if exists smoke_copy_to_ext")
    assert "E" not in types(conn.run("create table smoke_copy_to_ext(a int, b text)"))
    try:
        conn.run_ok("insert into smoke_copy_to_ext values (1,'one'),(2,'two')")
        conn.parse("", "copy smoke_copy_to_ext to stdout")
        conn.bind("", "")
        conn.execute("")
        conn.sync()
        m = conn.drain_to_ready()
        t = types(m)
        assert "E" not in t, errors(m)
        assert "H" in t and "c" in t, t  # CopyOutResponse + CopyDone
        assert any(b"COPY 2" in tg for tg in tags(m)), tags(m)
        # the row values flow through the CopyData stream (delimiter/header are
        # the DuckDB-native text format's concern, covered in test_copy.py)
        body = b"".join(p for tt, p in m if tt == "d")
        assert b"one" in body and b"two" in body, body
    finally:
        conn.run_ok("drop table if exists smoke_copy_to_ext")


def test_copy_to_stdout_binary_extended(conn):
    conn.run_ok("drop table if exists smoke_copy_tobin_ext")
    assert "E" not in types(conn.run("create table smoke_copy_tobin_ext(a int, b text)"))
    try:
        conn.run_ok(
            "insert into smoke_copy_tobin_ext values (1,'one'),(2,'two'),(3,'three')"
        )
        conn.parse("", "copy smoke_copy_tobin_ext to stdout (format binary)")
        conn.bind("", "")
        conn.execute("")
        conn.sync()
        m = conn.drain_to_ready()
        assert "E" not in types(m), errors(m)
        assert "H" in types(m) and "c" in types(m), types(m)
        blob = b"".join(p for t, p in m if t == "d")
        assert blob.startswith(PGCOPY_SIGNATURE), blob[:11]
        assert blob.endswith(b"\xff\xff"), "PGCOPY -1 trailer"
        assert any(b"COPY 3" in tg for tg in tags(m)), tags(m)
    finally:
        conn.run_ok("drop table if exists smoke_copy_tobin_ext")


def test_prepared_copy_runs_on_every_execute(conn):
    conn.sock.settimeout(10)
    conn.run_ok("drop table if exists t_copy_rerun")
    conn.run_ok("create table t_copy_rerun(a int)")
    try:
        conn.run_ok("insert into t_copy_rerun values (1), (2)")
        conn.parse("copy_rerun_out", "copy t_copy_rerun to stdout")
        conn.parse("", "copy t_copy_rerun to stdout")
        conn.sync()
        assert not errors(conn.drain_to_ready())
        for stmt in ("copy_rerun_out", "copy_rerun_out", "", ""):
            conn.bind("", stmt)
            conn.execute("")
            conn.sync()
            m = conn.drain_to_ready()
            assert tags(m) == [b"COPY 2\0"], errors(m)
            body = b"".join(p for t, p in m if t == "d")
            assert sorted(body.splitlines()) == [b"1", b"2"], body
        conn.parse("copy_rerun_in", "copy t_copy_rerun from stdin")
        conn.sync()
        assert not errors(conn.drain_to_ready())
        for value in (b"3\n", b"4\n"):
            conn.bind("", "copy_rerun_in")
            conn.execute("")
            assert [conn.read_msg()[0], conn.read_msg()[0]] == ["2", "G"]
            conn.send("d", value)
            conn.send("c")
            conn.sync()
            m = conn.drain_to_ready()
            assert tags(m) == [b"COPY 1\0"], errors(m)
        m = conn.run("select string_agg(a::varchar, ',' order by a) from t_copy_rerun")
        assert first_field(m) == b"1,2,3,4", rows(m)
    finally:
        conn.run_ok("drop table if exists t_copy_rerun")


@pytest.mark.parametrize(
    "query",
    [
        "copy t_portal_done to stdout",
        "insert into t_portal_done values (3)",
        "truncate t_portal_done, t_portal_done2",
    ],
)
def test_finished_command_portal_cannot_run_again(conn, query):
    conn.run_ok("drop table if exists t_portal_done")
    conn.run_ok("drop table if exists t_portal_done2")
    conn.run_ok("create table t_portal_done(a int)")
    conn.run_ok("create table t_portal_done2(a int)")
    try:
        conn.run_ok("insert into t_portal_done values (1), (2)")
        conn.parse("", query)
        conn.bind("p", "")
        conn.execute("p")
        conn.execute("p")
        conn.sync()
        m = conn.drain_to_ready()
        assert len(tags(m)) == 1, tags(m)
        assert [(e["C"], e["M"]) for e in errors(m)] == [
            ("55000", 'portal "p" cannot be run')
        ]
        m = conn.run("select count(*) from t_portal_done")
        assert first_field(m) == b"2", rows(m)
    finally:
        conn.run_ok("drop table if exists t_portal_done")
        conn.run_ok("drop table if exists t_portal_done2")


def test_drained_query_portal_runs_again_empty(conn):
    conn.parse("", "select 1")
    conn.bind("p", "")
    conn.execute("p")
    conn.execute("p")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert tags(m) == [b"SELECT 1\0", b"SELECT 0\0"], tags(m)


def test_copy_binary_round_trip_extended(conn):
    # Full binary COPY both directions over the EXTENDED protocol: TO STDOUT
    # (FORMAT BINARY) produces the PGCOPY stream and FROM STDIN (FORMAT BINARY)
    # loads it back unchanged, including a NULL. Exercises both the deferred
    # COPY-FROM bind-at-Execute path and the extended COPY-TO routing.
    conn.run_ok("drop table if exists smoke_bin_src_ext")
    conn.run_ok("drop table if exists smoke_bin_dst_ext")
    assert "E" not in types(conn.run("create table smoke_bin_src_ext(x int, label text)"))
    assert "E" not in types(conn.run("create table smoke_bin_dst_ext(x int, label text)"))
    try:
        conn.run_ok("insert into smoke_bin_src_ext values (1,'one'),(2,null),(3,'three')")
        conn.parse("", "copy smoke_bin_src_ext to stdout (format binary)")
        conn.bind("", "")
        conn.execute("")
        conn.sync()
        m = conn.drain_to_ready()
        assert "E" not in types(m), errors(m)
        blob = b"".join(p for t, p in m if t == "d")
        assert blob.startswith(PGCOPY_SIGNATURE) and blob.endswith(b"\xff\xff")

        conn.parse("", "copy smoke_bin_dst_ext from stdin (format binary)")
        conn.bind("", "")
        conn.execute("")
        assert conn.read_msg()[0] == "1"  # ParseComplete
        assert conn.read_msg()[0] == "2"  # BindComplete
        assert conn.read_msg()[0] == "G"  # CopyInResponse before Sync
        conn.send("d", blob)
        conn.send("c")
        conn.sync()
        m = conn.drain_to_ready()
        assert any(b"COPY 3" in t for t in tags(m)), types(m)

        assert first_field(conn.run("select count(*) from smoke_bin_dst_ext")) == b"3"
        assert first_field(conn.run("select sum(x) from smoke_bin_dst_ext")) == b"6"
        # the NULL label survived the round trip (count(label) skips NULLs)
        assert first_field(conn.run("select count(label) from smoke_bin_dst_ext")) == b"2"
    finally:
        conn.run_ok("drop table if exists smoke_bin_src_ext")
        conn.run_ok("drop table if exists smoke_bin_dst_ext")


def test_copy_binary_header_flags_rejected(conn):
    # PG validates the PGCOPY header flags word: the WITH-OIDS bit, any other
    # high-16-bit "critical" flag, and a negative header-extension length are
    # each rejected with 22P04 rather than silently misparsed. A clean header
    # (flags 0, ext 0) still loads.
    conn.run_ok("drop table if exists smoke_copy_hdr")
    assert "E" not in types(conn.run("create table smoke_copy_hdr(a int)"))
    try:

        def copy_blob(blob):
            conn.parse("", "copy smoke_copy_hdr from stdin (format binary)")
            conn.bind("", "")
            conn.execute("")
            assert conn.read_msg()[0] == "1"  # ParseComplete
            assert conn.read_msg()[0] == "2"  # BindComplete
            assert conn.read_msg()[0] == "G"  # CopyInResponse
            conn.send("d", blob)
            conn.send("c")
            conn.sync()
            return conn.drain_to_ready()

        # flags packed unsigned (1<<31 overflows signed int32); ext-len signed.
        def header(flags, ext_len):
            return (
                PGCOPY_SIGNATURE
                + struct.pack("!I", flags)
                + struct.pack("!i", ext_len)
                + b"\xff\xff"  # PGCOPY trailer: zero rows
            )

        assert sqlstates(copy_blob(header(1 << 16, 0))) == ["22P04"]  # WITH OIDS
        assert sqlstates(copy_blob(header(1 << 31, 0))) == ["22P04"]  # critical flag
        assert sqlstates(copy_blob(header(0, -1))) == ["22P04"]  # negative length

        # A clean header with one row loads.
        row = struct.pack("!h", 1) + struct.pack("!i", 4) + struct.pack("!i", 42)
        m = copy_blob(PGCOPY_SIGNATURE + struct.pack("!ii", 0, 0) + row + b"\xff\xff")
        assert "E" not in types(m), errors(m)
        assert any(b"COPY 1" in t for t in tags(m)), tags(m)
        assert first_field(conn.run("select count(*) from smoke_copy_hdr")) == b"1"
    finally:
        conn.run_ok("drop table if exists smoke_copy_hdr")


def test_copy_csv_keeps_eod_marker_as_data(conn):
    # PG treats "\." as end-of-data only in TEXT mode; in CSV a sole field of
    # "\." is real data. Regression: serenedb stripped a trailing "\.\n" from the
    # CopyData frame for CSV too (the strip was gated on !binary), losing the
    # row. HEADER false avoids CSV header auto-detection masking the row count.
    conn.run_ok("drop table if exists smoke_csv_eod")
    assert "E" not in types(conn.run("create table smoke_csv_eod(a text)"))
    try:
        conn.parse("", "copy smoke_csv_eod from stdin (format csv, header false)")
        conn.bind("", "")
        conn.execute("")
        assert conn.read_msg()[0] == "1"  # ParseComplete
        assert conn.read_msg()[0] == "2"  # BindComplete
        assert conn.read_msg()[0] == "G"  # CopyInResponse
        # One CopyData frame ending in "\.\n" -- the trailing suffix the strip hit.
        conn.send("d", b"x\n\\.\n")
        conn.send("c")
        conn.sync()
        m = conn.drain_to_ready()
        assert any(b"COPY 2" in t for t in tags(m)), (tags(m), errors(m))
        assert first_field(conn.run("select count(*) from smoke_csv_eod")) == b"2"
        assert (
            first_field(conn.run(r"select count(*) from smoke_csv_eod where a = '\.'"))
            == b"1"
        )
    finally:
        conn.run_ok("drop table if exists smoke_csv_eod")


def test_copy_text_eod_marker_across_frames(conn):
    marker_alone = "end-of-copy marker is not alone on its line"
    cases = [
        ([b"1\tone\n\\", b".\n"], (1, 1), None),
        ([b"1\tone\r\n\\.", b"\r\n"], (1, 1), None),
        ([b"1\tone\r\n\\.\r", b"\n"], (1, 1), None),
        ([b"1\tone\n\\", b".", b"\n"], (1, 1), None),
        ([b"1\tone\n\\."], None, marker_alone),
        ([b"1\tone\n\\.\n", b"2\ttwo\n"], (1, 1), None),
        ([b"1\tone\n\\", b"N\ttwo\n"], (2, 1), None),
        ([b"\\N\tone\n"], (1, 0), None),
        ([b"1\tone\n\\.x\n"], None, marker_alone),
        ([b"1\tone\n\\.\rx\n"], None, "literal carriage return found in data"),
        ([b"1\ta\\.b\n"], None, marker_alone),
        ([b"1\tone\\\n\\.\n"], None, marker_alone),
        ([b"1\tone\\", b"\n\\.\n"], None, marker_alone),
        ([b"1\tone\n2\ttwo\\\\\n\\.\n3\tthree\n"], (2, 2), None),
        ([b"1\tone\n2\ttwo\\", b"\\\n\\.\n3\tthree\n"], (2, 2), None),
    ]
    conn.run_ok("drop table if exists smoke_copy_eod_frames")
    assert "E" not in types(conn.run("create table smoke_copy_eod_frames(a int, b text)"))
    try:
        for frames, counts, error in cases:
            conn.run_ok("delete from smoke_copy_eod_frames")
            conn.send("Q", _cstr("copy smoke_copy_eod_frames from stdin"))
            assert conn.read_msg()[0] == "G", frames
            for frame in frames:
                conn.send("d", frame)
            conn.send("c")
            m = conn.drain_to_ready()
            if error:
                assert [e.get("M") for e in errors(m)] == [error], (frames, errors(m))
                continue
            assert tags(m) == [f"COPY {counts[0]}\x00".encode()], (frames, errors(m))
            m = conn.run("select count(*), count(a), min(b) from smoke_copy_eod_frames")
            assert all_fields(m) == [str(counts[0]).encode(), str(counts[1]).encode(),
                                     b"one"], (frames, all_fields(m))
    finally:
        conn.run_ok("drop table if exists smoke_copy_eod_frames")


def test_copy_binary_data_after_eof_marker_rejected(conn):
    # PG requires CopyDone to follow the PGCOPY -1 trailer immediately; any bytes
    # between the trailer and CopyDone are rejected with 22P04. Regression:
    # serenedb used to silently drain them.
    conn.run_ok("drop table if exists smoke_copy_eofm")
    assert "E" not in types(conn.run("create table smoke_copy_eofm(a int)"))
    try:
        conn.parse("", "copy smoke_copy_eofm from stdin (format binary)")
        conn.bind("", "")
        conn.execute("")
        assert conn.read_msg()[0] == "1"  # ParseComplete
        assert conn.read_msg()[0] == "2"  # BindComplete
        assert conn.read_msg()[0] == "G"  # CopyInResponse
        row = struct.pack("!h", 1) + struct.pack("!i", 4) + struct.pack("!i", 7)
        blob = (
            PGCOPY_SIGNATURE
            + struct.pack("!ii", 0, 0)  # flags, ext-len
            + row
            + b"\xff\xff"  # -1 trailer
            + b"junk"  # data after the EOF marker
        )
        conn.send("d", blob)
        conn.send("c")
        conn.sync()
        assert sqlstates(conn.drain_to_ready()) == ["22P04"]
    finally:
        conn.run_ok("drop table if exists smoke_copy_eofm")


def test_copy_text_eod_marker_mid_stream(conn):
    # TEXT COPY: "\." alone on a line is end-of-data; everything after it (even
    # in the same CopyData frame) is discarded. The streaming feeder's stateful
    # scanner handles a marker anywhere, not just a frame-trailing suffix.
    conn.run_ok("drop table if exists smoke_eod")
    assert "E" not in types(conn.run("create table smoke_eod(a text)"))
    try:
        conn.parse("", "copy smoke_eod from stdin (format text)")
        conn.bind("", "")
        conn.execute("")
        assert conn.read_msg()[0] == "1"
        assert conn.read_msg()[0] == "2"
        assert conn.read_msg()[0] == "G"
        conn.send("d", b"x\n\\.\ny\n")  # marker mid-frame; "y" must be dropped
        conn.send("c")
        conn.sync()
        m = conn.drain_to_ready()
        assert any(b"COPY 1" in t for t in tags(m)), (tags(m), errors(m))
        assert first_field(conn.run("select count(*) from smoke_eod")) == b"1"
        assert first_field(conn.run("select a from smoke_eod")) == b"x"
    finally:
        conn.run_ok("drop table if exists smoke_eod")


def test_copy_text_frame_after_eod_marker_is_dropped(conn):
    conn.run_ok("drop table if exists smoke_eod_after")
    conn.run_ok("create table smoke_eod_after(a int)")
    try:
        conn.send("Q", _cstr("copy smoke_eod_after from stdin"))
        assert conn.read_msg()[0] == "G"
        conn.send("d", b"1\n")
        conn.send("d", b"\\.\n")
        conn.send("d", b"not an int\n")
        conn.send("c")
        m = conn.drain_to_ready()
        assert tags(m) == [b"COPY 1\x00"], errors(m)
        m = conn.run("select string_agg(a::varchar, ',') from smoke_eod_after")
        assert first_field(m) == b"1", rows(m)
    finally:
        conn.run_ok("drop table if exists smoke_eod_after")


def _binary_ints(*values):
    return (
        PGCOPY_SIGNATURE
        + struct.pack("!ii", 0, 0)
        + b"".join(struct.pack("!hii", 1, 4, v) for v in values)
        + b"\xff\xff"
    )


_EOD_INPUTS = [("", b"1\n2\n\\.\n"), (" (format binary)", _binary_ints(1, 2))]


@pytest.mark.parametrize("options, data", _EOD_INPUTS, ids=["text", "binary"])
def test_copy_fail_after_eod_marker_fails_the_copy(conn, options, data):
    # After the end-of-data marker ("\." in text, the -1 trailer in binary) the
    # COPY still waits for CopyDone, so a CopyFail that follows fails it with
    # 57014 and loads nothing.
    conn.run_ok("drop table if exists smoke_eod_fail")
    conn.run_ok("create table smoke_eod_fail(a int)")
    try:
        conn.send("Q", _cstr(f"copy smoke_eod_fail from stdin{options}"))
        assert conn.read_msg()[0] == "G"
        conn.send("d", data)
        poller = WireConn()
        try:
            await_copied(poller, "smoke_eod_fail", 2)
        finally:
            poller.close()
        conn.send("f", _cstr("client gave up"))
        m = conn.drain_to_ready()
        assert sqlstates(m) == ["57014"], (tags(m), errors(m))
        assert tags(m) == []
        assert first_field(conn.run("select count(*) from smoke_eod_fail")) == b"0"
    finally:
        conn.run_ok("drop table if exists smoke_eod_fail")


@pytest.mark.parametrize("options, data", _EOD_INPUTS, ids=["text", "binary"])
def test_copy_disconnect_after_eod_marker_loads_nothing(conn, options, data):
    # A client that sends the end-of-data marker and disconnects before CopyDone
    # loads nothing.
    conn.run_ok("drop table if exists smoke_eod_eof")
    conn.run_ok("create table smoke_eod_eof(a int)")
    c = WireConn()
    try:
        c.send("Q", _cstr(f"copy smoke_eod_eof from stdin{options}"))
        assert c.read_msg()[0] == "G"
        c.send("d", data)
        await_copied(conn, "smoke_eod_eof", 2)
        c.sock.close()
        deadline = time.time() + 10
        while first_field(conn.run(
                "select count(*) from pg_stat_activity "
                "where query like 'copy smoke_eod_eof%'")) != b"0":
            assert time.time() < deadline, "COPY session survived disconnect"
            time.sleep(0.1)
        assert first_field(conn.run("select count(*) from smoke_eod_eof")) == b"0"
    finally:
        conn.run_ok("drop table if exists smoke_eod_eof")


def test_copy_text_eod_marker_split_across_frames(conn):
    # The "\.\n" marker is split across two CopyData frames ("\" ends the first,
    # ".\n" starts the second). The scanner must bridge the split and still treat
    # it as end-of-data, dropping the trailing row.
    conn.run_ok("drop table if exists smoke_eod2")
    assert "E" not in types(conn.run("create table smoke_eod2(a text)"))
    try:
        conn.parse("", "copy smoke_eod2 from stdin (format text)")
        conn.bind("", "")
        conn.execute("")
        assert conn.read_msg()[0] == "1"
        assert conn.read_msg()[0] == "2"
        assert conn.read_msg()[0] == "G"
        conn.send("d", b"a\n\\")  # line "a", then a dangling backslash
        conn.send("d", b".\nb\n")  # ".\n" completes "\.\n"; "b" is after the marker
        conn.send("c")
        conn.sync()
        m = conn.drain_to_ready()
        assert any(b"COPY 1" in t for t in tags(m)), (tags(m), errors(m))
        assert first_field(conn.run("select count(*) from smoke_eod2")) == b"1"
        assert first_field(conn.run("select a from smoke_eod2")) == b"a"
    finally:
        conn.run_ok("drop table if exists smoke_eod2")


def test_copy_large_copydata_frame_uncapped(conn):
    # A single CopyData frame larger than the old 64MB whole-frame cap: the
    # streaming feeder loads it (PG/pgwire-rs accept ~1-2GB per message). ~70MB
    # binary in one frame; the old path FATAL'd with "exceeds maximum size".
    conn.run_ok("drop table if exists smoke_big_copy")
    assert "E" not in types(conn.run("create table smoke_big_copy(a bigint)"))
    try:
        rows = 5_000_000  # 5M * 14 bytes ≈ 70MB > 64MB cap
        blob = (
            b"PGCOPY\n\xff\r\n\x00"
            + struct.pack("!ii", 0, 0)
            + b"".join(struct.pack("!hiq", 1, 8, i) for i in range(rows))
            + b"\xff\xff"
        )
        assert len(blob) > 64 * 1024 * 1024
        conn.parse("", "copy smoke_big_copy from stdin (format binary)")
        conn.bind("", "")
        conn.execute("")
        assert conn.read_msg()[0] == "1"
        assert conn.read_msg()[0] == "2"
        assert conn.read_msg()[0] == "G"
        conn.send("d", blob)  # one frame, > 64MB
        conn.send("c")
        conn.sync()
        m = conn.drain_to_ready()
        assert any(f"COPY {rows}".encode() in t for t in tags(m)), (tags(m), errors(m))
    finally:
        conn.run_ok("drop table if exists smoke_big_copy")


def copy_out_response(msgs):
    """CopyOutResponse ('H') decoded: (overall_format, [per-column format codes])."""
    for t, p in msgs:
        if t == "H":
            overall, ncols = struct.unpack("!bh", p[:3])
            codes = list(struct.unpack(f"!{ncols}h", p[3 : 3 + ncols * 2]))
            return overall, codes
    return None


def test_copy_csv_to_stdout_reports_column_count(conn):
    # PG's COPY ... TO STDOUT (text/csv) CopyOutResponse carries the real column
    # count with a per-column format code each. Regression: serenedb's
    # DuckDB-format path (csv/json/parquet/...) hardcoded column count 0.
    conn.run_ok("drop table if exists csv_natts")
    assert "E" not in types(conn.run("create table csv_natts(a int, b text, c int)"))
    try:
        conn.run_ok("insert into csv_natts values (1,'x',2)")
        conn.parse("", "copy csv_natts to stdout (format csv)")
        conn.bind("", "")
        conn.execute("")
        conn.sync()
        m = conn.drain_to_ready()
        assert "E" not in types(m), errors(m)
        overall, codes = copy_out_response(m)
        assert overall == 0, overall  # csv is a textual format
        assert len(codes) == 3, (overall, codes)  # one code per column, not zero
        assert all(c == 0 for c in codes), codes  # text -> per-column format 0
    finally:
        conn.run_ok("drop table if exists csv_natts")


def test_copy_to_stdout_error_emits_no_copydone(conn):
    # PG sends CopyDone only after a successful COPY TO STDOUT; an error mid-copy
    # yields ErrorResponse with NO CopyDone. Regression: serenedb's DuckDB-format
    # path emitted CopyDone unconditionally from the file-handle destructor, so a
    # failed COPY produced CopyOutResponse,[CopyData],CopyDone,ErrorResponse.
    conn.run_ok("drop table if exists copy_err")
    assert "E" not in types(conn.run("create table copy_err(i bigint)"))
    try:
        conn.run_ok("insert into copy_err select i from range(5000) g(i)")
        # Lazy CASE: the i=4000 row overflows the ::int cast at runtime, so the
        # COPY opens (CopyOutResponse) then fails partway -- the case where the
        # old destructor wrongly emitted CopyDone before the ErrorResponse.
        conn.parse("", "copy (select case when i = 4000 then (i*1000000)::int "
                        "else i::int end from copy_err) to stdout (format csv)")
        conn.bind("", "")
        conn.execute("")
        conn.sync()
        m = conn.drain_to_ready()
        assert "E" in types(m), types(m)      # the COPY failed
        assert "H" in types(m), types(m)      # ...after CopyOutResponse went out
        assert "c" not in types(m), types(m)  # and NO CopyDone preceded the error
    finally:
        conn.run_ok("drop table if exists copy_err")


def test_copy_text_escaping_to_stdout(conn):
    # PG text TO STDOUT: tab-separated, specials backslash-escaped, \N for NULL,
    # no header. Byte-exact against PostgreSQL's text format.
    conn.run_ok("drop table if exists smoke_text_esc")
    assert "E" not in types(conn.run("create table smoke_text_esc(i int, s text)"))
    try:
        conn.run_ok("insert into smoke_text_esc values (1, E'a\\tb\\nc\\\\d'), (2, NULL)")
        conn.parse("", "copy smoke_text_esc to stdout (format text)")
        conn.bind("", "")
        conn.execute("")
        conn.sync()
        m = conn.drain_to_ready()
        assert "E" not in types(m), errors(m)
        body = b"".join(p for t, p in m if t == "d")
        assert body == b"1\ta\\tb\\nc\\\\d\n2\t\\N\n", body
    finally:
        conn.run_ok("drop table if exists smoke_text_esc")


def test_copy_default_format_is_text(conn):
    # No FORMAT clause -> PG default is text (tab sep, \N for NULL, comma raw,
    # no header), NOT csv.
    conn.run_ok("drop table if exists smoke_text_def")
    assert "E" not in types(conn.run("create table smoke_text_def(i int, s text)"))
    try:
        conn.run_ok("insert into smoke_text_def values (1,'a,b'), (2, NULL)")
        conn.parse("", "copy smoke_text_def to stdout")
        conn.bind("", "")
        conn.execute("")
        conn.sync()
        m = conn.drain_to_ready()
        assert "E" not in types(m), errors(m)
        body = b"".join(p for t, p in m if t == "d")
        assert body == b"1\ta,b\n2\t\\N\n", body
    finally:
        conn.run_ok("drop table if exists smoke_text_def")


def test_copy_text_round_trip(conn):
    # text TO STDOUT -> text FROM STDIN preserves everything incl. NULL, empty
    # string, and a value with embedded tab/newline/backslash.
    conn.run_ok("drop table if exists smoke_text_src")
    conn.run_ok("drop table if exists smoke_text_dst")
    assert "E" not in types(conn.run("create table smoke_text_src(i int, s text)"))
    assert "E" not in types(conn.run("create table smoke_text_dst(i int, s text)"))
    try:
        conn.run_ok("insert into smoke_text_src values "
                 "(1,'plain'),(2,NULL),(3,E'a\\tb\\nc\\\\d'),(4,'')")
        conn.parse("", "copy smoke_text_src to stdout (format text)")
        conn.bind("", "")
        conn.execute("")
        conn.sync()
        m = conn.drain_to_ready()
        assert "E" not in types(m), errors(m)
        blob = b"".join(p for t, p in m if t == "d")

        conn.parse("", "copy smoke_text_dst from stdin (format text)")
        conn.bind("", "")
        conn.execute("")
        assert conn.read_msg()[0] == "1"
        assert conn.read_msg()[0] == "2"
        assert conn.read_msg()[0] == "G"
        conn.send("d", blob)
        conn.send("c")
        conn.sync()
        m = conn.drain_to_ready()
        assert any(b"COPY 4" in t for t in tags(m)), types(m)

        diff = conn.run(
            "select (select count(*) from (select * from smoke_text_src "
            "except select * from smoke_text_dst) a) + (select count(*) from "
            "(select * from smoke_text_dst except select * from smoke_text_src) b)")
        assert first_field(diff) == b"0", first_field(diff)
    finally:
        conn.run_ok("drop table if exists smoke_text_src")
        conn.run_ok("drop table if exists smoke_text_dst")


def test_copy_from_text_decode(conn):
    # text FROM STDIN decodes the full PG backslash-escape set, including octal
    # (\101) and hex (\x41), \N -> NULL, and unknown \q -> q.
    conn.run_ok("drop table if exists smoke_text_dec")
    assert "E" not in types(conn.run("create table smoke_text_dec(k text, v text)"))
    try:
        conn.parse("", "copy smoke_text_dec from stdin (format text)")
        conn.bind("", "")
        conn.execute("")
        assert conn.read_msg()[0] == "1"
        assert conn.read_msg()[0] == "2"
        assert conn.read_msg()[0] == "G"
        payload = (b"tab\t\\t\n" b"back\t\\\\\n" b"oct\t\\101\n"
                   b"hex\t\\x41\n" b"nul\t\\N\n" b"unk\t\\q\n")
        conn.send("d", payload)
        conn.send("c")
        conn.sync()
        m = conn.drain_to_ready()
        assert any(b"COPY 6" in t for t in tags(m)), types(m)
        q = lambda k: all_fields(conn.run(
            f"select v from smoke_text_dec where k='{k}'"))
        assert all_fields(conn.run(
            "select ascii(v) from smoke_text_dec where k='tab'")) == [b"9"]
        assert q("back") == [b"\\"]
        assert q("oct") == [b"A"]
        assert q("hex") == [b"A"]
        assert q("unk") == [b"q"]
        assert q("nul") == [None]
    finally:
        conn.run_ok("drop table if exists smoke_text_dec")


def test_simple_protocol_empty_multi_and_copy(conn):
    conn.send("Q", _cstr(""))
    assert types(conn.drain_to_ready()) == ["I", "Z"]

    conn.send("Q", _cstr("select 1; select 2"))
    m = conn.drain_to_ready()
    assert types(m).count("C") == 2 and "E" not in types(m)

    conn.send("Q", _cstr("drop table if exists smoke_copy_simple"))
    conn.drain_to_ready()
    conn.send("Q", _cstr("create table smoke_copy_simple(a int, b text)"))
    assert "E" not in types(conn.drain_to_ready())
    try:
        conn.send("Q", _cstr("copy smoke_copy_simple from stdin"))
        assert conn.read_msg()[0] == "G"
        conn.send("d", b"3\tthree\n")
        conn.send("c")
        m = conn.drain_to_ready()
        assert any(b"COPY 1" in t for t in tags(m)), types(m)
    finally:
        conn.send("Q", _cstr("drop table smoke_copy_simple"))
        conn.drain_to_ready()


def test_back_to_back_simple_queries(conn):
    """Cheap canary for wire-framing races (RowDescription corruption class):
    rapid sequential simple queries on one connection must stay in sync."""
    for i in range(200):
        conn.send("Q", _cstr(f"select {i}"))
        m = conn.drain_to_ready()
        assert "E" not in types(m)
        assert rows(m)[0].endswith(str(i).encode())


# --- PostgreSQL transaction-control parity over the wire protocol ----------
# PG18 ground truth captured in /tmp/pg_parity.json: ReadyForQuery status
# bytes ('I'/'T'/'E'), error sqlstates, and committed-row visibility. The key
# behaviors pinned here:
#   * An extended-protocol batch terminated by ONE Sync is an implicit
#     transaction: any error in the batch rolls back the whole batch.
#   * A bare Sync with no commands stays idle ('I'); a Sync inside an explicit
#     BEGIN keeps the transaction open ('T').
#   * Inside an explicit transaction, an error moves the status to aborted
#     ('E') and the next statement is rejected with 25P02 until ROLLBACK.
# An out-of-range/invalid int4 text value reports 22P02 (invalid_text_repr).


def _fresh_pt(conn):
    """Drop+create the single-int4-column parity table `pt`, empty."""
    conn.send("Q", _cstr("DROP TABLE IF EXISTS pt"))
    conn.drain_to_ready()
    assert "E" not in types(conn.run("CREATE TABLE pt(id int4)"))


def _pt_count(conn):
    m = conn.run("SELECT count(*) FROM pt")
    assert "E" not in types(m), errors(m)
    return int(first_field(m))


def _insert_batch(conn, params, sync=True):
    """Parse INSERT INTO pt VALUES ($1::int4) once, then Bind+Execute it for
    each param (text format) before a single optional Sync -- one implicit
    transaction, mirroring PG's extended-protocol batch semantics."""
    conn.parse("", "INSERT INTO pt VALUES ($1)", oids=(23,))
    for p in params:
        conn.bind("", "", params=(p,))
        conn.execute("")
    if sync:
        conn.sync()


def test_txn_multi_rollback(conn):
    # Three inserts before one Sync; the 3rd value is an invalid int4 -> the
    # whole implicit batch rolls back. Status returns to idle, 0 rows survive.
    _fresh_pt(conn)
    _insert_batch(conn, (b"1", b"2", b"x"))
    m = conn.drain_to_ready()
    assert statuses(m) == ["I"]
    assert sqlstates(m) == ["22P02"]
    assert _pt_count(conn) == 0


def test_txn_multi_commit(conn):
    # Two valid inserts before one Sync both commit.
    _fresh_pt(conn)
    _insert_batch(conn, (b"1", b"2"))
    m = conn.drain_to_ready()
    assert statuses(m) == ["I"]
    assert sqlstates(m) == []
    assert _pt_count(conn) == 2


def test_txn_single_fail(conn):
    # A single failing insert leaves no rows; status idle.
    _fresh_pt(conn)
    _insert_batch(conn, (b"x",))
    m = conn.drain_to_ready()
    assert statuses(m) == ["I"]
    assert sqlstates(m) == ["22P02"]
    assert _pt_count(conn) == 0


def test_txn_single_ok(conn):
    # A single valid insert commits one row.
    _fresh_pt(conn)
    _insert_batch(conn, (b"1",))
    m = conn.drain_to_ready()
    assert statuses(m) == ["I"]
    assert sqlstates(m) == []
    assert _pt_count(conn) == 1


def test_txn_empty_sync(conn):
    # A bare Sync with no commands reports idle, no error.
    _fresh_pt(conn)
    conn.sync()
    m = conn.drain_to_ready()
    assert statuses(m) == ["I"]
    assert sqlstates(m) == []


def test_txn_begin_then_sync(conn):
    # BEGIN opens an explicit transaction ('T'); a following bare Sync must
    # NOT close it -- status stays 'T'.
    _fresh_pt(conn)
    assert statuses(conn.run("BEGIN")) == ["T"]
    conn.sync()
    assert statuses(conn.drain_to_ready()) == ["T"]
    conn.send("Q", _cstr("ROLLBACK"))
    conn.drain_to_ready()


def test_txn_begin_behind_a_statement_of_the_same_query(conn):
    # BEGIN makes the implicit block of a query string a regular transaction
    # with the modes it names, without a warning.
    def simple(sql):
        conn.send("Q", _cstr(sql))
        return conn.drain_to_ready()

    _fresh_pt(conn)
    m = simple("SELECT 1; BEGIN READ ONLY; INSERT INTO pt VALUES (1); COMMIT")
    assert sqlstates(m) == ["25006"], errors(m)
    assert notices(m) == []
    assert statuses(m) == ["E"]
    simple("ROLLBACK")
    assert _pt_count(conn) == 0

    m = simple("SET application_name = 'x'; BEGIN ISOLATION LEVEL READ COMMITTED; "
               "SHOW transaction_isolation; COMMIT")
    assert errors(m) == [] and notices(m) == []
    assert statuses(m) == ["I"]
    assert first_field(m) == b"read committed"


def test_txn_begin_first_no_spurious_notice(conn):
    # A batch whose FIRST command is BEGIN must reach the transaction operator
    # directly (not be wrapped in our implicit block): a wrapped BEGIN would
    # SetAutoCommit(false) first, then warn "transaction within a transaction"
    # -> a NoticeResponse PG never sends. Parse/Bind/Execute BEGIN, then an
    # INSERT, then Sync: NO 'N' message for the BEGIN, status 'T'.
    _fresh_pt(conn)
    conn.parse("", "BEGIN")
    conn.bind("", "")
    conn.execute("")
    conn.parse("ins", "INSERT INTO pt VALUES ($1)", oids=(23,))
    conn.bind("", "ins", params=(b"1",))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert "E" not in types(m), errors(m)
    assert notices(m) == [], notices(m)
    assert statuses(m) == ["T"], statuses(m)
    conn.send("Q", _cstr("ROLLBACK"))
    conn.drain_to_ready()


def test_txn_explicit_spans_sync(conn):
    # An explicit BEGIN spans an extended batch + Sync: the insert is visible
    # inside the still-open transaction (status 'T' at the batch Sync), then
    # ROLLBACK discards it -> 0 rows after.
    _fresh_pt(conn)
    assert statuses(conn.run("BEGIN")) == ["T"]
    _insert_batch(conn, (b"1",))
    m = conn.drain_to_ready()
    assert statuses(m) == ["T"]
    assert sqlstates(m) == []
    assert _pt_count(conn) == 1  # visible within the open transaction
    assert statuses(conn.run("ROLLBACK")) == ["I"]
    assert _pt_count(conn) == 0


def test_txn_error_in_explicit(conn):
    # An error inside an explicit transaction aborts it: the failing batch's
    # Sync reports 'E' with 22P02, and the next statement is rejected with
    # 25P02 (in_failed_sql_transaction) until ROLLBACK clears the abort.
    _fresh_pt(conn)
    assert statuses(conn.run("BEGIN")) == ["T"]
    _insert_batch(conn, (b"x",))
    m = conn.drain_to_ready()
    assert statuses(m) == ["E"]
    assert sqlstates(m) == ["22P02"]
    _insert_batch(conn, (b"1",))
    m = conn.drain_to_ready()
    assert statuses(m) == ["E"]
    assert sqlstates(m) == ["25P02"]
    assert statuses(conn.run("ROLLBACK")) == ["I"]
    assert _pt_count(conn) == 0


def _abort_block_by_missing_statement(conn):
    conn.bind("missing_portal", "no_such_statement")
    conn.sync()
    m = conn.drain_to_ready()
    assert sqlstates(m) == ["26000"]
    assert statuses(m) == ["E"]


def test_suspended_portal_in_aborted_block_is_25p02(conn):
    # In an aborted block every Execute but COMMIT/ROLLBACK fails with 25P02,
    # also of a portal suspended before the error: it may not resume.
    assert statuses(conn.run("BEGIN")) == ["T"]
    conn.parse("aborted_s1", "SELECT i FROM generate_series(0, 5) AS t(i)")
    conn.bind("aborted_p1", "aborted_s1")
    conn.execute("aborted_p1", 2)
    conn.sync()
    m = conn.drain_to_ready()
    assert sqlstates(m) == []
    assert "s" in types(m)
    assert len(rows(m)) == 2
    _abort_block_by_missing_statement(conn)
    conn.execute("aborted_p1")
    conn.sync()
    m = conn.drain_to_ready()
    assert sqlstates(m) == ["25P02"]
    assert rows(m) == []
    assert statuses(m) == ["E"]
    conn.parse("aborted_rollback", "ROLLBACK")
    conn.bind("aborted_p3", "aborted_rollback")
    conn.execute("aborted_p3")
    conn.sync()
    m = conn.drain_to_ready()
    assert sqlstates(m) == []
    assert statuses(m) == ["I"]
    assert tags(m) == [b"ROLLBACK\x00"]


@pytest.mark.parametrize(
    "query, sqlstate",
    [
        ("SELECT 42", "25P02"),
        ("COPY aborted_t TO STDOUT", "25P02"),
        ("TRUNCATE aborted_t, aborted_t2", "25P02"),
        ("COMMIT", "25P02"),
        ("ROLLBACK", "25P02"),
        ("", None),
    ],
)
def test_portal_bound_before_abort(conn, query, sqlstate):
    # A portal bound before the block aborted may not start either, whatever it
    # holds, unless it is the empty query.
    conn.run_ok("drop table if exists aborted_t")
    conn.run_ok("drop table if exists aborted_t2")
    conn.run_ok("create table aborted_t(a int)")
    conn.run_ok("create table aborted_t2(a int)")
    try:
        assert statuses(conn.run("BEGIN")) == ["T"]
        conn.parse("aborted_s2", query)
        conn.bind("aborted_p2", "aborted_s2")
        conn.sync()
        assert sqlstates(conn.drain_to_ready()) == []
        _abort_block_by_missing_statement(conn)
        conn.execute("aborted_p2")
        conn.sync()
        m = conn.drain_to_ready()
        assert sqlstates(m) == ([sqlstate] if sqlstate else []), errors(m)
        assert rows(m) == []
        assert tags(m) == []
        assert ("I" in types(m)) == (query == "")
        assert statuses(m) == ["E"]
    finally:
        conn.run("ROLLBACK")
        conn.run_ok("drop table if exists aborted_t")
        conn.run_ok("drop table if exists aborted_t2")


@pytest.mark.parametrize("query", ["COMMIT", "ROLLBACK"])
def test_portal_bound_after_abort_ends_the_block(conn, query):
    assert statuses(conn.run("BEGIN")) == ["T"]
    _abort_block_by_missing_statement(conn)
    conn.parse("aborted_end", query)
    conn.bind("aborted_pe", "aborted_end")
    conn.sync()
    assert sqlstates(conn.drain_to_ready()) == []
    _abort_block_by_missing_statement(conn)
    conn.execute("aborted_pe")
    conn.sync()
    m = conn.drain_to_ready()
    assert sqlstates(m) == [], errors(m)
    assert tags(m) == [b"ROLLBACK\x00"]
    assert statuses(m) == ["I"]


def test_finished_portal_in_aborted_block_is_25p02(conn):
    conn.run_ok("drop table if exists aborted_t")
    conn.run_ok("create table aborted_t(a int)")
    try:
        assert statuses(conn.run("BEGIN")) == ["T"]
        conn.parse("aborted_ins", "INSERT INTO aborted_t VALUES (1)")
        conn.bind("aborted_pi", "aborted_ins")
        conn.execute("aborted_pi")
        conn.sync()
        m = conn.drain_to_ready()
        assert tags(m) == [b"INSERT 0 1\x00"], errors(m)
        _abort_block_by_missing_statement(conn)
        conn.execute("aborted_pi")
        conn.sync()
        m = conn.drain_to_ready()
        assert sqlstates(m) == ["25P02"]
        assert statuses(m) == ["E"]
    finally:
        conn.run("ROLLBACK")
        conn.run_ok("drop table if exists aborted_t")


def test_suspended_portal_after_query_error_is_25p02(conn):
    try:
        assert statuses(conn.run("BEGIN")) == ["T"]
        conn.parse("aborted_s4", "SELECT i FROM generate_series(0, 5) AS t(i)")
        conn.bind("aborted_p4", "aborted_s4")
        conn.execute("aborted_p4", 2)
        conn.sync()
        m = conn.drain_to_ready()
        assert len(rows(m)) == 2 and "s" in types(m), errors(m)
        m = conn.run("SELECT 'x'::int")
        assert sqlstates(m) == ["22P02"]
        assert statuses(m) == ["E"]
        conn.execute("aborted_p4")
        conn.sync()
        m = conn.drain_to_ready()
        assert sqlstates(m) == ["25P02"]
        assert rows(m) == []
        assert statuses(m) == ["E"]
    finally:
        conn.run("ROLLBACK")


@pytest.mark.parametrize(
    "query, sqlstate",
    [
        ("SELECT 42", "25P02"),
        ("", "25P02"),
        ("COMMIT", None),
        ("ROLLBACK", None),
    ],
)
def test_bind_in_aborted_block(conn, query, sqlstate):
    try:
        assert statuses(conn.run("BEGIN")) == ["T"]
        conn.parse("aborted_s5", query)
        conn.sync()
        assert sqlstates(conn.drain_to_ready()) == []
        _abort_block_by_missing_statement(conn)
        conn.bind("aborted_p5", "aborted_s5")
        conn.sync()
        m = conn.drain_to_ready()
        assert sqlstates(m) == ([sqlstate] if sqlstate else []), errors(m)
        assert ("2" in types(m)) == (sqlstate is None)
        assert statuses(m) == ["E"]
    finally:
        conn.run("ROLLBACK")


def test_bind_result_format_count_mismatch(conn):
    # N>1 result format codes that don't match the column count -> 08P01 before
    # BindComplete (mirrors PG PortalSetResultFormat).
    conn.parse("", "SELECT 1, 2, 3")
    conn.send(
        "B",
        b"\0\0"
        + struct.pack("!H", 0)
        + struct.pack("!H", 0)
        + struct.pack("!H", 2)
        + struct.pack("!HH", 1, 1),
    )
    conn.sync()
    m = conn.drain_to_ready()
    assert sqlstates(m) == ["08P01"], (statuses(m), sqlstates(m))
    assert "2" not in statuses(m)  # no BindComplete


def test_describe_trailing_bytes_rejected(conn):
    # Trailing bytes after the Describe name's NUL -> 08P01 (PG pq_getmsgend).
    conn.parse("", "SELECT 1")
    conn.send("D", b"S\0junk")
    conn.sync()
    m = conn.drain_to_ready()
    assert sqlstates(m) == ["08P01"], (statuses(m), sqlstates(m))


@pytest.fixture(scope="module")
def startup_database():
    name = "drv_startup_explicit_database"
    admin = WireConn()
    try:
        admin.run_ok(f"CREATE DATABASE {name}")
        try:
            yield name
        finally:
            admin.run_ok(f"DROP DATABASE {name}")
    finally:
        admin.close()


@pytest.mark.parametrize("database", [None, "", "explicit"])
@pytest.mark.parametrize("extra_count", range(9))
def test_startup_database_selection(startup_database, database, extra_count):
    kw = conn_kwargs()
    extra = [
        ("application_name", "startup_database_selection"),
        ("client_encoding", "UTF8"),
        ("DateStyle", "ISO, MDY"),
        ("TimeZone", "UTC"),
        ("extra_float_digits", "3"),
        ("search_path", "public"),
        ("options", ""),
        ("replication", "false"),
    ]
    sock = socket.create_connection((kw["host"], kw["port"]), timeout=5)
    try:

        def recv_exact(n: int) -> bytes:
            buf = b""
            while len(buf) < n:
                chunk = sock.recv(n - len(buf))
                if not chunk:
                    raise EOFError("connection closed")
                buf += chunk
            return buf

        params = _cstr("user") + _cstr(kw["user"])
        if database is not None:
            params += _cstr("database") + _cstr(startup_database if database else "")
        for key, value in extra[:extra_count]:
            params += _cstr(key) + _cstr(value)
        params += b"\0"
        sock.sendall(struct.pack("!II", len(params) + 8, 196608) + params)
        seen = []
        while True:
            t = recv_exact(1).decode()
            (ln,) = struct.unpack("!I", recv_exact(4))
            body = recv_exact(ln - 4)
            seen.append(t)
            assert t != "E", errors([(t, body)])
            if t in ("Z", "E"):
                break
        assert "Z" in seen and "E" not in seen, seen
        query = _cstr("SELECT current_database(), current_user")
        sock.sendall(b"Q" + struct.pack("!I", len(query) + 4) + query)
        result = []
        while True:
            t = recv_exact(1).decode()
            (ln,) = struct.unpack("!I", recv_exact(4))
            body = recv_exact(ln - 4)
            assert t != "E", errors([(t, body)])
            if t == "D":
                result.append(_data_row(body))
            if t == "Z":
                break
        expected = startup_database if database else kw["user"]
        assert result == [[expected.encode(), kw["user"].encode()]]
    finally:
        sock.close()


def test_copy_in_stray_message_aborts_and_resyncs(conn):
    # An out-of-band message mid COPY FROM STDIN ends the COPY with 08P01; the
    # message body is consumed so the stream stays framed -- the connection
    # recovers (ReadyForQuery) and the next query works (no desync/hang).
    conn.run_ok("drop table if exists smoke_copy_stray")
    assert "E" not in types(conn.run("create table smoke_copy_stray(x int)"))
    try:
        conn.send("Q", _cstr("COPY smoke_copy_stray FROM STDIN"))
        assert conn.read_msg()[0] == "G"  # CopyInResponse
        conn.send("d", b"1\n")  # CopyData
        conn.send("Q", _cstr("SELECT 1"))  # illegal mid-copy
        m = conn.drain_to_ready()
        assert sqlstates(m) == ["08P01"], (types(m), sqlstates(m))
        # Stream re-synced: a fresh query on the same connection works.
        assert rows(conn.run("SELECT 42"))[0].endswith(b"42")
    finally:
        conn.run_ok("drop table if exists smoke_copy_stray")


def test_notice_precedes_command_complete(conn):
    # PG emits a command's NoticeResponse BEFORE its CommandComplete; ROLLBACK
    # with no active transaction warns 25P01. Verified ['N','C','Z'] vs PG.
    conn.send("Q", _cstr("ROLLBACK"))
    m = conn.drain_to_ready()
    t = types(m)
    assert "N" in t and "C" in t and t.index("N") < t.index("C"), t


def test_copy_binary_rejects_format_options(conn):
    # serenedb's PGCOPY binary format honors no formatting option; PG rejects each
    # in BINARY mode. serenedb errors (no CopyOutResponse) before any data flows.
    conn.run_ok("drop table if exists smoke_copy_binopt")
    assert "E" not in types(conn.run("create table smoke_copy_binopt(x int)"))
    try:
        for opt, sqlstate in (("delimiter ','", "42601"), ("header", "0A000"),
                              ("null 'x'", "42601"), ("quote '\"'", "0A000")):
            conn.send("Q", _cstr(f"COPY smoke_copy_binopt TO STDOUT (FORMAT binary, {opt})"))
            m = conn.drain_to_ready()
            assert "H" not in types(m), (opt, types(m))  # no CopyOutResponse
            assert sqlstates(m) == [sqlstate], (opt, sqlstates(m))
    finally:
        conn.run_ok("drop table if exists smoke_copy_binopt")


def test_copy_text_rejects_unknown_option(conn):
    # An unrecognized COPY option is a hard error (PG "option not recognized",
    # ERRCODE_SYNTAX_ERROR 42601), not silently ignored.
    conn.run_ok("drop table if exists smoke_copy_txtopt")
    assert "E" not in types(conn.run("create table smoke_copy_txtopt(x int)"))
    try:
        conn.send("Q", _cstr("COPY smoke_copy_txtopt TO STDOUT (FORMAT text, bogus_opt true)"))
        m = conn.drain_to_ready()
        assert sqlstates(m) == ["42601"], (types(m), sqlstates(m))
    finally:
        conn.run_ok("drop table if exists smoke_copy_txtopt")


@pytest.mark.parametrize("option,delimiter", [
    ("left('|' || current_query(), 1)", "|"),
    ("left(json_serialize_plan('PIVOT copy_pivoted ON q USING sum(a)')::text, 1)", "{"),
])
def test_copy_option_that_names_or_plans_a_query(conn, option, delimiter):
    _pivot_setup(conn, "copy_pivoted")
    line = f"Q4{delimiter}40\n".encode()
    conn.send("Q", _cstr(f"COPY copy_pivoted FROM STDIN (DELIMITER ({option}))"))
    assert conn.read_msg()[0] == "G"
    conn.send("d", line)
    conn.send("c")
    m = conn.drain_to_ready()
    assert tags(m) == [b"COPY 1\x00"], errors(m)
    conn.send("Q", _cstr("COPY (SELECT * FROM copy_pivoted WHERE q = 'Q4') TO STDOUT "
                         f"(DELIMITER ({option}))"))
    m = conn.drain_to_ready()
    assert [p for t, p in m if t == "d"] == [line], errors(m)
    conn.run_ok("DROP TABLE copy_pivoted")


@pytest.mark.parametrize("options", ["", " (FORMAT csv)", " (FORMAT binary)", " (FORMAT json)"])
def test_copied_query_runs_with_the_text_of_its_copy(conn, options):
    copy = ("COPY (SELECT current_query(), query FROM pg_stat_activity "
            f"WHERE pid = pg_backend_pid()) TO STDOUT{options}")
    conn.send("Q", _cstr(copy))
    for m in (conn.drain_to_ready(), conn.run(copy)):
        data = b"".join(p for t, p in m if t == "d")
        assert data.count(copy.encode()) == 2, (data, errors(m))


def test_application_name_ascii_sanitized():
    # PG pg_clean_ascii escapes control/non-ASCII bytes in application_name to
    # \xHH before reporting it (and storing it). Verified vs PostgreSQL.
    m = _startup_collect({"application_name": "ab\x01cd\x7f"})
    assert "Z" in types(m), types(m)
    assert dict(param_status(m)).get("application_name") == "ab\\x01cd\\x7f", param_status(m)


def _pivot_setup(conn, table):
    for sql in (
        f"DROP TABLE IF EXISTS {table}",
        f"CREATE TABLE {table} (q VARCHAR, a INT)",
        f"INSERT INTO {table} VALUES ('Q1', 10), ('Q2', 20), ('Q1', 5), ('Q3', 30)",
    ):
        msgs = conn.run(sql)
        assert not errors(msgs), (sql, errors(msgs))


def _assert_pivot_result(msgs):
    assert not errors(msgs), errors(msgs)
    names = [c[0] for c in (row_description(msgs) or [])]
    # PIVOT column names come from the data values, not from written
    # identifiers, so they keep the value's case (unlike unquoted aliases,
    # which PG-lowercase) -- and case-distinct values must stay distinct.
    assert names == ["Q1", "Q2", "Q3"], names
    vals = [f.decode() for f in all_fields(msgs)]
    assert vals == ["15", "20", "30"], vals
    assert tags(msgs) == [b"SELECT 1\x00"], tags(msgs)


def test_pivot_simple_protocol(conn):
    _pivot_setup(conn, "pivot_raw_simple")
    conn.send("Q", _cstr("PIVOT pivot_raw_simple ON q USING sum(a)"))
    _assert_pivot_result(conn.drain_to_ready())


def test_pivot_extended_protocol(conn):
    _pivot_setup(conn, "pivot_raw_ext")
    conn.parse("", "PIVOT pivot_raw_ext ON q USING sum(a)")
    conn.bind("", "")
    conn.describe("P", "")
    conn.execute("")
    conn.sync()
    _assert_pivot_result(conn.drain_to_ready())


def _run_pivot(conn, query, describe="P", params=()):
    conn.parse("", query)
    if describe == "S":
        conn.describe("S", "")
    conn.bind("", "", params=params)
    if describe == "P":
        conn.describe("P", "")
    conn.execute("")
    conn.sync()
    msgs = conn.drain_to_ready()
    assert not errors(msgs), (query, errors(msgs))
    return [c[0] for c in row_description(msgs)], [f.decode() for f in all_fields(msgs)]


@pytest.mark.parametrize("describe", ["P", "S"])
def test_pivot_takes_columns_and_rows_from_one_read(conn, describe):
    conn.run_ok("DROP TABLE IF EXISTS pivot_once")
    conn.run_ok("CREATE TABLE pivot_once AS SELECT i AS k FROM range(1000) r(i)")
    conn.run_ok("DROP SEQUENCE IF EXISTS pivot_once_reads")
    conn.run_ok("CREATE SEQUENCE pivot_once_reads")
    for _ in range(3):
        names, values = _run_pivot(
            conn, "PIVOT pivot_once TABLESAMPLE 3 ROWS ON k USING count(*)", describe)
        assert len(names) == 3 and values == ["1", "1", "1"], (names, values)
    drawn = "(SELECT nextval('pivot_once_reads') AS k FROM range(3))"
    assert _run_pivot(conn, f"PIVOT {drawn} ON k USING count(*)", describe) == (
        ["1", "2", "3"], ["1", "1", "1"])
    assert _run_pivot(conn, f"SELECT p.*, $1::int AS x FROM (PIVOT {drawn} ON k USING count(*)) p",
                      describe, params=(b"7",)) == (["4", "5", "6", "x"], ["1", "1", "1", "7"])
    assert first_field(conn.run_ok("SELECT currval('pivot_once_reads')")) == b"6"
    conn.run_ok("DROP SEQUENCE pivot_once_reads")
    conn.run_ok("DROP TABLE pivot_once")


def test_pivot_reads_again_when_something_ran_in_between(conn):
    _pivot_setup(conn, "pivot_between")
    conn.run_ok("BEGIN")
    conn.parse("pivot_between_s", "PIVOT pivot_between ON q USING sum(a)")
    conn.sync()
    assert not errors(conn.drain_to_ready())
    conn.run_ok("INSERT INTO pivot_between VALUES ('Q4', 40)")
    conn.bind("", "pivot_between_s")
    conn.describe("P", "")
    conn.execute("")
    conn.sync()
    msgs = conn.drain_to_ready()
    assert not errors(msgs), errors(msgs)
    assert [c[0] for c in row_description(msgs)] == ["Q1", "Q2", "Q3", "Q4"]
    assert [f.decode() for f in all_fields(msgs)] == ["15", "20", "30", "40"]
    conn.run_ok("ROLLBACK")
    conn.run_ok("DROP TABLE pivot_between")


@pytest.mark.parametrize("values", ["", " IN (SELECT DISTINCT q FROM pivot_beside ORDER BY q)"])
def test_pivot_beside_a_function_whose_columns_need_a_value(conn, values):
    _pivot_setup(conn, "pivot_beside")
    query = f"SELECT * FROM (PIVOT pivot_beside ON q{values} USING sum(a)), range($1::int)"
    assert _run_pivot(conn, query, params=(b"1",)) == (
        ["Q1", "Q2", "Q3", "range"], ["15", "20", "30", "0"])
    conn.run_ok("DROP TABLE pivot_beside")


def test_search_index_whose_dictionary_plans_a_pivot(conn):
    _pivot_setup(conn, "plans_pivoted")
    pivot = "PIVOT plans_pivoted ON q USING sum(a)"
    try:
        for sql in (
            "CREATE TEXT SEARCH DICTIONARY plans AS (lambda x: json_serialize_plan(x)::text)",
            "CREATE TABLE plans_docs (id INT PRIMARY KEY, body TEXT)",
            "CREATE INDEX plans_idx ON plans_docs USING inverted (id, body plans)",
            f"INSERT INTO plans_docs VALUES (1, 'SELECT 1'), (2, '{pivot}')",
        ):
            conn.run_ok(sql)
        m = conn.run_ok(f"SELECT id FROM plans_idx WHERE body @@ ts_tokenize('{pivot}')")
        assert all_fields(m) == [b"2"], errors(m)
    finally:
        conn.run("DROP TABLE IF EXISTS plans_docs, plans_pivoted")
        conn.run("DROP TEXT SEARCH DICTIONARY IF EXISTS plans")


@pytest.mark.parametrize("ended_by", ["cancel", "time limit"])
@pytest.mark.parametrize("steps, slow_read, before", [
    (("describe statement",), 2, []),
    (("describe",), 2, ["2"]),
    (("execute",), 2, ["2"]),
    (("describe", "execute"), 2, ["2"]),
    (("describe", "execute"), 3, ["2", "T"]),
])
def test_what_a_pivot_reads_while_it_is_planned_can_be_ended(conn, steps, slow_read, before, ended_by):
    reads = "SELECT coalesce(last_value, 0) FROM pg_sequences WHERE sequencename = 'pivot_reads'"
    other = WireConn()
    try:
        conn.run_ok("DROP SEQUENCE IF EXISTS pivot_reads")
        conn.run_ok("CREATE SEQUENCE pivot_reads")
        if ended_by == "time limit":
            conn.run_ok("SET statement_timeout = '1s'")
        conn.parse("", "SELECT * FROM (PIVOT (SELECT pg_sleep(CASE WHEN nextval('pivot_reads') "
                       f">= {slow_read} THEN 60 END) IS NULL AS q) ON q USING count(*)), range($1::int)")
        conn.sync()
        assert types(conn.drain_to_ready()) == ["1", "Z"]
        if steps == ("describe statement",):
            conn.describe("S", "")
        else:
            conn.bind("", "", params=(b"1",))
        if "describe" in steps:
            conn.describe("P", "")
        if "execute" in steps:
            conn.execute("")
        conn.sync()
        if ended_by == "cancel":
            deadline = time.monotonic() + 30
            while int(first_field(other.run_ok(reads))) < slow_read:
                assert time.monotonic() < deadline, "the values were never read again"
                time.sleep(0.05)
            conn.cancel()
        msgs = conn.drain_to_ready()
        assert types(msgs) == [*before, "E", "Z"] and sqlstates(msgs) == ["57014"], errors(msgs)
        assert int(first_field(other.run_ok(reads))) == slow_read
    finally:
        other.run("DROP SEQUENCE IF EXISTS pivot_reads")
        other.close()


def test_the_time_limit_of_a_describe_ends_with_it(conn):
    try:
        assert statuses(_simple(conn, "BEGIN")) == ["T"]
        _suspend(conn, "sp_kept", "SELECT * FROM range(5000)")
        assert not errors(_simple(conn, "SET LOCAL statement_timeout = '1s'"))
        conn.parse("", "SELECT * FROM range($1::int)")
        conn.bind("", "", params=(b"3",))
        conn.describe("P", "")
        conn.sync()
        m = conn.drain_to_ready()
        assert types(m) == ["1", "2", "T", "Z"], errors(m)
        time.sleep(1.2)
        m = _page(conn, "sp_kept", 2)
        assert types(m) == ["D", "D", "s", "Z"], errors(m)
    finally:
        conn.run("ROLLBACK")


# ---------------------------------------------------------------------------
# DDL under the extended protocol.
#
# The catalog is transactional: uncommitted DDL is visible only to its own
# transaction and rolls back with it. The extended protocol's statement
# boundaries are not the simple protocol's -- every command sent before a Sync
# shares one implicit transaction, a portal can outlive the Execute that
# suspended it, and a prepared statement can be re-bound after DDL has changed
# what it was planned against. sqllogictest sends one statement per query and
# cannot reach any of those, so they are pinned here.


def _exists(conn, relname):
    m = conn.run(f"SELECT count(*) FROM pg_class WHERE relname = '{relname}'")
    assert not errors(m), errors(m)
    return int(first_field(m))


def _drop(conn, *relnames):
    for r in relnames:
        conn.send("Q", _cstr(f"DROP TABLE IF EXISTS {r}"))
        msgs = conn.drain_to_ready()
        assert not errors(msgs), (r, errors(msgs))


def test_ddl_implicit_block_commits(conn):
    # CREATE + INSERT + SELECT in one pre-Sync group: the Parse of each later
    # command has to bind against the transaction's own uncommitted catalog,
    # and the whole group commits at Sync.
    _drop(conn, "ddl_ib")
    conn.parse("", "CREATE TABLE ddl_ib(id int4)")
    conn.bind("", "")
    conn.execute("")
    conn.parse("ins", "INSERT INTO ddl_ib VALUES ($1)", oids=(23,))
    conn.bind("", "ins", params=(b"7",))
    conn.execute("")
    conn.parse("sel", "SELECT id FROM ddl_ib")
    conn.bind("selp", "sel")
    conn.execute("selp")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert statuses(m) == ["I"], statuses(m)
    assert [first_field([r]) for r in [("D", rows(m)[0])]] == [b"7"]
    assert _exists(conn, "ddl_ib") == 1
    _drop(conn, "ddl_ib")


def test_ddl_implicit_block_rolls_back_on_error(conn):
    # An error anywhere in the pre-Sync group rolls the whole group back --
    # including its DDL. The table must not survive, in the catalog or as a
    # phantom pg_class row.
    _drop(conn, "ddl_ibr")
    conn.parse("", "CREATE TABLE ddl_ibr(id int4)")
    conn.bind("", "")
    conn.execute("")
    conn.parse("ins", "INSERT INTO ddl_ibr VALUES ($1)", oids=(23,))
    conn.bind("", "ins", params=(b"x",))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert sqlstates(m) == ["22P02"], sqlstates(m)
    assert statuses(m) == ["I"], statuses(m)
    assert _exists(conn, "ddl_ibr") == 0
    m = conn.run("SELECT count(*) FROM ddl_ibr")
    assert sqlstates(m) == ["42P01"], sqlstates(m)


def test_dml_then_ddl_one_implicit_block(conn):
    # DML followed by unrelated DDL in one implicit transaction. The DDL is the
    # last statement, so no later statement re-acquires the catalog snapshot the
    # commit-time flush reads -- the shape that aborted the server before the
    # pin was replaced rather than released at statement end.
    _drop(conn, "ddl_dd", "ddl_dd_unrelated")
    assert not errors(conn.run("CREATE TABLE ddl_dd(id int4)"))
    conn.parse("ins", "INSERT INTO ddl_dd VALUES ($1)", oids=(23,))
    conn.bind("", "ins", params=(b"1",))
    conn.execute("")
    conn.parse("ddl", "CREATE TABLE ddl_dd_unrelated(q int4)")
    conn.bind("", "ddl")
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert statuses(m) == ["I"], statuses(m)
    assert int(first_field(conn.run("SELECT count(*) FROM ddl_dd"))) == 1
    assert _exists(conn, "ddl_dd_unrelated") == 1
    _drop(conn, "ddl_dd", "ddl_dd_unrelated")


def test_dml_then_ddl_one_implicit_block_inverted_index(conn):
    # The same shape on a table carrying an inverted index: the commit writes the
    # rows into the index after the trailing DDL has changed the catalog.
    #
    # sdb/pg/index/inverted_index_dml_then_ddl.test asserts this too, but its
    # multi-statement blocks only run over the simple protocol -- the extended
    # engine splits them into separate transactions and never forms the
    # implicit group. Parse/Bind/Execute x2 before one Sync does.
    conn.send("Q", _cstr("DROP TABLE IF EXISTS iidw"))
    conn.drain_to_ready()
    conn.send("Q", _cstr("DROP TABLE IF EXISTS iidw_unrelated"))
    conn.drain_to_ready()
    conn.send("Q", _cstr("DROP TEXT SEARCH DICTIONARY IF EXISTS iidw_en"))
    conn.drain_to_ready()
    for sql in (
        "CREATE TEXT SEARCH DICTIONARY iidw_en AS"
        " split_text() | normalize_tokens('en_US.UTF-8', accent := false)"
        " WITH (frequency, position)",
        "CREATE TABLE iidw (id INTEGER, body VARCHAR)",
        "CREATE INDEX iidw_idx ON iidw USING inverted(id, body iidw_en)",
    ):
        m = conn.run(sql)
        assert not errors(m), (sql, errors(m))

    conn.parse("ins", "INSERT INTO iidw VALUES ($1, $2)", oids=(23, 25))
    conn.bind("", "ins", params=(b"1", b"alpha bravo"))
    conn.execute("")
    conn.parse("ddl", "CREATE TABLE iidw_unrelated(q INTEGER)")
    conn.bind("", "ddl")
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert statuses(m) == ["I"], statuses(m)

    m = conn.run(
        "SELECT id FROM iidw_idx WHERE body @@ ts_phrase('alpha bravo')"
    )
    assert not errors(m), errors(m)
    assert first_field(m) == b"1"
    assert _exists(conn, "iidw_unrelated") == 1

    conn.send("Q", _cstr("DROP TABLE iidw"))
    conn.drain_to_ready()
    conn.send("Q", _cstr("DROP TABLE iidw_unrelated"))
    conn.drain_to_ready()
    conn.send("Q", _cstr("DROP TEXT SEARCH DICTIONARY iidw_en"))
    conn.drain_to_ready()


def test_ddl_explicit_transaction_rollback(conn):
    # DDL inside an explicit BEGIN is readable by its own transaction and gone
    # after ROLLBACK.
    _drop(conn, "ddl_xr")
    assert statuses(conn.run("BEGIN")) == ["T"]
    assert not errors(conn.run("CREATE TABLE ddl_xr(id int4)"))
    assert not errors(conn.run("INSERT INTO ddl_xr VALUES (1)"))
    assert int(first_field(conn.run("SELECT count(*) FROM ddl_xr"))) == 1
    assert statuses(conn.run("ROLLBACK")) == ["I"]
    assert _exists(conn, "ddl_xr") == 0
    assert sqlstates(conn.run("SELECT count(*) FROM ddl_xr")) == ["42P01"]


def test_ddl_explicit_transaction_commit(conn):
    _drop(conn, "ddl_xc")
    assert statuses(conn.run("BEGIN")) == ["T"]
    assert not errors(conn.run("CREATE TABLE ddl_xc(id int4)"))
    assert not errors(conn.run("INSERT INTO ddl_xc VALUES (1)"))
    assert statuses(conn.run("COMMIT")) == ["I"]
    assert _exists(conn, "ddl_xc") == 1
    assert int(first_field(conn.run("SELECT count(*) FROM ddl_xc"))) == 1
    _drop(conn, "ddl_xc")


def test_uncommitted_ddl_invisible_to_other_session(conn):
    # A second session must see neither the pg_class row nor the relation while
    # the creating transaction is open, and must see both after it commits.
    other = WireConn()
    try:
        _drop(conn, "ddl_vis")
        assert statuses(conn.run("BEGIN")) == ["T"]
        assert not errors(conn.run("CREATE TABLE ddl_vis(id int4)"))
        assert _exists(other, "ddl_vis") == 0
        assert sqlstates(other.run("SELECT count(*) FROM ddl_vis")) == ["42P01"]
        assert statuses(conn.run("COMMIT")) == ["I"]
        assert _exists(other, "ddl_vis") == 1
        assert not errors(other.run("SELECT count(*) FROM ddl_vis"))
    finally:
        other.close()
    _drop(conn, "ddl_vis")


def test_uncommitted_drop_invisible_to_other_session(conn):
    # The mirror case: an uncommitted DROP must not remove the relation for
    # anyone else, and ROLLBACK must put it back for the dropping session.
    other = WireConn()
    try:
        _drop(conn, "ddl_dvis")
        assert not errors(conn.run("CREATE TABLE ddl_dvis(id int4)"))
        assert statuses(conn.run("BEGIN")) == ["T"]
        assert not errors(conn.run("DROP TABLE ddl_dvis"))
        assert _exists(other, "ddl_dvis") == 1
        assert not errors(other.run("SELECT count(*) FROM ddl_dvis"))
        assert statuses(conn.run("ROLLBACK")) == ["I"]
        assert _exists(conn, "ddl_dvis") == 1
        assert not errors(conn.run("SELECT count(*) FROM ddl_dvis"))
    finally:
        other.close()
    _drop(conn, "ddl_dvis")


# A named prepared statement is revalidated at Bind (and at Describe, and at
# the first Execute of a portal), the way PG's plancache revalidates a cached
# plan: if the session's catalog view has moved -- another session's commit or
# this transaction's own uncommitted DDL -- the plan is re-bound against the
# current view, and whatever a fresh Parse of the same text would throw is
# thrown here instead of the stale plan being served.
def test_prepared_statement_replanned_after_same_txn_ddl(conn):
    # A prepared SELECT * planned before an ALTER in the same transaction: the
    # second Bind/Execute must re-plan against the transaction's own new
    # catalog version, so the added column appears. Stale reuse returns the
    # pre-ALTER RowDescription.
    _drop(conn, "ddl_pp")
    assert not errors(conn.run("CREATE TABLE ddl_pp(id int4)"))
    assert not errors(conn.run("INSERT INTO ddl_pp VALUES (1)"))
    assert statuses(conn.run("BEGIN")) == ["T"]
    conn.parse("pp", "SELECT * FROM ddl_pp")
    conn.bind("ppp", "pp")
    conn.describe("P", "ppp")
    conn.execute("ppp")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert [c[0] for c in row_description(m)] == ["id"]
    assert not errors(conn.run("ALTER TABLE ddl_pp ADD COLUMN extra int4"))
    conn.bind("ppp2", "pp")
    conn.describe("P", "ppp2")
    conn.execute("ppp2")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert [c[0] for c in row_description(m)] == ["id", "extra"]
    assert all_fields(m) == [b"1", None]
    assert statuses(conn.run("COMMIT")) == ["I"]
    _drop(conn, "ddl_pp")


def test_prepared_statement_over_table_dropped_in_same_txn(conn):
    # The sharp edge: the transaction has dropped the relation, so re-binding
    # the prepared statement fails with 42P01 the way a fresh Parse of the same
    # text does, rather than serving the pinned plan and reading from a
    # relation this transaction has already dropped.
    _drop(conn, "ddl_pd")
    assert not errors(conn.run("CREATE TABLE ddl_pd(id int4)"))
    assert not errors(conn.run("INSERT INTO ddl_pd VALUES (11)"))
    assert statuses(conn.run("BEGIN")) == ["T"]
    conn.parse("pd", "SELECT id FROM ddl_pd")
    conn.bind("", "pd")
    conn.execute("")
    conn.sync()
    assert not errors(conn.drain_to_ready())
    assert not errors(conn.run("DROP TABLE ddl_pd"))
    conn.bind("", "pd")
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert rows(m) == [], all_fields(m)
    assert sqlstates(m) == ["42P01"], sqlstates(m)


def test_prepared_statement_replanned_after_autocommit_ddl(conn):
    # The same revalidation with no transaction in sight: the DROP commits, and
    # the next Bind of the statement planned before it gets the 42P01 a fresh
    # Parse would give.
    _drop(conn, "ddl_ac")
    assert not errors(conn.run("CREATE TABLE ddl_ac(id int4)"))
    assert not errors(conn.run("INSERT INTO ddl_ac VALUES (7)"))
    conn.parse("ac", "SELECT id FROM ddl_ac")
    conn.bind("acp", "ac")
    conn.execute("acp")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert all_fields(m) == [b"7"]
    assert not errors(conn.run("DROP TABLE ddl_ac"))
    conn.bind("acp2", "ac")
    conn.execute("acp2")
    conn.sync()
    m = conn.drain_to_ready()
    assert rows(m) == [], all_fields(m)
    assert sqlstates(m) == ["42P01"], sqlstates(m)


def test_prepared_statement_usable_after_rolled_back_drop(conn):
    # A re-plan that failed (the transaction had dropped the relation) leaves
    # the statement without a plan. The ROLLBACK puts the catalog back to the
    # view the original plan was bound against, so the statement has to re-plan
    # once more rather than be served -- or dropped.
    _drop(conn, "ddl_rp")
    assert not errors(conn.run("CREATE TABLE ddl_rp(id int4)"))
    assert not errors(conn.run("INSERT INTO ddl_rp VALUES (5)"))
    conn.parse("rp", "SELECT id FROM ddl_rp")
    conn.bind("rpp", "rp")
    conn.execute("rpp")
    conn.sync()
    assert not errors(conn.drain_to_ready())
    assert statuses(conn.run("BEGIN")) == ["T"]
    assert not errors(conn.run("DROP TABLE ddl_rp"))
    conn.bind("rpp2", "rp")
    conn.execute("rpp2")
    conn.sync()
    assert sqlstates(conn.drain_to_ready()) == ["42P01"]
    assert statuses(conn.run("ROLLBACK")) == ["I"]
    conn.bind("rpp3", "rp")
    conn.execute("rpp3")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert all_fields(m) == [b"5"]
    _drop(conn, "ddl_rp")


def test_prepared_statement_reshaped_without_redescribe(conn):
    # A client that described the statement once and then only Binds/Executes
    # has no way to learn the new shape: RowDescription is only ever sent in
    # reply to a Describe. Serving the re-planned rows against the descriptor
    # it still holds would corrupt them, so this is PG's plancache guard --
    # 0A000 "cached plan must not change result type".
    _drop(conn, "ddl_fx")
    assert not errors(conn.run("CREATE TABLE ddl_fx(id int4)"))
    assert not errors(conn.run("INSERT INTO ddl_fx VALUES (3)"))
    conn.parse("fx", "SELECT * FROM ddl_fx")
    conn.describe("S", "fx")
    conn.bind("fxp", "fx")
    conn.execute("fxp")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert [c[0] for c in row_description(m)] == ["id"]
    assert not errors(conn.run("ALTER TABLE ddl_fx ADD COLUMN extra int4"))
    conn.bind("fxp2", "fx")
    conn.execute("fxp2")
    conn.sync()
    m = conn.drain_to_ready()
    assert rows(m) == [], all_fields(m)
    assert sqlstates(m) == ["0A000"], sqlstates(m)
    # Asking again clears it: the client now knows the shape it will get.
    conn.bind("fxp3", "fx")
    conn.describe("P", "fxp3")
    conn.execute("fxp3")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert [c[0] for c in row_description(m)] == ["id", "extra"]
    assert all_fields(m) == [b"3", None]
    _drop(conn, "ddl_fx")


def test_prepared_statement_returns_a_row_with_a_new_column(conn):
    _drop(conn, "ddl_row")
    assert not errors(conn.run("CREATE TABLE ddl_row(id int4)"))
    assert not errors(conn.run("INSERT INTO ddl_row VALUES (3)"))
    conn.parse("rw", "SELECT ddl_row FROM ddl_row")
    conn.describe("S", "rw")
    conn.bind("rwp", "rw")
    conn.execute("rwp")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert all_fields(m) == [b"(3)"]
    assert not errors(conn.run("ALTER TABLE ddl_row ADD COLUMN extra int4 DEFAULT 4"))
    conn.bind("rwp2", "rw")
    conn.execute("rwp2")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert all_fields(m) == [b"(3,4)"]
    assert not errors(conn.run("ALTER TABLE ddl_row ALTER COLUMN extra TYPE text"))
    conn.bind("rwp3", "rw")
    conn.execute("rwp3")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert all_fields(m) == [b"(3,4)"]
    _drop(conn, "ddl_row")


def test_rows_keep_the_described_types_when_parameter_values_rebind(conn):
    conn.parse(
        "dp",
        "SELECT date_part($1, TIMESTAMP '2000-02-29 23:54:56.125') AS p, "
        "current_date IS NOT NULL AS t",
    )
    conn.describe("S", "dp")
    conn.bind("dp1", "dp", params=[b"hour"], result_format=1)
    conn.execute("dp1")
    conn.bind("dp2", "dp", params=[b"epoch"], result_format=1)
    conn.execute("dp2")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert [c[1] for c in row_description(m)] == [701, 16]
    assert [all_fields([("D", r)]) for r in rows(m)] == [
        [struct.pack("!d", 23.0), b"\x01"],
        [struct.pack("!d", 951868496.125), b"\x01"],
    ]


def test_repeated_parameter_survives_describe_and_replanning(conn):
    conn.parse(
        "repeated",
        "SELECT strftime(DATE '2000-02-29', $1), $2::text, $2::text || $2::text",
    )
    value = b"a string longer than an inline value"
    assert all_fields(execute_named(conn, "repeated", (b"%Y", value), True)) == [
        b"2000", value, value + value
    ]
    assert all_fields(execute_named(conn, "repeated", (b"%m", None), True)) == [
        b"02", None, None
    ]


def test_rows_that_need_a_value_never_differ_from_the_description(conn):
    query = "SELECT date_part($1, DATE '2000-02-29') AS p, strftime(DATE '2000-02-29', $2) AS t"
    conn.parse("dv", query)
    conn.describe("S", "dv")
    conn.bind("dv1", "dv", params=[b"epoch", b"%Y"], result_format=1)
    conn.execute("dv1")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert [c[1] for c in row_description(m)] == [701, 25]
    assert all_fields(m) == [struct.pack("!d", 951782400.0), b"2000"]
    conn.bind("dv2", "dv", params=[b"year", b"%Y"], result_format=1)
    conn.execute("dv2")
    conn.sync()
    m = conn.drain_to_ready()
    assert rows(m) == [], all_fields(m)
    assert sqlstates(m) == ["0A000"], sqlstates(m)
    conn.bind("dv3", "dv", params=[b"year", b"%Y"], result_format=1)
    conn.describe("P", "dv3")
    conn.execute("dv3")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert [c[1] for c in row_description(m)] == [20, 25]
    assert all_fields(m) == [struct.pack("!q", 2000), b"2000"]


def test_statement_that_needs_a_value_reshaped_without_redescribe(conn):
    _drop(conn, "ddl_fv")
    conn.run_ok("CREATE TABLE ddl_fv(id int4)")
    conn.run_ok("INSERT INTO ddl_fv VALUES (3)")
    conn.parse("fv", "SELECT *, strftime(DATE '2000-02-29', $1) AS t FROM ddl_fv")
    conn.describe("S", "fv")
    conn.bind("fv1", "fv", params=[b"%Y"])
    conn.execute("fv1")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert all_fields(m) == [b"3", b"2000"]
    conn.run_ok("ALTER TABLE ddl_fv ADD COLUMN extra int4")
    conn.bind("fv2", "fv", params=[b"%Y"])
    conn.execute("fv2")
    conn.sync()
    m = conn.drain_to_ready()
    assert rows(m) == [], all_fields(m)
    assert sqlstates(m) == ["0A000"], sqlstates(m)
    _drop(conn, "ddl_fv")


@pytest.fixture
def unresolved_write(conn, tmp_path):
    for relation in ("unresolved_new", "unresolved_write"):
        _drop(conn, relation)
    path = tmp_path / "rows.parquet"
    conn.run_ok(f"COPY (SELECT i::int8 AS id FROM range(3) t(i)) TO '{path}'")
    conn.run_ok("CREATE TABLE unresolved_write AS SELECT 2::int8 AS id")
    yield str(path).encode()
    for relation in ("unresolved_new", "unresolved_write"):
        _drop(conn, relation)


@pytest.mark.parametrize("max_rows", [0, 1])
@pytest.mark.parametrize("describe", ["S", "P", None])
@pytest.mark.parametrize(
    "query, tag",
    [
        ("INSERT INTO unresolved_write SELECT id FROM read_parquet($1)", b"INSERT 0 3"),
        (
            "WITH w AS (INSERT INTO unresolved_write VALUES (9) RETURNING id) "
            "INSERT INTO unresolved_write SELECT p.id + w.id FROM read_parquet($1) p, w",
            b"INSERT 0 3",
        ),
        (
            "UPDATE unresolved_write t SET id = 7 FROM read_parquet($1) p WHERE p.id = t.id",
            b"UPDATE 1",
        ),
        (
            "DELETE FROM unresolved_write t USING read_parquet($1) p WHERE p.id = t.id",
            b"DELETE 1",
        ),
        (
            "MERGE INTO unresolved_write t USING read_parquet($1) p ON p.id = t.id "
            "WHEN NOT MATCHED THEN INSERT VALUES (p.id)",
            b"MERGE 2",
        ),
        ("CREATE TABLE unresolved_new AS SELECT id FROM read_parquet($1)", b"SELECT 3"),
        (
            "CREATE TABLE unresolved_new AS SELECT id FROM read_parquet($1) WITH NO DATA",
            b"CREATE TABLE AS",
        ),
        (
            "SET VARIABLE unresolved_rows = (SELECT count(*) FROM read_parquet($1))",
            b"SET",
        ),
        ("COPY unresolved_write FROM $1 (FORMAT parquet)", b"COPY 3"),
        ("COPY unresolved_write TO $1 (FORMAT parquet)", b"COPY 1"),
        (
            "COPY (SELECT id FROM read_parquet($1)) TO '{out}' (FORMAT parquet, RETURN_STATS false)",
            b"COPY 3",
        ),
    ],
)
def test_a_write_that_needs_a_value_returns_no_rows(
    conn, unresolved_write, tmp_path, query, tag, describe, max_rows
):
    conn.parse("uw", query.replace("{out}", str(tmp_path / "out")))
    if describe == "S":
        conn.describe("S", "uw")
    conn.bind("uwp", "uw", params=[unresolved_write])
    if describe == "P":
        conn.describe("P", "uwp")
    conn.execute("uwp", max_rows)
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    if describe == "P":
        assert "n" in types(m) and "T" not in types(m)
    assert rows(m) == []
    assert tags(m) == [tag + b"\0"]


@pytest.mark.parametrize("describe", ["S", "P", None])
@pytest.mark.parametrize(
    "query, count",
    [
        (
            "INSERT INTO unresolved_write SELECT id FROM read_parquet($1) RETURNING id",
            3,
        ),
        ("EXPLAIN INSERT INTO unresolved_write SELECT id FROM read_parquet($1)", None),
        ("COPY unresolved_write TO $1 (FORMAT parquet, RETURN_STATS)", 1),
        ("COPY (SELECT id FROM read_parquet($1)) TO '{out}' (FORMAT parquet, RETURN_STATS)", 1),
        (
            "COPY (SELECT id FROM read_parquet($1)) TO '{out}' "
            "(FORMAT json, RETURN_FILES)",
            1,
        ),
    ],
)
def test_a_write_that_needs_a_value_returns_the_rows_asked_for(
    conn, unresolved_write, tmp_path, query, count, describe
):
    conn.parse("ur", query.replace("{out}", str(tmp_path / "out")))
    if describe == "S":
        conn.describe("S", "ur")
    conn.bind("urp", "ur", params=[unresolved_write])
    if describe == "P":
        conn.describe("P", "urp")
    conn.execute("urp")
    conn.sync()
    m = conn.drain_to_ready()
    if describe == "S" and query.startswith("COPY"):
        assert rows(m) == [] and sqlstates(m) == ["0A000"], errors(m)
        return
    assert not errors(m), errors(m)
    assert types(m).count("T") == (describe is not None)
    assert len(rows(m)) == count if count else rows(m)


def test_a_call_that_returns_nothing_runs_after_its_portal_is_described(conn):
    conn.run_ok("DROP SCHEMA IF EXISTS unresolved_call CASCADE")
    conn.run_ok("CREATE SCHEMA unresolved_call")
    conn.parse("uc", "CALL dbgen(sf => $1::float8, schema => $2)")
    conn.bind("ucp", "uc", params=[b"0", b"unresolved_call"])
    conn.describe("P", "ucp")
    conn.execute("ucp")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert types(m).count("n") == 1 and "T" not in types(m)
    assert tags(m) == [b"CALL\0"]
    conn.run_ok("DROP SCHEMA unresolved_call CASCADE")


def test_every_execution_of_a_statement_starts_anew(conn):
    probe = "SELECT query_start_us FROM sdb_progress WHERE pid = pg_backend_pid()"

    def starts(m):
        assert not errors(m), errors(m)
        return [int(all_fields([("D", r)])[0]) for r in rows(m)]

    conn.parse("qs", probe)
    for portal in ("qs1", "qs2"):
        conn.bind(portal, "qs")
        conn.execute(portal)
    conn.sync()
    pipelined = starts(conn.drain_to_ready())
    conn.send("Q", _cstr(f"{probe}; {probe}"))
    simple = starts(conn.drain_to_ready())
    assert pipelined[0] < pipelined[1] and simple[0] < simple[1]


def test_rolled_back_drop_leaves_the_table(conn):
    # The end state the previous test's transaction is rolled back to, asserted
    # on its own so it holds whether or not the plan cache is fixed.
    _drop(conn, "ddl_rd")
    assert not errors(conn.run("CREATE TABLE ddl_rd(id int4)"))
    assert not errors(conn.run("INSERT INTO ddl_rd VALUES (11)"))
    assert statuses(conn.run("BEGIN")) == ["T"]
    assert not errors(conn.run("DROP TABLE ddl_rd"))
    assert statuses(conn.run("ROLLBACK")) == ["I"]
    assert _exists(conn, "ddl_rd") == 1
    assert int(first_field(conn.run("SELECT count(*) FROM ddl_rd"))) == 1
    _drop(conn, "ddl_rd")


def _simple(conn, query):
    conn.send("Q", _cstr(query))
    return conn.drain_to_ready()


def _suspend(conn, name, query, max_rows=2):
    conn.parse(name, query)
    conn.bind(name, name)
    page = _page(conn, name, max_rows)
    assert types(page).count("s") == 1, errors(page)
    assert len(rows(page)) == max_rows
    return page


def _page(conn, portal, max_rows=0):
    conn.execute(portal, max_rows)
    conn.sync()
    return conn.drain_to_ready()


def _numbers(msgs):
    return [int(first_field([("D", row)])) for row in rows(msgs)]


def test_suspended_portals_survive_other_statements(conn):
    _drop(conn, "sp_rows")
    conn.run_ok("CREATE TABLE sp_rows AS SELECT i::int4 AS i FROM generate_series(1, 5000) g(i)")
    try:
        assert statuses(_simple(conn, "BEGIN")) == ["T"]
        query = "SELECT i FROM sp_rows ORDER BY i"
        assert _numbers(_suspend(conn, "sp_a", query, 3)) == [1, 2, 3]
        assert _numbers(_suspend(conn, "sp_b", query, 2)) == [1, 2]
        assert tags(_simple(conn, "UPDATE sp_rows SET i = i + 10000")) == [b"UPDATE 5000\0"]
        conn.run_ok("DELETE FROM sp_rows WHERE i > 10010")
        conn.run_ok("BEGIN")
        page = _page(conn, "sp_a", 2)
        assert types(page).count("s") == 1 and _numbers(page) == [4, 5]
        page = _page(conn, "sp_b")
        assert _numbers(page) == list(range(3, 5001))
        assert tags(page) == [b"SELECT 4998\0"]
        assert _numbers(_page(conn, "sp_a", 2500)) == list(range(6, 2506))
        page = _page(conn, "sp_a", 2495)
        assert types(page).count("s") == 1 and _numbers(page) == list(range(2506, 5001))
        assert tags(_page(conn, "sp_a")) == [b"SELECT 0\0"]
        assert _numbers(conn.run_ok(query)) == list(range(10001, 10011))
        assert statuses(_simple(conn, "COMMIT")) == ["I"]
        assert sqlstates(_page(conn, "sp_a")) == ["34000"]
    finally:
        _simple(conn, "ROLLBACK")
        _drop(conn, "sp_rows")


@pytest.mark.parametrize("result_format, rendering", [
    (0, "postgres"), (1, "postgres"), (0, "duckdb")])
def test_kept_pages_match_an_unpaged_read(conn, result_format, rendering):
    query = RECORD_SHAPES.format(rows=4500)
    conn.run_ok(f"SET sdb_rendering = '{rendering}'")
    try:
        expected = _read_all(conn, query, result_format)
        assert statuses(_simple(conn, "BEGIN")) == ["T"]
        conn.parse("kept", query)
        conn.bind("kept", "kept", result_format=result_format)
        page = _page(conn, "kept", 1000)
        read = rows(page)
        assert not errors(_simple(conn, "SELECT 1"))
        while "s" in types(page):
            page = _page(conn, "kept", 700)
            read += rows(page)
        assert not errors(page), errors(page)
        assert len(read) == len(expected) > 2 * 1000
        for payload in read:
            assert payload == expected[_data_row(payload)[0]]
    finally:
        _simple(conn, "ROLLBACK")
        conn.run_ok("RESET sdb_rendering")


@pytest.mark.parametrize("portal", ["", "sp_described"])
@pytest.mark.parametrize("query, count", [
    ("SELECT t.a, r.range FROM sp_pivoted t, range($1::int) r", b"1"),
    ("SELECT * FROM (PIVOT sp_pivoted ON q USING sum(a)), range($1::int)", b"4"),
    ("SELECT t.a, $1::int FROM sp_pivoted t", b"1"),
])
def test_a_started_portal_is_described_without_losing_its_rest(conn, query, count, portal):
    _pivot_setup(conn, "sp_pivoted")
    conn.parse("", query)
    conn.bind(portal, "", params=(count,))
    conn.describe("P", portal)
    for max_rows in (2, 1, 0):
        conn.execute(portal, max_rows)
        conn.describe("P", portal)
    conn.sync()
    m = conn.drain_to_ready()
    assert types(m) == ["1", "2", "T", "D", "D", "s", "T", "D", "s", "T", "D", "C", "T", "Z"], errors(m)
    assert len({p for t, p in m if t == "T"}) == 1
    conn.run_ok("DROP TABLE sp_pivoted")


@pytest.mark.parametrize("query", [
    "SELECT 10 / (3000 - range) FROM range($1::int)",
    "SELECT 10 / (3000 - i) FROM generate_series(1, 5000) g(i) WHERE i <= $1::int",
])
def test_a_portal_that_failed_is_not_described(conn, query):
    try:
        assert statuses(_simple(conn, "BEGIN")) == ["T"]
        conn.parse("sp_failed", query)
        conn.bind("sp_failed", "sp_failed", params=(b"5000",))
        assert types(_page(conn, "sp_failed", 2)).count("s") == 1
        assert sqlstates(_page(conn, "sp_failed")) == ["22012"]
        conn.describe("P", "sp_failed")
        conn.sync()
        m = conn.drain_to_ready()
        assert sqlstates(m) == ["25P02"] and statuses(m) == ["E"], (types(m), errors(m))
    finally:
        _simple(conn, "ROLLBACK")


def test_a_portal_is_described_with_its_own_columns(conn):
    try:
        assert statuses(_simple(conn, "BEGIN")) == ["T"]
        conn.parse("sp_done", "SELECT * FROM range($1::int)")
        conn.bind("sp_done", "sp_done", params=(b"1",))
        assert not errors(_page(conn, "sp_done"))
        _suspend(conn, "sp_first", "SELECT i AS mine FROM generate_series(1, 9) g(i)")
        conn.describe("P", "sp_done")
        _suspend(conn, "sp_second", "SELECT i AS theirs, i AS more FROM generate_series(1, 9) g(i)")
        conn.describe("P", "sp_first")
        conn.sync()
        m = conn.drain_to_ready()
        assert [name for name, *_ in described_columns(m)] == ["mine"], errors(m)
    finally:
        _simple(conn, "ROLLBACK")


@pytest.mark.parametrize("query", [
    "SELECT * FROM range($1::int)",
    "INSERT INTO sp_counted SELECT * FROM range($1::int)",
])
def test_describing_a_finished_portal_keeps_a_half_read_one(conn, query):
    _drop(conn, "sp_counted")
    conn.run_ok("CREATE TABLE sp_counted(i int8)")
    try:
        assert statuses(_simple(conn, "BEGIN")) == ["T"]
        conn.parse("sp_done", query)
        conn.bind("sp_done", "sp_done", params=(b"3",))
        assert not errors(_page(conn, "sp_done"))
        _suspend(conn, "sp_half", "SELECT i FROM generate_series(1, 5000) g(i)")
        conn.describe("P", "sp_done")
        page = _page(conn, "sp_half")
        assert _numbers(page) == list(range(3, 5001)), errors(page)
        assert statuses(_simple(conn, "COMMIT")) == ["I"]
    finally:
        _simple(conn, "ROLLBACK")
        _drop(conn, "sp_counted")


def test_an_error_in_the_rest_belongs_to_its_portal(conn):
    try:
        assert statuses(_simple(conn, "BEGIN")) == ["T"]
        _suspend(conn, "sp_fails", "SELECT 10 / (3000 - i) FROM generate_series(1, 5000) g(i)")
        assert statuses(conn.run_ok("SELECT 1")) == ["T"]
        page = _page(conn, "sp_fails", 100)
        assert len(rows(page)) == 100 and statuses(page) == ["T"]
        page = _page(conn, "sp_fails")
        assert sqlstates(page) == ["22012"] and statuses(page) == ["E"]
    finally:
        _simple(conn, "ROLLBACK")


@pytest.mark.parametrize("end", ["COMMIT", "ROLLBACK"])
@pytest.mark.parametrize("run", [_simple, WireConn.run])
def test_the_end_of_a_block_computes_no_rest(conn, run, end):
    conn.run("DROP SEQUENCE IF EXISTS sp_numbers")
    conn.run_ok("CREATE SEQUENCE sp_numbers")
    try:
        assert statuses(_simple(conn, "BEGIN")) == ["T"]
        _suspend(conn, "sp_draws", "SELECT nextval('sp_numbers') FROM range(100000)")
        assert statuses(run(conn, end)) == ["I"]
        assert first_field(conn.run("SELECT currval('sp_numbers')")) == b"2048"
    finally:
        _simple(conn, "ROLLBACK")
        conn.run("DROP SEQUENCE IF EXISTS sp_numbers")


@pytest.mark.parametrize("run", [_simple, WireConn.run])
def test_the_unnamed_portal_ends_with_the_next_statement(conn, run):
    try:
        assert statuses(_simple(conn, "BEGIN")) == ["T"]
        _suspend(conn, "", "SELECT i FROM generate_series(1, 5000) g(i)")
        assert statuses(_simple(conn, "SELECT 42")) == ["T"]
        page = _page(conn, "", 2)
        assert sqlstates(page) == ["34000"], errors(page)
    finally:
        _simple(conn, "ROLLBACK")


@pytest.mark.parametrize("query", [
    "INSERT INTO sp_written SELECT i FROM generate_series(1, 5000) g(i) RETURNING i",
    "WITH w AS (INSERT INTO sp_written SELECT i FROM generate_series(1, 5000) g(i) RETURNING i) "
    "SELECT i FROM generate_series(1, 5000) s(i)",
])
def test_a_writing_statement_ends_at_its_first_page(conn, query):
    _drop(conn, "sp_written")
    conn.run_ok("CREATE TABLE sp_written(i int4)")
    try:
        _suspend(conn, "", query)
        assert first_field(conn.run_ok("SELECT count(*) FROM sp_written")) == b"5000"
        assert statuses(_simple(conn, "BEGIN")) == ["T"]
        _suspend(conn, "sp_writes", query)
        assert statuses(_simple(conn, "COMMIT")) == ["I"]
        assert first_field(conn.run_ok("SELECT count(*) FROM sp_written")) == b"10000"
        assert statuses(_simple(conn, "BEGIN")) == ["T"]
        conn.bind("sp_writes", "sp_writes")
        page = _page(conn, "sp_writes", 1)
        read = _numbers(page)
        while "s" in types(page):
            page = _page(conn, "sp_writes", 1700)
            read += _numbers(page)
        assert sorted(read) == list(range(1, 5001))
    finally:
        _simple(conn, "ROLLBACK")
        _drop(conn, "sp_written")


def test_a_cancel_reaches_the_rest_of_a_suspended_portal(conn):
    victim = WireConn()
    try:
        pid = int(first_field(victim.run("SELECT pg_backend_pid()")))
        assert statuses(_simple(victim, "BEGIN")) == ["T"]
        _suspend(victim, "sp_sleeps", "SELECT i, CASE WHEN i > 3000 THEN pg_sleep(60) END "
                 "FROM generate_series(1, 4000) g(i)")
        victim.send("Q", _cstr("SELECT 1"))
        deadline = time.monotonic() + 30
        while not rows(conn.run_ok(
                f"SELECT 1 FROM pg_stat_activity WHERE pid = {pid} AND state = 'active' "
                "AND query LIKE '%pg_sleep(60)%'")):
            assert time.monotonic() < deadline, "the rest was never computed"
            time.sleep(0.05)
        conn.run_ok(f"SELECT pg_cancel_backend({pid})")
        answer = victim.drain_to_ready()
        assert sqlstates(answer) == ["57014"] and statuses(answer) == ["E"]
    finally:
        victim.sock.close()


def test_the_time_between_two_pages_does_not_count(conn):
    conn.run_ok("SET max_execution_time = 1500")
    try:
        assert statuses(_simple(conn, "BEGIN")) == ["T"]
        _suspend(conn, "sp_waits", "SELECT i FROM generate_series(1, 5000) g(i)")
        time.sleep(1.6)
        assert _numbers(_page(conn, "sp_waits", 2)) == [3, 4]
        time.sleep(1.6)
        assert not errors(_simple(conn, "SELECT 1"))
        assert _numbers(_page(conn, "sp_waits")) == list(range(5, 5001))
    finally:
        _simple(conn, "ROLLBACK")
        conn.run_ok("RESET max_execution_time")


def test_a_prepare_sent_over_the_extended_protocol_follows_its_table(conn):
    _drop(conn, "ps_followed")
    try:
        conn.run_ok("CREATE TABLE ps_followed(a int4)")
        conn.run_ok("INSERT INTO ps_followed VALUES (1)")
        conn.run_ok("PREPARE ps_follows AS SELECT * FROM ps_followed")
        assert first_field(conn.run_ok("EXECUTE ps_follows")) == b"1"
        conn.run_ok("DROP TABLE ps_followed")
        conn.run_ok("CREATE TABLE ps_followed(a int4)")
        conn.run_ok("INSERT INTO ps_followed VALUES (2)")
        assert first_field(conn.run_ok("EXECUTE ps_follows")) == b"2"
    finally:
        conn.run("DEALLOCATE ALL")
        _drop(conn, "ps_followed")


def test_a_prepare_planned_at_every_execution_is_sent_over_the_extended_protocol(conn):
    try:
        conn.run_ok("PREPARE ps_planned AS SELECT count(*) FROM (SELECT unnest($1::int4[]) AS x) t WHERE x > 1")
        for _ in range(2):
            assert first_field(conn.run_ok("EXECUTE ps_planned('{1,2,3}')")) == b"2"
    finally:
        conn.run("DEALLOCATE ALL")


def test_a_cancel_between_two_pages_does_nothing(conn):
    other = WireConn()
    try:
        pid = int(first_field(conn.run_ok("SELECT pg_backend_pid()")))
        assert statuses(_simple(conn, "BEGIN")) == ["T"]
        _suspend(conn, "sp_idle", "SELECT i FROM generate_series(1, 5000) g(i)")
        conn.cancel()
        assert _numbers(_page(conn, "sp_idle", 2)) == [3, 4]
        assert first_field(other.run_ok(f"SELECT pg_cancel_backend({pid})")) == b"t"
        assert _numbers(_page(conn, "sp_idle")) == list(range(5, 5001))
        assert statuses(_simple(conn, "COMMIT")) == ["I"]
    finally:
        _simple(conn, "ROLLBACK")
        other.sock.close()


def test_suspended_portal_survives_ddl_in_same_transaction(conn):
    # A portal suspended mid-scan while DDL runs in the same transaction: the
    # DDL replaces the transaction's catalog view under an already-open scan.
    # Resuming must return the remaining rows rather than fail.
    _drop(conn, "ddl_sp", "ddl_sp_unrelated")
    assert not errors(conn.run("CREATE TABLE ddl_sp(id int4)"))
    assert not errors(conn.run("INSERT INTO ddl_sp VALUES (1), (2), (3)"))
    assert statuses(conn.run("BEGIN")) == ["T"]
    conn.parse("sp", "SELECT id FROM ddl_sp ORDER BY id")
    conn.bind("spp", "sp")
    conn.execute("spp", max_rows=1)
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert "s" in types(m), types(m)
    assert len(rows(m)) == 1
    assert not errors(conn.run("CREATE TABLE ddl_sp_unrelated(q int4)"))
    conn.execute("spp")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert len(rows(m)) == 2
    assert statuses(conn.run("COMMIT")) == ["I"]
    assert _exists(conn, "ddl_sp_unrelated") == 1
    _drop(conn, "ddl_sp", "ddl_sp_unrelated")


def _data_row(payload: bytes):
    (ncols,) = struct.unpack("!H", payload[:2])
    off, values = 2, []
    for _ in range(ncols):
        (ln,) = struct.unpack("!i", payload[off : off + 4])
        off += 4
        if ln == -1:
            values.append(None)
            continue
        values.append(payload[off : off + ln])
        off += ln
    return values


def _float4_array(values) -> bytes:
    out = struct.pack("!iiiii", 1, 0, 700, len(values), 1)
    for v in values:
        out += struct.pack("!i", 4) + struct.pack("!f", v)
    return out


def test_bind_keeps_parse_types_after_an_unresolved_parameter(conn):
    conn.parse("", "SELECT $1, $2::INTEGER", oids=(0, 23))
    conn.bind("", "", params=(None, struct.pack("!i", 7)), formats=(0, 1))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert [_data_row(r) for r in rows(m)] == [[None, b"7"]]


def test_bind_keeps_parse_types_in_a_values_list_with_nulls(conn):
    conn.parse(
        "",
        "SELECT * FROM (VALUES ($1::INTEGER, $2), ($3::INTEGER, $4)) t(a, b)",
        oids=(23, 0, 23, 0),
    )
    conn.bind(
        "",
        "",
        params=(struct.pack("!i", 1), None, struct.pack("!i", 2), None),
        formats=(1, 0, 1, 0),
    )
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert [_data_row(r) for r in rows(m)] == [[b"1", None], [b"2", None]]


def test_parameter_description_echoes_client_types(conn):
    conn.parse("ptypes", "SELECT $1, $2, $3::INTEGER", oids=(1043, 0, 20))
    conn.describe("S", "ptypes")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    (payload,) = [p for t, p in m if t == "t"]
    (count,) = struct.unpack("!H", payload[:2])
    oids = list(struct.unpack(f"!{count}I", payload[2 : 2 + 4 * count]))
    assert oids[0] == 1043
    assert oids[2] == 20


def test_binary_fixed_size_array_parameter(conn):
    conn.parse("", "SELECT $1::FLOAT[3] = [1, 2, 3]::FLOAT[3], ($1::FLOAT[3])[2]")
    conn.bind("", "", params=(_float4_array([1.0, 2.0, 3.0]),), formats=(1,))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert [_data_row(r) for r in rows(m)] == [[b"t", b"2"]]


@pytest.mark.parametrize("text, state", [
    (b"{1,2,3}", None), (b"[1,2,3]", None), (b"[1,2]", "22P02"), (b"[1,two,3]", "22P02")])
def test_text_fixed_size_array_parameter(conn, text, state):
    conn.parse("", "SELECT $1::FLOAT[3] = [1, 2, 3]::FLOAT[3], ($1::FLOAT[3])[2]")
    conn.bind("", "", params=(text,))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    if state:
        assert sqlstates(m) == [state], errors(m)
    else:
        assert not errors(m), errors(m)
        assert [_data_row(r) for r in rows(m)] == [[b"t", b"2"]]


def test_binary_fixed_size_array_parameter_of_the_wrong_length(conn):
    conn.parse("", "SELECT $1::FLOAT[3]")
    conn.bind("", "", params=(_float4_array([1.0, 2.0]),), formats=(1,))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert sqlstates(m) == ["22P03"], errors(m)


def _parse_ok(conn, name, query, oids=()):
    conn.parse(name, query, oids)
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)


def _bind_sqlstates(conn, name):
    conn.bind("", name)
    conn.sync()
    return sqlstates(conn.drain_to_ready())


def test_sql_deallocate_drops_protocol_statement(conn):
    _parse_ok(conn, "ns_dealloc", "select 1")
    m = _simple(conn, "DEALLOCATE ns_dealloc")
    assert not errors(m), errors(m)
    assert tags(m) == [b"DEALLOCATE\x00"], tags(m)
    assert _bind_sqlstates(conn, "ns_dealloc") == ["26000"]
    _parse_ok(conn, "ns_dealloc", "select 2")


def test_extended_deallocate_drops_protocol_statement(conn):
    _parse_ok(conn, "ns_ext_dealloc", "select 1")
    m = conn.run("DEALLOCATE ns_ext_dealloc")
    assert not errors(m), errors(m)
    assert _bind_sqlstates(conn, "ns_ext_dealloc") == ["26000"]


def test_deallocate_all_drops_protocol_statements(conn):
    _parse_ok(conn, "ns_all_a", "select 1")
    _parse_ok(conn, "ns_all_b", "select 2")
    m = _simple(conn, "DEALLOCATE ALL")
    assert not errors(m), errors(m)
    assert tags(m) == [b"DEALLOCATE ALL\x00"], tags(m)
    assert _bind_sqlstates(conn, "ns_all_a") == ["26000"]
    assert _bind_sqlstates(conn, "ns_all_b") == ["26000"]
    conn.parse("ns_all_a", "select 3")
    conn.bind("", "ns_all_a")
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert rows(m) and rows(m)[0].endswith(b"3"), rows(m)


def test_extended_deallocate_all_keeps_a_bound_portal(conn):
    conn.parse("ns_cursor", "select * from generate_series(1, 5)")
    conn.bind("ns_portal", "ns_cursor")
    conn.parse("", "DEALLOCATE ALL")
    conn.bind("", "")
    conn.execute("")
    conn.execute("ns_portal")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert len(rows(m)) == 5, rows(m)
    assert _bind_sqlstates(conn, "ns_cursor") == ["26000"]


def test_discard_all_drops_protocol_statements(conn):
    _parse_ok(conn, "ns_discard", "select 1")
    m = _simple(conn, "DISCARD ALL")
    assert not errors(m), errors(m)
    assert tags(m) == [b"DISCARD ALL\x00"], tags(m)
    assert _bind_sqlstates(conn, "ns_discard") == ["26000"]


def test_discard_plans_keeps_protocol_statements(conn):
    _parse_ok(conn, "ns_plans", "select 5")
    for target in ("PLANS", "SEQUENCES", "TEMP"):
        m = _simple(conn, f"DISCARD {target}")
        assert not errors(m), errors(m)
        assert tags(m) == [f"DISCARD {target}".encode() + b"\x00"], tags(m)
    conn.bind("", "ns_plans")
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert rows(m) and rows(m)[0].endswith(b"5"), rows(m)


def test_discard_all_in_a_transaction_block_is_25001(conn):
    assert not errors(_simple(conn, "BEGIN"))
    assert sqlstates(_simple(conn, "DISCARD ALL")) == ["25001"]
    assert not errors(_simple(conn, "ROLLBACK"))
    assert sqlstates(_simple(conn, "SELECT 1; DISCARD ALL")) == ["25001"]
    assert not errors(_simple(conn, "DISCARD ALL"))
    assert not errors(conn.run("DISCARD ALL"))


def _execute_named(conn, name):
    conn.bind("", name)
    conn.execute("")
    conn.sync()
    return conn.drain_to_ready()


def test_transaction_block_rules_follow_the_block_at_execute(conn):
    other = WireConn()
    try:
        _parse_ok(conn, "ns_block_drop", "DROP DATABASE IF EXISTS ns_block_absent")
        _parse_ok(conn, "ns_block_discard", "DISCARD ALL")
        other.run_ok("CREATE ROLE ns_block_role")
        try:
            m = _execute_named(conn, "ns_block_drop")
            assert not errors(m), errors(m)
            assert not errors(_simple(conn, "BEGIN"))
            assert sqlstates(_execute_named(conn, "ns_block_drop")) == ["25001"]
            assert not errors(_simple(conn, "ROLLBACK"))
            m = _execute_named(conn, "ns_block_discard")
            assert not errors(m), errors(m)
        finally:
            other.run_ok("DROP ROLE ns_block_role")
    finally:
        other.close()


@pytest.mark.usefixtures("own_server")
def test_prepared_statement_counts_one_plan_per_execution(conn):
    other = WireConn()
    try:
        conn.run_ok("PREPARE ns_counted AS SELECT 1")
        _parse_ok(conn, "ns_counted_execute", "EXECUTE ns_counted")
        other.run_ok("CREATE ROLE ns_counted_role")
        try:
            for _ in range(2):
                m = _execute_named(conn, "ns_counted_execute")
                assert not errors(m), errors(m)
        finally:
            other.run_ok("DROP ROLE ns_counted_role")
        m = conn.run_ok(
            "SELECT generic_plans, custom_plans FROM pg_prepared_statements "
            "WHERE name = 'ns_counted'"
        )
        assert all_fields(m) == [b"2", b"0"], all_fields(m)
    finally:
        other.close()
        conn.run_ok("DEALLOCATE ALL")


def test_sql_execute_runs_protocol_statement(conn):
    _parse_ok(conn, "ns_exec", "select $1::int4 + 1", oids=(23,))
    m = _simple(conn, "EXECUTE ns_exec(41)")
    assert not errors(m), errors(m)
    assert rows(m) and rows(m)[0].endswith(b"42"), rows(m)
    assert tags(m) == [b"SELECT 1\x00"], tags(m)


def test_protocol_and_sql_statements_share_names(conn):
    assert not errors(_simple(conn, "PREPARE ns_shared_sql AS SELECT 1"))
    conn.parse("ns_shared_sql", "select 2")
    conn.sync()
    assert sqlstates(conn.drain_to_ready()) == ["42P05"]
    _parse_ok(conn, "ns_shared_proto", "select 3")
    assert sqlstates(_simple(conn, "PREPARE ns_shared_proto AS SELECT 4")) == ["42P05"]


def test_sql_prepare_binds_and_describes_over_the_protocol(conn):
    assert not errors(_simple(conn, "PREPARE ns_sql_bound(int4) AS SELECT $1 + 1 AS n"))
    conn.describe("S", "ns_sql_bound")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert parameter_types(m) == [23], parameter_types(m)
    assert [c[0] for c in row_description(m)] == ["n"], row_description(m)
    conn.bind("", "ns_sql_bound", params=(b"41",))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert rows(m) and rows(m)[0].endswith(b"42"), rows(m)
    m = _simple(conn, "EXECUTE ns_sql_bound(1)")
    assert not errors(m), errors(m)
    assert rows(m) and rows(m)[0].endswith(b"2"), rows(m)
    assert not errors(_simple(conn, "DEALLOCATE ns_sql_bound"))
    assert _bind_sqlstates(conn, "ns_sql_bound") == ["26000"]


def test_prepared_statement_sqlstates(conn):
    assert sqlstates(_simple(conn, "EXECUTE ns_missing")) == ["26000"]
    assert sqlstates(_simple(conn, "DEALLOCATE ns_missing")) == ["26000"]
    assert not errors(_simple(conn, "PREPARE ns_twice AS SELECT 1"))
    assert sqlstates(_simple(conn, "PREPARE ns_twice AS SELECT 2")) == ["42P05"]


def test_pg_prepared_statements_lists_protocol_statements(conn):
    _parse_ok(conn, "ns_listed", "select $1::int4", oids=(23,))
    _parse_ok(conn, "", "select 9")
    m = _simple(
        conn,
        "SELECT statement, parameter_types, result_types, from_sql"
        " FROM pg_prepared_statements WHERE NOT from_sql",
    )
    assert not errors(m), errors(m)
    assert len(rows(m)) == 1, rows(m)
    assert all_fields(m) == [b"select $1::int4", b"{integer}", b"{integer}", b"f"]


def test_sql_prepared_statement_stays_from_sql_once_bound_over_the_protocol(conn):
    assert not errors(_simple(conn, "PREPARE fs_sql AS SELECT 1"))
    _execute_ok(conn, "fs_sql")
    m = _simple(conn, "SELECT from_sql FROM pg_prepared_statements WHERE name = 'fs_sql'")
    assert not errors(m), errors(m)
    assert all_fields(m) == [b"t"]


def _execute_ok(conn, name, params=()):
    conn.bind("", name, params=params)
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    return m


def _plans(conn, *names):
    listed = ", ".join(f"'{name}'" for name in names)
    m = _simple(
        conn,
        "SELECT name, generic_plans, custom_plans, prepare_time"
        f" FROM pg_prepared_statements WHERE name IN ({listed})",
    )
    assert not errors(m), errors(m)
    out = {}
    for row in rows(m):
        name, generic, custom, prepared = _data_row(row)
        out[name.decode()] = (int(generic), int(custom), prepared)
    return out


@pytest.mark.usefixtures("own_server")
def test_pg_prepared_statements_counts_protocol_plans(conn):
    conn.run_ok("CREATE TABLE pc_wire(id int4 PRIMARY KEY, v int4)")
    conn.run_ok("INSERT INTO pc_wire SELECT i, i FROM generate_series(1, 10) g(i)")
    _parse_ok(conn, "pc_point", "SELECT v FROM pc_wire WHERE id = $1", oids=(23,))
    _parse_ok(conn, "pc_scan", "SELECT count(*) FROM pc_wire")
    _parse_ok(conn, "pc_untyped", "SELECT $1 AS x")
    conn.run_ok("PREPARE pc_sql(int4) AS SELECT v + 1 FROM pc_wire WHERE id = $1")
    for _ in range(2):
        _execute_ok(conn, "pc_point", params=(b"1",))
        _execute_ok(conn, "pc_scan")
        _execute_ok(conn, "pc_untyped", params=(b"a",))
    assert not errors(_simple(conn, "EXECUTE pc_sql(1)"))
    before = _plans(conn, "pc_point", "pc_scan", "pc_untyped", "pc_sql")
    assert {name: plans[:2] for name, plans in before.items()} == {
        "pc_point": (2, 0),
        "pc_scan": (2, 0),
        "pc_untyped": (1, 1),
        "pc_sql": (1, 0),
    }, before

    assert not errors(_simple(conn, "INSERT INTO pc_wire VALUES (11, 11)"))
    m = _execute_ok(conn, "pc_point", params=(b"11",))
    assert rows(m) and rows(m)[0].endswith(b"11"), rows(m)
    m = _execute_ok(conn, "pc_scan")
    assert rows(m) and rows(m)[0].endswith(b"11"), rows(m)
    assert not errors(_simple(conn, "EXECUTE pc_scan"))
    m = _execute_ok(conn, "pc_sql", params=(b"11",))
    assert rows(m) and rows(m)[0].endswith(b"12"), rows(m)
    _execute_ok(conn, "pc_sql", params=(b"1",))
    assert not errors(_simple(conn, "EXECUTE pc_sql(2)"))
    after_write = _plans(conn, "pc_point", "pc_scan", "pc_sql")
    assert {name: plans[:2] for name, plans in after_write.items()} == {
        "pc_point": (3, 0),
        "pc_scan": (3, 1),
        "pc_sql": (4, 0),
    }, after_write

    assert not errors(_simple(conn, "INSERT INTO pc_wire VALUES (12, 12)"))
    m = _simple(conn, "EXECUTE pc_scan")
    assert not errors(m), errors(m)
    assert rows(m) and rows(m)[0].endswith(b"12"), rows(m)
    _execute_ok(conn, "pc_scan")
    after_sql_replan = _plans(conn, "pc_scan")
    assert after_sql_replan["pc_scan"][:2] == (4, 2), after_sql_replan

    assert not errors(_simple(conn, "CREATE TABLE pc_wire_other(z int4)"))
    _execute_ok(conn, "pc_point", params=(b"2",))
    _execute_ok(conn, "pc_point", params=(b"3",))
    m = _simple(conn, "EXECUTE pc_point(4)")
    assert not errors(m), errors(m)
    assert rows(m) and rows(m)[0].endswith(b"4"), rows(m)
    after_ddl = _plans(conn, "pc_point")
    assert after_ddl["pc_point"][:2] == (6, 0), after_ddl
    assert after_ddl["pc_point"][2] == before["pc_point"][2], (before, after_ddl)


def test_pg_prepared_statements_counts_unprepared_protocol_statements(conn):
    _drop(conn, "pc_unprep")
    conn.run_ok("CREATE TABLE pc_unprep(a int4)")
    conn.run_ok("INSERT INTO pc_unprep VALUES (1)")
    _parse_ok(conn, "pc_copy_out", "COPY pc_unprep TO STDOUT")
    _parse_ok(conn, "pc_empty", "")
    _parse_ok(
        conn,
        "pc_compound",
        "ALTER TABLE pc_unprep ADD COLUMN r float8 DEFAULT random()",
    )
    for _ in range(2):
        _execute_ok(conn, "pc_copy_out")
        _execute_ok(conn, "pc_empty")
    _execute_ok(conn, "pc_compound")
    conn.run_ok("ALTER TABLE pc_unprep ADD COLUMN u float8 DEFAULT random()")
    plans = _plans(conn, "pc_copy_out", "pc_empty", "pc_compound")
    assert {name: counts[:2] for name, counts in plans.items()} == {
        "pc_copy_out": (0, 2),
        "pc_empty": (2, 0),
        "pc_compound": (0, 1),
    }, plans
    assert not errors(_simple(conn, "DEALLOCATE ALL"))
    _drop(conn, "pc_unprep")


@pytest.mark.usefixtures("own_server")
def test_protocol_statement_plans_once_after_search_path_change(conn):
    conn.run_ok("CREATE TABLE pc_path(id int4 PRIMARY KEY, v int4)")
    conn.run_ok("INSERT INTO pc_path VALUES (1, 1)")
    _parse_ok(conn, "pc_path_point", "SELECT v FROM pc_path WHERE id = $1", oids=(23,))
    _execute_ok(conn, "pc_path_point", params=(b"1",))
    assert not errors(_simple(conn, "SET search_path = public, pg_catalog"))
    for _ in range(3):
        _execute_ok(conn, "pc_path_point", params=(b"1",))
    plans = _plans(conn, "pc_path_point")
    assert plans["pc_path_point"][:2] == (3, 1), plans


def test_replan_of_a_deallocated_statement_leaves_its_reused_name(conn):
    assert statuses(conn.run("BEGIN")) == ["T"]
    _parse_ok(conn, "rp_reused", "SELECT 1 AS v")
    conn.bind("rp_portal", "rp_reused")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    for sql in (
        "DEALLOCATE rp_reused",
        "PREPARE rp_reused AS SELECT 2 AS v",
        "CREATE TABLE rp_reused_epoch(a int4)",
    ):
        m = _simple(conn, sql)
        assert not errors(m), (sql, errors(m))
    conn.execute("rp_portal")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert [_data_row(row) for row in rows(m)] == [[b"1"]]
    m = _simple(conn, "EXECUTE rp_reused")
    assert not errors(m), errors(m)
    assert [_data_row(row) for row in rows(m)] == [[b"2"]]
    assert statuses(conn.run("ROLLBACK")) == ["I"]


def test_close_drops_protocol_statement_name(conn):
    _parse_ok(conn, "ns_closed", "select 1")
    conn.send("C", b"S" + _cstr("ns_closed"))
    conn.sync()
    assert not errors(conn.drain_to_ready())
    assert sqlstates(_simple(conn, "EXECUTE ns_closed")) == ["26000"]
    assert not errors(_simple(conn, "PREPARE ns_closed AS SELECT 2"))


def test_replanned_protocol_statement_keeps_its_name(conn):
    _drop(conn, "ns_replan")
    assert not errors(_simple(conn, "CREATE TABLE ns_replan(a int4)"))
    _parse_ok(conn, "ns_replanned", "SELECT * FROM ns_replan")
    assert not errors(conn.run("ALTER TABLE ns_replan ADD COLUMN b text"))
    assert _bind_sqlstates(conn, "ns_replanned") == []
    m = _simple(
        conn,
        "SELECT result_types FROM pg_prepared_statements"
        " WHERE name = 'ns_replanned'",
    )
    assert all_fields(m) == [b"{integer,text}"], all_fields(m)
    assert not errors(_simple(conn, "EXECUTE ns_replanned"))
    _drop(conn, "ns_replan")


def test_simple_query_ddl_replans_a_protocol_statement(conn):
    _drop(conn, "ns_simple_ddl")
    assert not errors(_simple(conn, "CREATE TABLE ns_simple_ddl(a int4)"))
    _parse_ok(conn, "ns_simple", "SELECT * FROM ns_simple_ddl")
    assert not errors(_simple(conn, "ALTER TABLE ns_simple_ddl ADD COLUMN b text"))
    conn.describe("S", "ns_simple")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), errors(m)
    assert [c[0] for c in row_description(m)] == ["a", "b"]
    _drop(conn, "ns_simple_ddl")


def test_deallocate_drops_unprepared_protocol_statements(conn):
    _drop(conn, "ns_unprep")
    assert not errors(_simple(conn, "CREATE TABLE ns_unprep(a int4)"))
    _parse_ok(conn, "ns_copy_in", "COPY ns_unprep FROM STDIN")
    _parse_ok(conn, "ns_copy_out", "COPY ns_unprep TO STDOUT")
    _parse_ok(conn, "ns_empty", "")
    _parse_ok(
        conn,
        "ns_compound",
        "ALTER TABLE ns_unprep ADD COLUMN r float8 DEFAULT random()",
    )
    m = _simple(
        conn,
        "SELECT name, statement, parameter_types, result_types"
        " FROM pg_prepared_statements WHERE NOT from_sql ORDER BY name",
    )
    assert not errors(m), errors(m)
    assert [_data_row(r) for r in rows(m)] == [
        [
            b"ns_compound",
            b"ALTER TABLE ns_unprep ADD COLUMN r float8 DEFAULT random()",
            b"{}",
            None,
        ],
        [b"ns_copy_in", b"COPY ns_unprep FROM STDIN", b"{}", None],
        [b"ns_copy_out", b"COPY ns_unprep TO STDOUT", b"{}", None],
        [b"ns_empty", b"", b"{}", None],
    ]
    assert sqlstates(_simple(conn, "PREPARE ns_copy_in AS SELECT 1")) == ["42P05"]
    assert sqlstates(_simple(conn, "EXECUTE ns_copy_out")) == ["0A000"]
    m = _simple(conn, "DEALLOCATE ns_copy_in")
    assert not errors(m), errors(m)
    assert tags(m) == [b"DEALLOCATE\x00"], tags(m)
    assert _bind_sqlstates(conn, "ns_copy_in") == ["26000"]
    assert not errors(_simple(conn, "DEALLOCATE ALL"))
    for name in ("ns_copy_out", "ns_empty", "ns_compound"):
        assert _bind_sqlstates(conn, name) == ["26000"], name
    _parse_ok(conn, "ns_empty", "")
    assert not errors(_simple(conn, "DISCARD ALL"))
    assert _bind_sqlstates(conn, "ns_empty") == ["26000"]
    _drop(conn, "ns_unprep")


def test_prepared_statement_names_are_case_sensitive(conn):
    _parse_ok(conn, "ns_case", "select 1")
    _parse_ok(conn, "NS_CASE", "select 2")
    for sql, value in (("EXECUTE Ns_Case", b"1"), ('EXECUTE "NS_CASE"', b"2")):
        m = _simple(conn, sql)
        assert not errors(m), (sql, errors(m))
        assert rows(m) and rows(m)[0].endswith(value), (sql, rows(m))
    _parse_ok(conn, "MixedCase", "select 3")
    assert sqlstates(_simple(conn, "EXECUTE mixedcase")) == ["26000"]


def test_sequence_sqlstates(conn):
    assert not errors(_simple(conn, "DROP SEQUENCE IF EXISTS ns_seq"))
    assert not errors(_simple(conn, "CREATE SEQUENCE ns_seq MAXVALUE 2"))
    assert sqlstates(_simple(conn, "SELECT currval('ns_seq')")) == ["55000"]
    assert not errors(_simple(conn, "SELECT nextval('ns_seq'), nextval('ns_seq')"))
    assert sqlstates(_simple(conn, "SELECT nextval('ns_seq')")) == ["2200H"]
    assert sqlstates(_simple(conn, "SELECT setval('ns_seq', 5)")) == ["22003"]
    assert not errors(_simple(conn, "DROP SEQUENCE ns_seq"))


def test_database_owner_membership_is_feature_not_supported(conn):
    assert not errors(_simple(conn, "DROP ROLE IF EXISTS ns_dor_member"))
    assert not errors(_simple(conn, "CREATE ROLE ns_dor_member"))
    assert sqlstates(_simple(conn, "GRANT pg_database_owner TO ns_dor_member")) == ["0A000"]
    assert sqlstates(_simple(conn, "GRANT ns_dor_member TO pg_database_owner")) == ["0A000"]
    assert not errors(_simple(conn, "DROP ROLE ns_dor_member"))


@pytest.mark.parametrize(
    "query",
    [
        "ALTER SERVER ns_no_server OWNER TO postgres",
        "DROP SERVER ns_no_server",
        "DROP SUBSCRIPTION ns_no_subscription",
        "DROP TEXT SEARCH DICTIONARY ns_no_dictionary",
    ],
)
def test_missing_object_is_undefined_object(conn, query):
    assert sqlstates(_simple(conn, query)) == ["42704"]


def test_deallocate_all_releases_protocol_statements(conn):
    handles = (
        "SELECT count(*) FROM sdb_prepared_statements()"
        " WHERE name LIKE 'sdb_prepared_%'"
    )
    _parse_ok(conn, "ns_release_a", "select 1")
    _parse_ok(conn, "ns_release_b", "select 2")
    assert all_fields(_simple(conn, handles)) == [b"2"]
    assert not errors(_simple(conn, "DEALLOCATE ALL"))
    assert all_fields(_simple(conn, handles)) == [b"0"]
    _parse_ok(conn, "ns_release_c", "select 3")
    assert not errors(conn.run("DEALLOCATE ALL"))
    assert all_fields(_simple(conn, handles)) == [b"1"]


_ESCAPE_HINT = "Escape string must be empty or one character."


@pytest.mark.parametrize(
    "query, sqlstate, message, hint",
    [
        ("SELECT 'abc' LIKE 'ab\\'", "22025",
         "LIKE pattern must not end with escape character", None),
        ("SELECT 'abc' ILIKE 'ab#' ESCAPE '#'", "22025",
         "LIKE pattern must not end with escape character", None),
        ("SELECT 'abc' LIKE 'a' ESCAPE '##'", "22025", "invalid escape string",
         _ESCAPE_HINT),
        ("SELECT 'abc' SIMILAR TO 'abc' ESCAPE '##'", "22025",
         "invalid escape string", _ESCAPE_HINT),
        ("SELECT 'abc' SIMILAR TO 'a\\\"b\\\"c\\\"d'", "2200C",
         "SQL regular expression may not contain more than two "
         "escape-double-quote separators", None),
    ],
)
def test_like_and_similar_to_escape_errors(conn, query, sqlstate, message, hint):
    m = conn.run(query)
    assert [(e["C"], e["M"], e.get("H")) for e in errors(m)] == [
        (sqlstate, message, hint)
    ]


@pytest.mark.parametrize(
    "query, message",
    [
        ("SELECT 'abc' ~ '('", "missing ): ("),
        ("SELECT 'abc' ~ p FROM (VALUES ('(')) AS t(p)", "missing ): ("),
        ("SELECT regexp_replace('abc', '(', 'x')", "missing ): ("),
        ("SELECT regexp_split_to_array('abc', '(')", "missing ): ("),
        ("SELECT substring('abc' from '(')", "missing ): ("),
        ("SELECT 'abc' SIMILAR TO '('", "missing ): (?s)^(?:(?:)$"),
        ("SELECT regexp_match('abc', '(')", "missing ): ("),
        ("SELECT COLUMNS('(') FROM (VALUES (1)) AS t(a)", "missing ): ("),
    ],
)
def test_invalid_regular_expression(conn, query, message):
    m = conn.run(query)
    assert [(e["C"], e["M"]) for e in errors(m)] == [
        ("2201B", "invalid regular expression: " + message)
    ]


@pytest.mark.parametrize(
    "definition, sqlstate",
    [
        ("split_by_pattern('(')", "2201B"),
        ("split_by_pattern('')", "22023"),
        ("split_by_pattern('a', group := 2)", "22023"),
        ("remove_stopwords(stopwords_path := '/nonexistent/drv_stopwords')", "F0000"),
        ("classify_text(model_location := '/nonexistent/drv_model.bin')", "F0000"),
        ("split_text_csv(',') | (lambda x: x || random()::text)", "42P17"),
        ("split_text_csv(',') | (lambda x: x || (SELECT 'a'))", "0A000"),
        ("split_text_csv(',') | (lambda x: no_such_fn(x))", "42P17"),
        ("split_text_csv(',') | (lambda x: upper(x) || y)", "42703"),
        ("split_text_csv(',') | filter_tokens(lambda x: length(x))", "42804"),
    ],
)
def test_text_search_dictionary_errors(conn, definition, sqlstate):
    m = conn.run(f"CREATE TEXT SEARCH DICTIONARY drv_bad_dictionary AS {definition}")
    assert [e["C"] for e in errors(m)] == [sqlstate]


def test_on_conflict_target_without_unique_key(conn):
    assert not errors(conn.run("DROP TABLE IF EXISTS drv_on_conflict"))
    assert not errors(
        conn.run("CREATE TABLE drv_on_conflict (id INT PRIMARY KEY, x INT)")
    )
    m = conn.run("INSERT INTO drv_on_conflict VALUES (1, 1) ON CONFLICT (x) DO NOTHING")
    assert [e["C"] for e in errors(m)] == ["42P10"]
    assert not errors(conn.run("DROP TABLE drv_on_conflict"))


def test_string_over_the_size_limit(conn):
    m = conn.run(
        "SELECT length(concat(r, r, r, r, r)) "
        "FROM (SELECT repeat('x', 1073741824) AS r) AS t"
    )
    assert [(e["C"], e["M"]) for e in errors(m)] == [
        ("54000", "Cannot create a string of size: '5368709120', the maximum "
                  "supported string size is: '4294967295'")
    ]


def _int4_array(dims, values):
    payload = struct.pack("!iii", len(dims), 0, 23)
    for size in dims:
        payload += struct.pack("!ii", size, 1)
    for value in values:
        payload += struct.pack("!ii", 4, value)
    return payload


@pytest.mark.parametrize(
    "dims, values, expected",
    [([2], [7, 9], b"2"), ([3, 0], [], b"0"), ([0x7FFFFFFF, 0], [], b"0")],
)
def test_int4_array_binary_param(conn, dims, values, expected):
    conn.parse("", "select cardinality($1::int4[])", oids=(1007,))
    conn.bind("", "", params=(_int4_array(dims, values),), formats=(1,))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert "E" not in types(m), errors(m)
    assert first_field(m) == expected


@pytest.mark.parametrize("dims", [[0x7FFFFFFF], [0x10000, 0x10000]])
def test_int4_array_binary_param_with_more_elements_than_bytes(conn, dims):
    conn.parse("", "select cardinality($1::int4[])", oids=(1007,))
    conn.bind("", "", params=(_int4_array(dims, [1]),), formats=(1,))
    conn.execute("")
    conn.sync()
    m = conn.drain_to_ready()
    assert errors(m), m
    conn.run_ok("select 1")


def test_xact_start_is_the_start_of_each_statements_transaction(conn):
    activity = ("FROM pg_stat_activity WHERE pid = pg_backend_pid()")
    assert not errors(_simple(conn, "BEGIN"))
    assert not errors(_simple(conn, "SELECT pg_sleep(0.3)"))
    msgs = _simple(conn, "COMMIT; SELECT now() = xact_start AS current " + activity)
    assert not errors(msgs), errors(msgs)
    assert all_fields(msgs) == [b"t"]
    assert not errors(_simple(conn, "BEGIN"))
    assert errors(_simple(conn, "SELECT 1/0"))
    msgs = _simple(
        conn, "ROLLBACK; SELECT state, now() = xact_start AS current " + activity)
    assert not errors(msgs), errors(msgs)
    assert all_fields(msgs) == [b"active", b"t"]


def test_a_statement_of_a_simple_query_parses_with_the_settings_the_statements_before_it_set(conn):
    msgs = _simple(conn, "SET integer_division = true; SELECT 2 / 4")
    assert not errors(msgs), errors(msgs)
    assert all_fields(msgs) == [b"0"]


@pytest.mark.parametrize(
    "query, position",
    [
        ("SELECT 1, - - ~ 'a'::BIT;", "13"),
        ("SELECT 1, - @ 'a'::BIT;", "13"),
        ("SELECT 1, - - @ - 'a'::BIT;", "17"),
        ("SELECT * FROM (SELECT 1 a, 2 b) t PIVOT (sum(b) FOR a IN (1, 1))", "42"),
        ("CREATE VIEW error_position_v AS SELECT * FROM (SELECT 1 a, 2 b) t PIVOT (sum(b) FOR a IN (1, 1))", "74"),
        ("COPY (SELECT * FROM (SELECT 1 a, 2 b) t PIVOT (sum(b) FOR a IN (1, 1))) TO STDOUT", "48"),
        ("SELECT * FROM (SELECT 1 a, 2 b) t UNPIVOT (val FOR n IN (missing))", "44"),
        ("CREATE VIEW error_position_v AS SELECT * FROM (SELECT 1 a, 2 b) t UNPIVOT (val FOR n IN (missing))", "76"),
        ("COPY (SELECT * FROM (SELECT 1 a, 2 b) t UNPIVOT (val FOR n IN (missing))) TO STDOUT", "50"),
        ("SELECT );", "8"),
        ("PREPARE p AS SELECT );", "21"),
        ("/* \u00e9 */ SELECT );", "16"),
        ("PREPARE p AS /* \u00e9 */ SELECT );", "29"),
        ("SELECT\u00a0);", "8"),
        ("PREPARE p AS SELECT\u00a0);", "21"),
        ("/* \u00e9 */ SELECT\u00a0);", "16"),
        ("PREPARE p AS /* \u00e9 */ SELECT\u00a0);", "29"),
        ("SELECT\u2003);", "8"),
        ("PREPARE p AS SELECT\u2003);", "21"),
        ("/* \u00e9 */ SELECT\u2003);", "16"),
        ("PREPARE p AS /* \u00e9 */ SELECT\u2003);", "29"),
        ("SELECT\u00a0\u2003);", "9"),
        ("PREPARE p AS SELECT\u00a0\u2003);", "22"),
        ("/* \u00e9 */ SELECT\u00a0\u2003);", "17"),
        ("PREPARE p AS /* \u00e9 */ SELECT\u00a0\u2003);", "30"),
        ("/* \U0001f600 */ SELECT nocol", "16"),
        ("SELECT '\u00e9', nocol", "13"),
        ("CREATE VIEW \u00e9 AS SELECT nocol", "25"),
        ("COPY (SELECT '\u00e9', nocol) TO STDOUT", "19"),
        ("SELECT * FROM nosuch(1)", "15"),
        ("SELECT * FROM pg_catalog.nosuch(1)", "15"),
        ("SELECT * FROM (SELECT 1) t, LATERAL nosuch(1)", "37"),
        ("SELECT * FROM (SELECT 1) t CROSS JOIN nosuch(1)", "39"),
        ("CREATE VIEW error_position_v AS SELECT * FROM nosuch(1)", "47"),
        ("CALL nosuch(1)", "6"),
        ("CALL pg_catalog.nosuch(1)", "6"),
        ("SELECT a.b 1", "12"),
        ("SELECT a.b.c 1", "14"),
        ("SELECT a.select 1", "17"),
        ("SELECT a.left 1", "15"),
        ("SELECT left.x 1", "12"),
        ("SELECT * FROM left.x 1", "19"),
        ("SELECT a.b.c(1) 2", "17"),
        ("SELECT a.b[1 2]", "14"),
        ("SELECT a.b FROM t.u.v 1", "23"),
        ("CREATE TABLE a.b c.d", "18"),
        ("SELECT 1::float(0)", "17"),
    ],
)
def test_an_error_position_is_the_one_based_character_offset_of_its_token(conn, query, position):
    assert [error.get("P") for error in errors(conn.run(query))] == [position]
    assert [error.get("P") for error in errors(_simple(conn, query))] == [position]


def test_an_error_position_counts_the_characters_of_the_whole_simple_query(conn):
    msgs = _simple(conn, "SELECT '\u00e9'; SELECT nocol")
    assert [error.get("P") for error in errors(msgs)] == ["20"]


def test_unicode_spaces_around_a_statement_belong_neither_to_it_nor_to_its_names(conn):
    msgs = _simple(conn, "SELECT 1;\u00a0\u2003SELECT current_query();")
    assert not errors(msgs), errors(msgs)
    assert [first_field([("D", row)]) for row in rows(msgs)] == [b"1", b"SELECT current_query();"]
    conn.parse("", "SELECT 42\u00a0")
    conn.describe("S", "")
    conn.sync()
    for msgs in (conn.drain_to_ready(), _simple(conn, "SELECT 42\u00a0")):
        assert not errors(msgs), errors(msgs)
        assert [name for name, *_ in row_description(msgs)] == ["?column?"]


def test_an_error_after_copy_from_stdin_has_its_position_in_the_simple_query(conn):
    conn.run_ok("CREATE TEMP TABLE error_position_copy (\"\u00e9\" INT)")
    conn.send("Q", _cstr("COPY error_position_copy (\"\u00e9\") FROM STDIN; SELECT nocol"))
    conn.send("d", b"1\n")
    conn.send("c")
    msgs = conn.drain_to_ready()
    assert [error.get("P") for error in errors(msgs)] == ["51"]


def test_an_execute_that_plans_again_reports_the_position_in_the_statement(conn):
    conn.run_ok("CREATE TEMP TABLE error_position_replan (a INT, b INT)")
    conn.parse("replan", "/* \u00e9 */ SELECT '\u00e9', a, b FROM error_position_replan")
    conn.sync()
    msgs = conn.drain_to_ready()
    assert not errors(msgs), errors(msgs)
    conn.run_ok("ALTER TABLE error_position_replan DROP COLUMN b")
    for run in (lambda: conn.bind("", "replan"), lambda: conn.describe("S", "replan")):
        run()
        conn.sync()
        assert [error.get("P") for error in errors(conn.drain_to_ready())] == ["24"]


def test_text_parameters_take_postgres_input_forms(conn):
    conn.parse(
        "input_forms",
        "SELECT $1::bool, $2::bool, $3::date, $4::date, $5::time, "
        "$6::timestamptz::text",
    )
    conn.bind(
        "",
        "input_forms",
        params=(
            b"TRUE",
            b" on ",
            b"2004-02-01 00:00:00",
            b"20240102",
            b"07:08:09+00",
            b"2026-10-10 09:55:01.123 +00:00",
        ),
    )
    conn.execute("")
    conn.sync()
    msgs = conn.drain_to_ready()
    assert not errors(msgs), errors(msgs)
    assert all_fields(msgs) == [
        b"t",
        b"t",
        b"2004-02-01",
        b"2024-01-02",
        b"07:08:09",
        b"2026-10-10 09:55:01.123+00",
    ]


def parameter_oids(msgs):
    """ParameterDescription ('t') parameter type OIDs."""
    for t, p in msgs:
        if t == "t":
            (n,) = struct.unpack("!H", p[:2])
            return list(struct.unpack(f"!{n}I", p[2 : 2 + 4 * n]))
    return None


def run_params(conn, query, params, formats=()):
    conn.parse("", query)
    conn.describe("S", "")
    conn.bind("", "", params=params, formats=formats)
    conn.execute("")
    conn.sync()
    return conn.drain_to_ready()


@pytest.fixture()
def domain_table(conn):
    conn.run_ok("drop table if exists pw_dom_t")
    conn.run_ok("drop domain if exists pw_dom_nn")
    conn.run_ok("drop domain if exists pw_dom_pos")
    conn.run_ok("create domain pw_dom_pos as int4 check (value > 0)")
    conn.run_ok("create domain pw_dom_nn as int4 not null")
    conn.run_ok(
        "create table pw_dom_t (id int4, v pw_dom_pos, n pw_dom_nn, a pw_dom_pos[])"
    )
    yield
    conn.run("drop table if exists pw_dom_t")
    conn.run("drop domain if exists pw_dom_nn")
    conn.run("drop domain if exists pw_dom_pos")


@pytest.mark.parametrize(
    "query, params, formats, sqlstate",
    [
        ("insert into pw_dom_t (id, v, n) values ($1, $2, $3)",
         (b"1", b"-1", b"5"), (), "23514"),
        ("insert into pw_dom_t (id, v, n) values ($1, $2, $3)",
         (b"1", b"3", None), (), "23502"),
        ("insert into pw_dom_t (id, a, n) values ($1, $2, 1)",
         (b"1", b"{1,-1}"), (), "23514"),
        ("insert into pw_dom_t (id, v, n) values (1, $1, 1)",
         (struct.pack("!i", -1),), (1,), "23514"),
        ("update pw_dom_t set v = $1", (b"-7",), (), "23514"),
        ("select $1::pw_dom_pos", (b"-1",), (), "23514"),
        ("select $1::pw_dom_pos", (struct.pack("!i", -1),), (1,), "23514"),
        ("select $1::pw_dom_nn", (None,), (), "23502"),
        ("select $1::pw_dom_pos[]", (b"{1,-1}",), (), "23514"),
    ],
)
def test_domain_parameter_is_checked(conn, domain_table, query, params, formats,
                                     sqlstate):
    # A parameter written to a domain column or cast to the domain is checked
    # against the domain, whatever the format: PG rejects it at Bind, serenedb
    # when it casts the value or the table checks the row.
    conn.run_ok("insert into pw_dom_t (id, v, n) values (0, 1, 1)")
    m = run_params(conn, query, params, formats)
    assert sqlstates(m) == [sqlstate], errors(m)
    count = first_field(conn.run_ok("select count(*) from pw_dom_t where v > 0"))
    assert count == b"1"


def test_domain_parameter_accepts_valid_values(conn, domain_table):
    m = run_params(
        conn,
        "insert into pw_dom_t (id, v, n, a) values ($1, $2, $3, $4)",
        (b"1", b"4", b"5", b"{1,2}"),
    )
    assert not errors(m), errors(m)
    fields = all_fields(conn.run_ok("select v, n, a from pw_dom_t"))
    assert fields == [b"4", b"5", b"{1,2}"]


def test_domain_parameter_and_column_oids(conn, domain_table):
    # ParameterDescription and RowDescription send the base type of a domain and
    # the base's array type for an array of it (PG names the domain in
    # ParameterDescription and sends the domain's own array type).
    m = run_params(
        conn,
        "insert into pw_dom_t (id, v, n, a) values ($1, $2, $3, $4)",
        (b"1", b"4", b"5", b"{1}"),
    )
    assert parameter_oids(m) == [23, 23, 23, 1007]
    m = run_params(conn, "select v, a from pw_dom_t", ())
    assert [(name, oid) for name, oid, _ in row_description(m)] == [
        ("v", 23),
        ("a", 1007),
    ]


def test_domain_parameter_error_aborts_the_transaction(conn, domain_table):
    conn.run_ok("begin")
    m = run_params(conn, "insert into pw_dom_t (id, v, n) values (1, $1, 1)", (b"-1",))
    assert sqlstates(m) == ["23514"]
    assert statuses(m)[-1] == "E"
    m = conn.run("select 1")
    assert sqlstates(m) == ["25P02"]
    conn.run_ok("rollback")


def _origins(conn, query):
    conn.parse("", query)
    conn.describe("S")
    conn.sync()
    m = conn.drain_to_ready()
    assert not errors(m), (query, errors(m))
    return [column[:3] for column in described_columns(m)]


def test_columns_name_the_relation_they_come_from(conn):
    conn.run_ok("DROP TABLE IF EXISTS rd_origin CASCADE")
    conn.run_ok("CREATE TABLE rd_origin (id int4 PRIMARY KEY, n text)")
    conn.run_ok("CREATE VIEW rd_origin_view AS SELECT n, id FROM rd_origin")
    table = int(first_field(conn.run_ok("SELECT 'rd_origin'::regclass::oid")))
    view = int(first_field(conn.run_ok("SELECT 'rd_origin_view'::regclass::oid")))
    assert _origins(conn, "SELECT n, id AS key, id + 1 AS next FROM rd_origin") == [
        ("n", table, 2),
        ("key", table, 1),
        ("next", 0, 0),
    ]
    assert _origins(
        conn,
        "SELECT s.id, count(*) AS c"
        " FROM (SELECT * FROM rd_origin ORDER BY n) s GROUP BY s.id",
    ) == [("id", table, 1), ("c", 0, 0)]
    assert _origins(conn, "SELECT * FROM rd_origin_view") == [
        ("n", view, 1),
        ("id", view, 2),
    ]
    assert _origins(
        conn, "INSERT INTO rd_origin VALUES (1, 'a') RETURNING n, id"
    ) == [("n", table, 2), ("id", table, 1)]
    assert _origins(conn, "SELECT ctid FROM rd_origin") == [("ctid", table, -1)]
    assert _origins(conn, "SELECT relname FROM pg_class") == [("relname", 1259, 2)]
    conn.run_ok("DROP TABLE rd_origin CASCADE")


def test_distinct_columns_name_the_table_they_come_from(conn):
    conn.run_ok("DROP TABLE IF EXISTS rd_distinct")
    conn.run_ok("CREATE TABLE rd_distinct (c int4, a int4, b text)")
    table = int(first_field(conn.run_ok("SELECT 'rd_distinct'::regclass::oid")))
    columns = [("a", table, 2), ("b", table, 3)]
    for query in (
        "SELECT DISTINCT a, b FROM rd_distinct",
        "SELECT DISTINCT ON (a) a, b FROM rd_distinct",
        "SELECT DISTINCT ON (a) a, b FROM rd_distinct ORDER BY a, c",
    ):
        assert _origins(conn, query) == columns, query
    conn.run_ok("DROP TABLE rd_distinct")
