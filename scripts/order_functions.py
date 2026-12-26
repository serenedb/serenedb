from __future__ import annotations

import collections
import ctypes
import errno
import functools
import itertools
import multiprocessing
import os
import pathlib
import platform
import re
import shutil
import signal
import socket
import ssl
import struct
import subprocess
import sys
import time
import zlib
from collections.abc import Callable, Iterable
from concurrent import futures
from multiprocessing import connection
from typing import NoReturn

from embed_docs_index import (ELF_HEADER, PROGRAM_HEADER, PT_LOAD,
                              SECTION_HEADER)

TESTS = pathlib.Path(__file__).resolve().parents[1] / "tests/sqllogic"
sys.path.append(str(TESTS))
from generated import generate  # noqa: E402

Test = tuple[str, Callable[["Server"], None]]
Sample = tuple[str, list[int]]

EXAMPLES = TESTS / "sdb/pg/site_docs"
COMMON_TESTS = [TESTS / test for test in (
    "sdb/pg/system/catalog_client_shapes.test",
    "sdb/pg/system/catalog_introspection.test",
    "sdb/pg/system/explorer_queries.test",
    "sdb/pg/simple/search_table_sorted_transaction_flush.test",
    "generators/sdb/pg/simple/search_table_codec_types.py",
    "generators/any/pg/system/catalog_conformance.py",
)]
QUERIES = {
    "tpch": ("CALL dbgen(sf := 0.2)",
             *(f"PRAGMA tpch({query})" for query in range(1, 23))),
    "tpcds": ("CALL dsdgen(sf := 0.1, overwrite := true)",
              *(f"PRAGMA tpcds({query})" for query in range(1, 100))),
    "large": (
        "CREATE TABLE large WITH (compaction_interval = 0) AS SELECT (hash(i) "
        "% 3000000)::int AS k, 'user number ' || hash(i) % 100000 AS t FROM "
        "generate_series(1, 5000000) g(i)",
        "CHECKPOINT",
        "SELECT k, count(*) AS n FROM large GROUP BY k ORDER BY n DESC "
        "LIMIT 10",
        "SELECT t, count(*) AS n, count(DISTINCT k) FROM large GROUP BY t "
        "ORDER BY n DESC LIMIT 10",
        "SELECT k, t, count(*) AS n FROM large GROUP BY k, t ORDER BY n DESC "
        "LIMIT 10",
        "SELECT k, t, count(*) FROM large GROUP BY k, t LIMIT 10",
        "SELECT count(DISTINCT k), count(DISTINCT t) FROM large",
        "SELECT t FROM large WHERE t <> '' ORDER BY t LIMIT 10"),
}
VALUES = {
    "int4": "1", "int2": "2", "int8": "3", "oid": "4", "bool": "true",
    "float4": "0.5", "float8": "1.5", "numeric(10, 2)": "2.25",
    "text": "a text", "varchar": "short", "bytea": r"\x00ff",
    "date": "2026-01-02", "time": "03:04:05",
    "timestamp": "2026-01-02 03:04:05", "timestamptz": "2026-01-02 03:04:05+00",
    "interval": "1 day", "uuid": "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
    "json": '{"a": 1}', "jsonb": '{"a": [1]}', "int4[]": "{1,2}",
    "int8[]": "{3,4}", "float4[]": "{0.5,1.5}", "text[]": "{a,b}",
    "oid[]": "{5,6}", '"char"': "c",
}
VARIANT = re.compile(
    r"(\d+)([A-Za-z]*?)(Avx512|512|Wide|Vnni|Sve|Dotprod|haswell|icelake)"
    r"|_(?:avx512|avx2?|amx|bf16|evex512|evex|v?pclmulqdq|vnni|rtm|sve|generic)"
    r"|(?<=MultipleStreamsI)\w+?(?=EE)|(?<=_on_first_use)\w+"
    r"|(?<=Lj)\d+(?=E)")
TIME_LIMIT = 10 * 60
TABLE = "SdbStartTable"
LOADER = "RemapExecutable"
TABLE_BLOCKS = 1020
LINKS = 3
LEAST_SHARE_OF_STARTS = 1 / 8
BLOCK = 128 << 10
HUGE_PAGE = 2 << 20
FAULT_AROUND = 64 << 10
PAGE = os.sysconf("SC_PAGE_SIZE")

SSL_REQUEST = 80877103
PROTOCOL = 3 << 16

SYMBOL = struct.Struct("<IBBHQQ")
PF_X = 1
SHT_SYMTAB = 2
STT_NOTYPE = 0
STT_FUNC = 2
STT_GNU_IFUNC = 10

PTRACE_TRACEME = 0
PTRACE_CONT = 7
PTRACE_SETOPTIONS = 0x4200
PTRACE_GETREGSET = 0x4204
PTRACE_SETREGSET = 0x4205
PTRACE_O_TRACECLONE = 1 << 3
PTRACE_O_EXITKILL = 1 << 20
NT_PRSTATUS = 1
WALL = 0x40000000
PR_SET_PDEATHSIG = 1
PR_SET_SECCOMP = 22
PR_SET_NO_NEW_PRIVS = 38
SECCOMP_MODE_FILTER = 2
SECCOMP_RET_ERRNO = 0x50000
SECCOMP_RET_ALLOW = 0x7fff0000

libc = ctypes.CDLL(None, use_errno=True)
libc.ptrace.argtypes = [ctypes.c_long, ctypes.c_long, ctypes.c_void_p,
                        ctypes.c_void_p]
libc.ptrace.restype = ctypes.c_long


class Registers(ctypes.Structure):
    _fields_ = [("base", ctypes.c_void_p), ("size", ctypes.c_size_t)]


class Filter(ctypes.Structure):
    _fields_ = [("steps", ctypes.c_ushort), ("code", ctypes.c_char_p)]


def fail(reason: str) -> NoReturn:
    raise SystemExit(f"order_functions.py: {reason}; -DSDB_ORDER_FUNCTIONS=OFF "
                     "links serenedb without the training run")


class Elf:
    def __init__(self, path: pathlib.Path) -> None:
        self.path = path
        self.data = data = path.read_bytes()
        _, *_, phoff, shoff, _, _, _, phnum, _, shnum, shstrndx = \
            ELF_HEADER.unpack_from(data)
        programs = [program for program in PROGRAM_HEADER.iter_unpack(
            data[phoff:phoff + phnum * PROGRAM_HEADER.size])
                    if program[0] == PT_LOAD]
        self.alignment = max(alignment for *_, alignment in programs)
        self.segments = [(flags, offset, address, size)
                         for _, flags, offset, address, _, size, _, _
                         in programs]
        self.base = self.segments[0][2]
        _, self.code_offset, self.code, self.code_size = next(
            segment for segment in self.segments if segment[0] & PF_X)
        sections = list(SECTION_HEADER.iter_unpack(
            data[shoff:shoff + shnum * SECTION_HEADER.size]))
        names = sections[shstrndx][4]
        self.text = next(range(address, address + size)
                         for name, _, _, address, _, size, *_ in sections
                         if data.startswith(b".text\0", names + name))
        symbols = next(section for section in sections
                       if section[1] == SHT_SYMTAB)
        names = sections[symbols[6]][4]
        self.functions: dict[int, list[str]] = {}
        self.sizes: dict[int, int] = {}
        for at, info, _, _, address, size in SYMBOL.iter_unpack(
                data[symbols[4]:symbols[4] + symbols[5]]):
            name = data[names + at:data.index(b"\0", names + at)].decode()
            if name == TABLE:
                self.table = address
            elif (info & 15 in (STT_NOTYPE, STT_FUNC, STT_GNU_IFUNC)
                  and 0 <= address - self.code < self.code_size
                  and not name.startswith("$")):
                self.functions.setdefault(address, []).append(name)
                self.sizes[address] = max(size, self.sizes.get(address, 1))
        self.breakpoints = bytearray(
            data[self.code_offset:self.code_offset + self.code_size])
        for function in self.functions:
            at = function - self.code
            self.breakpoints[at:at + len(BREAKPOINT)] = BREAKPOINT

    def offset(self, address: int) -> int:
        return next(address - start + offset for _, offset, start, size
                    in self.segments if start <= address < start + size)

    @functools.cached_property
    def families(self) -> dict[int, list[list[int]]]:
        named = collections.defaultdict(list)
        families = collections.defaultdict(list)
        for function, names in self.functions.items():
            for name in names:
                family = named[VARIANT.sub(
                    lambda found: f"{int(found[1]) - len(found[3])}{found[2]}"
                    if found[1] else "", name)]
                family.append(function)
                families[function].append(family)
        return families

    def with_variants(self, places: list[int]) -> list[int]:
        return list(dict.fromkeys(
            variant for place in places for variant in (
                place, *itertools.chain(*self.families.get(place, [])))))


def run_traced(program: Callable[[], object]) -> int:
    pid = os.fork()
    if pid == 0:
        try:
            if libc.ptrace(PTRACE_TRACEME, 0, None, None) == 0:
                program()
        finally:
            os._exit(1)
    if not os.WIFSTOPPED(os.waitpid(pid, 0)[1]):
        fail("a program cannot be traced here (ptrace)")
    return pid


class Client:
    def __init__(self, server: Server, database: str = "postgres",
                 family: int = socket.AF_INET) -> None:
        self.socket = socket.socket(family)
        self.socket.connect(server.addresses[family])
        self.input: list[bytes] = []
        options = f"user\0postgres\0database\0{database}\0client_encoding\0UTF8\0"
        if family == socket.AF_INET:
            self._send((b"", struct.pack("!I", SSL_REQUEST)))
            if self.socket.recv(1) == b"S":
                self.socket = ssl._create_unverified_context().wrap_socket(
                    self.socket)
        else:
            options += "application_name\0psql\0"
        self.replies = self.socket.makefile("rb")
        self._send((b"", struct.pack("!I", PROTOCOL) + options.encode() +
                    b"\0"))
        self._wait()

    def run(self, sql: str) -> list[bytes]:
        self._send((b"Q", sql.encode() + b"\0"))
        return self._wait()

    def prepare(self, sql: str, name: str = "",
                types: bytes = bytes(2)) -> list[bytes]:
        self._send((b"C", f"S{name}\0".encode()),
                   (b"P", f"{name}\0{sql}\0".encode() + types),
                   (b"D", f"S{name}\0".encode()), (b"S", b""))
        return self._wait()

    def execute(self, values: bytes = bytes(2), binary: bool = False,
                name: str = "") -> list[bytes]:
        form = struct.pack("!2H", 1, binary)
        self._send((b"B", f"\0{name}\0".encode() + form + values + form),
                   (b"D", b"P\0"), (b"E", bytes(5)), (b"S", b""))
        return self._wait()

    def close(self) -> None:
        self.replies.close()
        self.socket.close()

    def _send(self, *messages: tuple[bytes, bytes]) -> None:
        self.socket.sendall(b"".join(
            kind + struct.pack("!I", len(body) + 4) + body
            for kind, body in messages))

    def _wait(self) -> list[bytes]:
        rows = []
        kind = b""
        while kind != b"Z":
            head = self.replies.read(5)
            if len(head) < 5:
                raise ConnectionError("the server closed the connection")
            kind = head[:1]
            body = self.replies.read(int.from_bytes(head[1:], "big") - 4)
            if kind == b"G":
                self._send(*((b"d", part) for part in self.input), (b"c", b""))
            elif kind in (b"D", b"d", b"t"):
                rows.append(body)
        return rows


class Server:
    def __init__(self, elf: Elf, work: pathlib.Path,
                 tests: Iterable[Test] = (),
                 stop: signal.Signals = signal.SIGTERM, data: str = "data",
                 constants: bool = False) -> None:
        self.elf = elf
        self.work = work
        self.data = data
        self.calls: list[int] = []
        self.samples: list[Sample] = []
        self.constants = constants
        self.mapped = b""
        self.running = True
        self.late = False
        port = socket.socket()
        port.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        port.bind(("127.0.0.1", 0))
        self.addresses = {socket.AF_INET: port.getsockname()}
        self.pid = run_traced(self._exec)
        self.addresses[socket.AF_UNIX] = f"/proc/{self.pid}/cwd/.s.PGSQL.1"
        libc.ptrace(PTRACE_SETOPTIONS, self.pid, None,
                    PTRACE_O_TRACECLONE | PTRACE_O_EXITKILL)
        self.memory = os.open(f"/proc/{self.pid}/mem", os.O_RDWR)
        self.pagemap = os.open(f"/proc/{self.pid}/pagemap", os.O_RDONLY)
        os.pwrite(self.memory, elf.breakpoints, elf.code)
        signal.signal(signal.SIGALRM, self._give_up)
        signal.alarm(TIME_LIMIT)
        with futures.ThreadPoolExecutor(1) as pool:
            client = pool.submit(self._use, tests, stop)
            try:
                libc.ptrace(PTRACE_CONT, self.pid, None, None)
                self._follow()
            finally:
                if self.running:
                    os.kill(self.pid, signal.SIGKILL)
                    self.running = False
        signal.alarm(0)
        os.close(self.memory)
        os.close(self.pagemap)
        port.close()
        try:
            client.result()
        except OSError as error:
            if not self.late or not self.samples:
                fail(f"the training run failed ({error}): "
                     + (work / "log").read_text()[-1000:])

    def _give_up(self, *_: object) -> None:
        self.late = True
        os.kill(self.pid, signal.SIGKILL)
        print("order_functions.py: a server of the training was stopped after "
              f"{TIME_LIMIT // 60} minutes; what it called until then counts",
              file=sys.stderr)

    def _exec(self) -> None:
        os.chdir(self.work)
        os.dup2(os.open("log", os.O_WRONLY | os.O_CREAT | os.O_APPEND), 1)
        os.dup2(1, 2)
        steps = ((0x20, 0, 0, 0), (0x15, 0, 1, SYS_CONNECT),
                 (0x06, 0, 0, SECCOMP_RET_ERRNO | errno.ENETUNREACH),
                 (0x06, 0, 0, SECCOMP_RET_ALLOW))
        code = b"".join(struct.pack("<HBBI", *step) for step in steps)
        libc.prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0)
        libc.prctl(PR_SET_SECCOMP, SECCOMP_MODE_FILTER,
                   ctypes.byref(Filter(len(steps), code)))
        host, port = self.addresses[socket.AF_INET]
        pathlib.Path("serened.conf").write_text("\n".join([
            f"--server_directory={self.data}", "--remap_executable=false",
            f"--listen=postgres://{host}:{port},"
            "postgres:///proc/self/cwd?port=1",
            "--log_level=info", "--log_storage=stdout",
            *(["--auth_timeout=30s", f"--cpu_threads={os.cpu_count()}"]
              if os.path.exists(self.data) else []),
            *(f"--tls_{file}=tls.pem" for file in ("cert", "key")
              if os.path.exists("tls.pem"))]))
        os.execve(self.elf.path, ["serened", "--flagfile=serened.conf"],
                  {**os.environ, "HOME": str(self.work)})

    def _use(self, tests: Iterable[Test], stop: signal.Signals) -> None:
        sent = signal.SIGKILL
        try:
            while True:
                try:
                    client = Client(self)
                    break
                except ConnectionRefusedError:
                    if not self.running:
                        raise
                    time.sleep(0.01)
            client.run("SELECT 1")
            client.run("SELECT * FROM missing")
            client.close()
            self.samples.append(("start", self.calls.copy()))
            for group, run in tests:
                called, self.calls = self.calls, []
                self.samples.append((group, self.calls))
                for place in called:
                    if place in self.elf.functions:
                        os.pwrite(self.memory, BREAKPOINT, place)
                run(self)
            sent = stop
        finally:
            if self.running:
                os.kill(self.pid, sent)

    def _follow(self) -> None:
        elf = self.elf
        values = (ctypes.c_uint64 * 64)()
        registers = Registers(ctypes.addressof(values), 0)
        while True:
            thread, status = os.waitpid(-1, WALL)
            if not os.WIFSTOPPED(status):
                if thread == self.pid:
                    self.running = False
                    return
                continue
            sent = os.WSTOPSIG(status)
            if sent == signal.SIGTRAP and status >> 16 == 0:
                registers.size = ctypes.sizeof(values)
                libc.ptrace(PTRACE_GETREGSET, thread, NT_PRSTATUS,
                            ctypes.byref(registers))
                function = values[PROGRAM_COUNTER] - SKIPPED
                if function in elf.functions:
                    at = function - elf.code + elf.code_offset
                    os.pwrite(self.memory, elf.data[at:at + len(BREAKPOINT)],
                              function)
                    values[PROGRAM_COUNTER] = function
                    libc.ptrace(PTRACE_SETREGSET, thread, NT_PRSTATUS,
                                ctypes.byref(registers))
                    if self.constants and not self.samples:
                        self._look_at_constants()
                    self.calls.append(function)
            if sent in (signal.SIGTRAP, signal.SIGSTOP):
                sent = 0
            libc.ptrace(PTRACE_CONT, thread, None, sent)

    def _look_at_constants(self) -> None:
        _, _, start, size = self.elf.segments[0]
        mapped = os.pread(self.pagemap, (size // PAGE + 1) * 8,
                          start // PAGE * 8)
        if mapped == self.mapped:
            return
        step = FAULT_AROUND // PAGE * 8
        for at in range(0, len(mapped), step):
            if (any(entry & 0x80 for entry in mapped[at + 7:at + step:8])
                    and not any(entry & 0x80 for entry
                                in self.mapped[at + 7:at + step:8])):
                self.calls.append(start + at // step * FAULT_AROUND)
        self.mapped = mapped


def run_test(server: Server, path: pathlib.Path, text: str) -> None:
    database = f"example{zlib.crc32(str(path).encode())}"
    directory = server.work / database
    directory.mkdir(exist_ok=True)
    client = Client(server)
    client.run(f"CREATE DATABASE {database}")
    session = Client(server, database, socket.AF_UNIX)
    session.run("SET statement_timeout = '60s'")
    for block in re.split(r"\n\s*\n", text):
        lines = [line for line in block.splitlines()
                 if not line.startswith("#")]
        while lines and not re.match(r"(statement|query)\b", lines[0]):
            lines.pop(0)
        sql = "\n".join(lines[1:]).split("\n----")[0]
        sql = re.sub(r"\$\{?__DATABASE__\}?", database, sql)
        sql = sql.replace("${__TEST_DIR__}", str(directory))
        if sql and "${" not in sql:
            session.run(sql)
    session.close()
    client.close()


def fields(values: Iterable[str]) -> bytes:
    encoded = [value.encode() for value in values]
    return b"".join([struct.pack("!H", len(encoded)), *(
        struct.pack("!I", len(value)) + value for value in encoded)])


def run_like_a_driver(server: Server) -> None:
    client = Client(server)
    columns = ", ".join(f"c{at} {kind}" for at, kind in enumerate(VALUES, 1))
    places = ", ".join(f"${at}" for at in range(1, len(VALUES) + 1))
    insert = f"INSERT INTO typed VALUES ({places})"
    client.run("DROP TABLE IF EXISTS typed")
    client.run(f"CREATE TABLE typed ({columns})")
    types = client.prepare(insert)[0]
    client.execute(fields(VALUES.values()))
    client.prepare(insert, types=types)
    client.execute(fields(VALUES.values()))
    client.prepare("SELECT * FROM typed")
    client.execute()
    row = client.execute(binary=True)[0]
    client.prepare(insert, types=types)
    client.execute(row, binary=True)
    client.run("INSERT INTO typed SELECT typed.* REPLACE (i AS c1) FROM typed, "
               "generate_series(1, 5000) g(i)")
    for form in ("text", "csv", "binary"):
        client.input = client.run(f"COPY typed TO STDOUT (FORMAT {form})")
        client.run(f"COPY typed FROM STDIN (FORMAT {form})")
    for sql in ("BEGIN", "SHOW TRANSACTION ISOLATION LEVEL",
                "SELECT * FROM typed WHERE c1 = $1",
                "UPDATE typed SET c9 = 'other' WHERE c1 = $1",
                "DELETE FROM typed WHERE c1 = $1", "COMMIT",
                "BEGIN", "SELECT c9::int + $1 FROM typed", "SELECT 1",
                "ROLLBACK", "SHOW missing", "SELECT missing", "SELECT $1::int"):
        client.prepare(sql, "statement")
        for _ in range(3):
            client.execute(fields("1" * sql.count("$1")), name="statement")
    client.execute(fields("x"), name="statement")
    for query in client.run("SELECT query FROM tpch_queries()"):
        sql = query[6:].decode()
        numbers = itertools.count(1)
        client.prepare(re.sub("'[^']*'", lambda _: f"${next(numbers)}", sql))
        client.execute(fields(re.findall("'([^']*)'", sql)))
    client.close()


def run_sql(server: Server, sql: str) -> None:
    client = Client(server)
    client.run(sql)
    client.close()


def read_tests() -> dict[str, list[Test]]:
    examples = sorted(EXAMPLES.rglob("*.test"),
                      key=lambda path: zlib.crc32(path.stem.encode()))
    return {group: [(group, functools.partial(
        run_test, path=path, text=generate(path) if path.suffix == ".py"
        else path.read_text())) for path in paths]
        for group, paths in (("examples", examples), ("common", COMMON_TESTS))}


def stop_merges(server: Server) -> None:
    client = Client(server)
    for database in client.run(
            "SELECT datname FROM pg_database WHERE datallowconn"):
        session = Client(server, database[6:].decode())
        for statement in session.run(
                "SELECT format('ALTER %s %s.%I SET (compaction_interval = 0)', "
                "CASE relkind WHEN 'i' THEN 'INDEX' ELSE 'TABLE' END, "
                "relnamespace::regnamespace, relname) FROM pg_class "
                "WHERE relkind IN ('r', 'i') AND relnamespace::regnamespace"
                "::text NOT IN ('pg_catalog', 'information_schema')"):
            session.run(statement[6:].decode())
        session.close()
    client.close()


def run_tests(elf: Elf, work: pathlib.Path, tests: list[Test]
              ) -> list[Sample]:
    last = [(group, stop_merges) for group, _ in tests[-1:]]
    samples = [*Server(elf, work, tests).samples,
               *Server(elf, work, [*tests, *last], signal.SIGKILL).samples]
    shutil.copytree(work / "data", work / "crashed")
    return samples + Server(elf, work).samples


def run_starts(elf: Elf, work: pathlib.Path) -> list[Sample]:
    return [sample for data in ("new", "crashed", "data")
            for sample in Server(elf, work, data=data, constants=True).samples]


def run_together(run: Callable[..., list[Sample]], jobs: Iterable[tuple]
                 ) -> list[Sample]:
    parent = os.getpid()

    def work(sender: connection.Connection, *job: object) -> None:
        libc.prctl(PR_SET_PDEATHSIG, signal.SIGKILL, 0, 0, 0)
        if os.getppid() == parent:
            sender.send(run(*job))

    fork = multiprocessing.get_context("fork")
    workers = []
    try:
        for job in jobs:
            receiver, sender = fork.Pipe(duplex=False)
            worker = fork.Process(target=work, args=(sender, *job))
            worker.start()
            sender.close()
            workers.append((worker, receiver))
        return [sample for _, receiver in workers for sample in receiver.recv()]
    except EOFError:
        raise SystemExit(1) from None
    finally:
        for worker, receiver in workers:
            worker.kill()
            worker.join()
            receiver.close()


def by_use(samples: Iterable[Sample]) -> list[int]:
    samples = list(samples)
    sizes = collections.Counter(group for group, _ in samples)
    uses: dict[int, float] = collections.defaultdict(float)
    for group, calls in samples:
        for place in dict.fromkeys(calls):
            uses[place] += 1 / sizes[group]
    return sorted(uses, key=uses.__getitem__, reverse=True)


def train(elf: Elf, work: pathlib.Path, tests: dict[str, list[Test]]
          ) -> list[int]:
    servers = {
        **{f"examples{number}": tests["examples"][number::4]
           for number in range(4)},
        "common": tests["common"],
        **{group: [(group, functools.partial(run_sql, sql=sql))
                   for sql in queries] for group, queries in QUERIES.items()},
    }
    servers["tpch"].append(("driver", run_like_a_driver))
    for name in servers:
        (work / name).mkdir(parents=True)
    if shutil.which("openssl"):
        subprocess.run(
            "openssl req -x509 -nodes -newkey ec -pkeyopt ec_paramgen_curve:"
            "prime256v1 -subj /CN=localhost -keyout tls.pem -out tls.pem"
            .split(), cwd=work / "tpch", check=True, capture_output=True)
    else:
        print("order_functions.py: openssl is missing, so the training knows "
              "no TLS", file=sys.stderr)
    samples = run_together(run_tests, [
        (elf, work / name, tests) for name, tests in servers.items()])
    return list(dict.fromkeys([
        *by_use(sample for sample in samples if sample[0] == "start"),
        *by_use(sample for sample in samples if sample[0] != "start")]))


def ordered_code(elf: Elf, order: list[str]) -> range:
    uses = collections.Counter(name for names in elf.functions.values()
                               for name in names)
    ordered = {name for name in order if uses[name] == 1}
    places = [address for address, names in elf.functions.items()
              if address in elf.text and not ordered.isdisjoint(names)]
    return range(min(places), max(places) + 1)


def write_table(elf: Elf, starts: list[Sample], code: range) -> None:
    def blocks(starts: Iterable[Sample]) -> list[int]:
        touched = [(group, list(dict.fromkeys(
            block for place in elf.with_variants(calls) for block in range(
                (place - elf.base) // BLOCK,
                (place + elf.sizes.get(place, 1) - 1 - elf.base) // BLOCK + 1)
        ))) for group, calls in starts]
        seen = collections.Counter(
            block for _, blocks in touched for block in blocks)
        return [block for block in by_use(touched)
                if seen[block] >= LEAST_SHARE_OF_STARTS * len(touched)]

    def is_loader(place: int) -> bool:
        return any(LOADER in name for name in elf.functions.get(place, []))

    begin = (code.start - elf.base) // BLOCK
    end = (code.stop - 1 - elf.base) // BLOCK + 1
    common = blocks((group, [*itertools.takewhile(
        lambda place: not is_loader(place), calls)]) for group, calls in starts)
    listed = [*dict.fromkeys([*common, *blocks(starts)])][:TABLE_BLOCKS]
    with elf.path.open("r+b") as file:
        file.seek(elf.offset(elf.table))
        file.write(struct.pack(f"<{4 + len(listed)}H", begin, end,
                               len(common), len(listed), *listed))
    print(f"a start reads {len(listed) * BLOCK >> 20} MB, the training used "
          f"{(end - begin) * BLOCK >> 20} of {elf.code_size >> 20} MB of code")


def link(command: list[str]) -> None:
    if code := subprocess.run(command, check=False).returncode:
        raise SystemExit(code)


def main() -> None:
    command = sys.argv[1:]
    binary = pathlib.Path(command[command.index("-o") + 1])
    work = pathlib.Path(f"{binary}.training").resolve()
    for sent in (signal.SIGALRM, signal.SIGHUP, signal.SIGINT, signal.SIGTERM):
        signal.signal(sent, lambda number, _: fail(
            f"stopped by {signal.Signals(number).name}"))
    tests = read_tests()
    probe = run_traced(lambda: signal.raise_signal(signal.SIGSTOP))
    os.kill(probe, signal.SIGKILL)
    os.waitpid(probe, 0)
    shutil.rmtree(work, ignore_errors=True)
    work.mkdir()
    try:
        command[1:1] = [f"-Wl,--thinlto-cache-dir={work}/cache"]
        command.append("-Wl,-z,separate-code")
        link(command)
        binary.replace(work / "serenedb")
        elf = Elf(work / "serenedb")
        order = [name for address in elf.with_variants(
                     train(elf, work / "servers", tests))
                 for name in elf.functions[address]]
        (work / "order").write_text("\n".join(order))
        command[command.index("-o") + 1] = str(work / "ordered")
        command += [f"-Wl,--dependency-file={work}/inputs",
                    f"-Wl,--symbol-ordering-file={work}/order",
                    "-Wl,--no-warn-symbol-ordering"]
        ordered, first = elf, elf.text.start
        for _ in range(LINKS):
            first -= first % ordered.alignment
            base = ordered.base + -first % HUGE_PAGE
            link([*command, f"-Wl,--image-base={base:#x}"])
            ordered = Elf(work / "ordered")
            code = ordered_code(ordered, order)
            first = code.start
            if first % HUGE_PAGE < ordered.alignment:
                break
        else:
            fail("the ordered code does not begin at a 2 MB boundary after "
                 f"{LINKS} links")
        write_table(ordered, run_together(run_starts, [
            (ordered, path) for path in sorted((work / "servers").iterdir())]),
                    code)
        ordered.path.replace(binary)
    finally:
        shutil.rmtree(work)


BREAKPOINT, PROGRAM_COUNTER, SKIPPED, SYS_CONNECT = {
    "x86_64": (b"\xcc", 16, 1, 42),
    "aarch64": (b"\x00\x00\x20\xd4", 32, 0, 203),
}[platform.machine()]

if __name__ == "__main__":
    main()
