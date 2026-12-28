"""Run a server under ptrace and note the functions it calls, for order_functions.py."""
from __future__ import annotations

import collections
import ctypes
import errno
import functools
import os
import pathlib
import platform
import re
import signal
import socket
import ssl
import struct
import sys
import time
from collections.abc import Callable, Sequence
from concurrent import futures
from typing import NoReturn

from embed_docs_index import (ELF_HEADER, PROGRAM_HEADER, PT_LOAD,
                              SECTION_HEADER)

sys.path.append(str(pathlib.Path(__file__).parent / "ci"))
from testlib.bench import pgwire  # noqa: E402

Test = Callable[["Server"], object]

TIME_LIMIT = 10 * 60
SHARED = 0.05
TABLE = "SdbStartTable"
BLOCK = 128 << 10
PAGE = os.sysconf("SC_PAGE_SIZE")

SYMBOL = struct.Struct("<IBBHQQ")
PF_X = 1
SHT_SYMTAB = 2
STT_NOTYPE = 0
STT_FUNC = 2
STT_GNU_IFUNC = 10
LINKER_SYMBOL = re.compile(
    r"\$|__(?:AArch64(?:AbsLong|AbsXOLong|ADRP|BTI)Thunk|CortexA53843419)_")

SSL_REQUEST = 80877103

PTRACE_TRACEME = 0
PTRACE_CONT = 7
PTRACE_SETOPTIONS = 0x4200
PTRACE_GETREGSET = 0x4204
PTRACE_SETREGSET = 0x4205
PTRACE_O_TRACECLONE = 1 << 3
PTRACE_O_EXITKILL = 1 << 20
NT_PRSTATUS = 1
WALL = 0x40000000

PR_SET_SECCOMP = 22
PR_SET_NO_NEW_PRIVS = 38
SECCOMP_MODE_FILTER = 2
SECCOMP_RET_ERRNO = 0x50000
SECCOMP_RET_ALLOW = 0x7fff0000

BREAKPOINT, PROGRAM_COUNTER, SKIPPED, SYS_CONNECT, *SYNCS = {
    "x86_64": (b"\xcc", 16, 1, 42, 74, 75),
    "aarch64": (b"\x00\x00\x20\xd4", 32, 0, 203, 82, 83),
}[platform.machine()]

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
        self.data = path.read_bytes()
        *_, phoff, shoff, _, _, _, phnum, _, shnum, shstrndx = \
            ELF_HEADER.unpack_from(self.data)
        self.segments = [
            (flags, offset, address, size) for
            kind, flags, offset, address, _, size, _, _ in
            self._entries(PROGRAM_HEADER, phoff, phnum) if kind == PT_LOAD]
        _, _, self.base, self.constants_size = self.segments[0]
        _, self.code_offset, self.code, self.code_size = next(
            segment for segment in self.segments if segment[0] & PF_X)
        sections = self._entries(SECTION_HEADER, shoff, shnum)
        self.text = next(
            range(address, address + size)
            for name, _, _, address, _, size, *_ in sections
            if self._string(sections[shstrndx][4] + name) == ".text")
        _, _, _, _, symbols, size, names, *_ = next(
            section for section in sections if section[1] == SHT_SYMTAB)
        self.functions: dict[int, list[str]] = {}
        self.sizes: dict[int, int] = {}
        for at, info, _, _, address, size in self._entries(
                SYMBOL, symbols, size // SYMBOL.size):
            name = self._string(sections[names][4] + at)
            if name == TABLE:
                self.table = range(self.offset(address),
                                   self.offset(address) + size)
            elif (info & 15 in (STT_NOTYPE, STT_FUNC, STT_GNU_IFUNC)
                  and 0 <= address - self.code < self.code_size
                  and not LINKER_SYMBOL.match(name)):
                self.functions.setdefault(address, []).append(name)
                self.sizes[address] = max(size, self.sizes.get(address, 1))

    def _entries(self, entry: struct.Struct, at: int, count: int
                 ) -> list[tuple]:
        return list(entry.iter_unpack(self.data[at:at + count * entry.size]))

    def _string(self, at: int) -> str:
        return self.data[at:self.data.index(b"\0", at)].decode()

    def offset(self, address: int) -> int:
        return next(address - start + offset for _, offset, start, size
                    in self.segments if start <= address < start + size)

    def blocks(self, place: int) -> range:
        begin = place - self.base
        return range(begin // BLOCK,
                     (begin + self.sizes.get(place, 1) - 1) // BLOCK + 1)

    @functools.cached_property
    def breakpoints(self) -> bytes:
        code = bytearray(self.data[self.code_offset:
                                   self.code_offset + self.code_size])
        for function in self.functions:
            at = function - self.code
            code[at:at + len(BREAKPOINT)] = BREAKPOINT
        return bytes(code)


def run_traced(program: Callable[[], object]) -> int:
    reasons, reason = os.pipe()
    pid = os.fork()
    if pid == 0:
        try:
            if libc.ptrace(PTRACE_TRACEME, 0, None, None) != 0:
                raise OSError("a program cannot be traced here (ptrace)")
            program()
        except BaseException as error:
            os.write(reason, str(error).encode())
        finally:
            os._exit(1)
    os.close(reason)
    with open(reasons) as text:
        if not os.WIFSTOPPED(os.waitpid(pid, 0)[1]):
            fail(text.read())
    return pid


def skip_connections_and_syncs() -> None:
    steps = [(0x20, 0, 0, 0)]
    for call, error in ((SYS_CONNECT, errno.ENETUNREACH),
                        *((sync, 0) for sync in SYNCS)):
        steps += [(0x15, 0, 1, call),
                  (0x06, 0, 0, SECCOMP_RET_ERRNO | error)]
    steps.append((0x06, 0, 0, SECCOMP_RET_ALLOW))
    code = b"".join(struct.pack("<HBBI", *step) for step in steps)
    libc.prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0)
    libc.prctl(PR_SET_SECCOMP, SECCOMP_MODE_FILTER,
               ctypes.byref(Filter(len(steps), code)))


class Client(pgwire.Connection):
    def __init__(self, server: Server, database: str = "postgres",
                 family: int = socket.AF_INET) -> None:
        self.sock = socket.socket(family)
        self.sock.connect(server.addresses[family])
        self.input: list[bytes] = []
        options = f"user\0postgres\0database\0{database}\0client_encoding\0UTF8\0"
        if family == socket.AF_UNIX:
            options += "application_name\0psql\0"
        else:
            self._send((b"", struct.pack("!I", SSL_REQUEST)))
            if self.sock.recv(1) == b"S":
                self.sock = ssl._create_unverified_context().wrap_socket(
                    self.sock)
        self.reader = self.sock.makefile("rb")
        self._send((b"", struct.pack("!I", pgwire.PROTOCOL) +
                    options.encode() + b"\0"))
        self._wait()

    def run(self, sql: str) -> list[bytes]:
        self._send((b"Q", sql.encode() + b"\0"))
        return self._wait()

    def column(self, sql: str) -> list[str]:
        return [row[6:].decode() for row in self.run(sql)]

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

    def _send(self, *messages: tuple[bytes, bytes]) -> None:
        self.sock.sendall(b"".join(
            pgwire._message(kind, body) for kind, body in messages))

    def _wait(self) -> list[bytes]:
        rows = []
        kind = b""
        while kind != b"Z":
            kind, body = self._read()
            if kind == b"G":
                self._send(*((b"d", part) for part in self.input), (b"c", b""))
            elif kind in (b"D", b"d", b"t"):
                rows.append(body)
        return rows


def reserve_address() -> socket.socket:
    address = socket.socket()
    address.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    address.bind(("127.0.0.1", 0))
    return address


class Server:
    def __init__(self, elf: Elf, directory: pathlib.Path) -> None:
        self.elf = elf
        self.directory = directory
        self.running = True
        self.calls = collections.Counter()
        self.start_calls: list[int] = []
        self.shared_calls: list[int] = []
        self.stopped: list[int] = []
        self.mapped = b""
        self.reserved = [reserve_address() for _ in range(3)]
        self.addresses = dict(zip(
            (socket.AF_INET, "es", "mcp"),
            (address.getsockname() for address in self.reserved)))
        self.pid = run_traced(self._exec)
        self.addresses[socket.AF_UNIX] = f"/proc/{self.pid}/cwd/.s.PGSQL.1"
        libc.ptrace(PTRACE_SETOPTIONS, self.pid, None,
                    PTRACE_O_TRACECLONE | PTRACE_O_EXITKILL)
        self.memory = os.open(f"/proc/{self.pid}/mem", os.O_RDWR)
        self.pagemap = os.open(f"/proc/{self.pid}/pagemap", os.O_RDONLY)
        os.pwrite(self.memory, elf.breakpoints, elf.code)

    def _exec(self) -> None:
        os.chdir(self.directory)
        os.dup2(os.open("log", os.O_WRONLY | os.O_CREAT | os.O_APPEND), 1)
        os.dup2(1, 2)
        postgres, es, mcp = (f"127.0.0.1:{port}"
                             for _, port in self.addresses.values())
        pathlib.Path("serened.conf").write_text("\n".join([
            "--server_directory=data", "--remap_executable=false",
            f"--listen=postgres://{postgres},postgres:///proc/self/cwd?port=1,"
            f"http://{es}?api=es,http://{mcp}?api=mcp",
            "--log_level=info", "--log_storage=stdout",
            f"--auth_timeout={TIME_LIMIT}s", "--max_connections=0",
            *(f"--tls_{file}=tls.pem" for file in ("cert", "key")
              if os.path.exists("tls.pem"))]))
        skip_connections_and_syncs()
        os.execve(self.elf.path, ["serened", "--flagfile=serened.conf"],
                  {**os.environ, "HOME": str(self.directory)})

    def kill(self, *_: object) -> None:
        if self.running:
            os.kill(self.pid, signal.SIGKILL)

    def use(self, tests: Sequence[Test], stop: signal.Signals) -> None:
        shared = SHARED * len(tests)
        try:
            client = self._first_client()
            client.run("SELECT 1")
            client.run("SELECT * FROM missing")
            client.close()
            self.start_calls = list(self.calls)
            self.stopped.clear()
            for test in tests:
                test(self)
                self._stop_again(shared)
        except BaseException:
            self.kill()
            raise
        finally:
            self.shared_calls = [
                function for function, times in list(self.calls.items())
                if times >= shared]
        os.kill(self.pid, stop)

    def _stop_again(self, shared: float) -> None:
        stopped, self.stopped = self.stopped, []
        for function in stopped:
            if self.calls[function] < shared:
                os.pwrite(self.memory, BREAKPOINT, function)

    def _first_client(self) -> Client:
        while True:
            try:
                return Client(self)
            except ConnectionRefusedError:
                if not self.running:
                    raise
                time.sleep(0.01)

    def follow(self) -> None:
        libc.ptrace(PTRACE_CONT, self.pid, None, None)
        while self.running:
            thread, status = os.waitpid(-1, WALL)
            if not os.WIFSTOPPED(status):
                self.running = thread != self.pid
                continue
            sent = os.WSTOPSIG(status)
            if sent == signal.SIGTRAP and status >> 16 == 0:
                self._note_call(thread)
            if sent in (signal.SIGTRAP, signal.SIGSTOP):
                sent = 0
            libc.ptrace(PTRACE_CONT, thread, None, sent)

    def _note_call(self, thread: int) -> None:
        values = (ctypes.c_uint64 * 64)()
        registers = Registers(ctypes.addressof(values), ctypes.sizeof(values))
        libc.ptrace(PTRACE_GETREGSET, thread, NT_PRSTATUS,
                    ctypes.byref(registers))
        function = values[PROGRAM_COUNTER] - SKIPPED
        if function not in self.elf.functions:
            return
        at = function - self.elf.code + self.elf.code_offset
        os.pwrite(self.memory, self.elf.data[at:at + len(BREAKPOINT)],
                  function)
        values[PROGRAM_COUNTER] = function
        libc.ptrace(PTRACE_SETREGSET, thread, NT_PRSTATUS,
                    ctypes.byref(registers))
        if not self.start_calls:
            self._note_constants()
        self.calls[function] += 1
        self.stopped.append(function)

    def _note_constants(self) -> None:
        mapped = os.pread(self.pagemap,
                          (self.elf.constants_size // PAGE + 1) * 8,
                          self.elf.base // PAGE * 8)[7::8]
        if mapped != self.mapped:
            self.mapped = mapped
            self.calls.update({
                self.elf.base + page * PAGE // BLOCK * BLOCK
                for page, flags in enumerate(mapped) if flags >> 7})


def trace(elf: Elf, directory: pathlib.Path, tests: Sequence[Test] = (),
          stop: signal.Signals = signal.SIGTERM
          ) -> tuple[list[int], list[int], list[int]]:
    server = Server(elf, directory)
    signal.signal(signal.SIGALRM, server.kill)
    signal.alarm(TIME_LIMIT)
    with futures.ThreadPoolExecutor(1) as pool:
        use = pool.submit(server.use, tests, stop)
        try:
            server.follow()
        finally:
            server.kill()
    late = not signal.alarm(0)
    if late:
        print("order_functions.py: a server of the training was stopped after "
              f"{TIME_LIMIT // 60} minutes; what it called until then counts",
              file=sys.stderr)
    error = use.exception()
    if error and not (late and server.start_calls):
        fail(f"the training run failed ({error}): "
             + (directory / "log").read_text()[-1000:])
    return server.start_calls, server.shared_calls, list(server.calls)
