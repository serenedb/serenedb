from __future__ import annotations

import bisect
import ctypes
import functools
import mmap
import os
import re
import resource
import shutil
import signal
import socket
import struct
import subprocess
import sys
import time
from collections.abc import Callable, Iterable, Iterator
from pathlib import Path
from types import SimpleNamespace

import psycopg
import pytest
import test_startup
from test_startup import (_execute, _rows, _run_until_ready, _Server,
                          _wait_logged, pytestmark)  # noqa: F401

if sys.platform != "linux":
    pytest.skip("functions are ordered on Linux only", allow_module_level=True)

SCRIPTS = Path(__file__).resolve().parents[3] / "scripts"
sys.path.insert(0, str(SCRIPTS))

import order_functions  # noqa: E402
import trace_functions  # noqa: E402
from order_functions import HUGE_PAGE, QUERIES, find_variants  # noqa: E402
from trace_functions import BLOCK, Elf, trace  # noqa: E402

libc = ctypes.CDLL(None)
libc.mmap.restype = ctypes.c_void_p


def _cached(path: Path) -> list[bool]:
    size = path.stat().st_size
    states = (ctypes.c_ubyte * (size // mmap.PAGESIZE + 1))()
    with path.open("rb") as file:
        mapped = ctypes.c_void_p(libc.mmap(
            None, ctypes.c_size_t(size), mmap.PROT_READ, mmap.MAP_SHARED,
            file.fileno(), ctypes.c_long(0)))
    libc.mincore(mapped, ctypes.c_size_t(size), states)
    libc.munmap(mapped, ctypes.c_size_t(size))
    return [state & 1 == 1 for state in states]


def _evict(path: Path) -> bool:
    for _ in range(50):
        with path.open("rb") as file:
            os.fsync(file.fileno())
            os.posix_fadvise(file.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
        if not any(_cached(path)):
            return True
        time.sleep(0.1)
    return False


@pytest.fixture
def cold_binary(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    binary = tmp_path / "serened"
    shutil.copy2(test_startup.SERENED_BIN, binary)
    if not _evict(binary):
        pytest.skip("the temporary directory is in memory")
    monkeypatch.setattr(test_startup, "SERENED_BIN", str(binary))
    return binary


@pytest.fixture(scope="module")
def elf() -> Elf:
    return Elf(Path(os.path.realpath(test_startup.SERENED_BIN)))


def test_a_cold_start_reads_the_listed_blocks_and_not_all_code(
        cold_binary: Path, elf: Elf, tmp_path: Path) -> None:
    datadir = tmp_path / "data"
    args = ("--remap_executable=false",)
    first = (elf.code - elf.base) // BLOCK + 1
    constants = range(elf.constants_size // BLOCK)
    code = range(first, first + elf.code_size // BLOCK - 2)

    def read() -> set[int]:
        cached = _cached(cold_binary)
        starts = {block: elf.offset(elf.base + block * BLOCK) // mmap.PAGESIZE
                  for block in (*constants, *code)}
        return {block for block, page in starts.items()
                if any(cached[page:page + BLOCK // mmap.PAGESIZE])}

    def wait_for(*blocks: int) -> set[int]:
        deadline = time.monotonic() + 60
        while not {*blocks} <= (found := read()):
            assert time.monotonic() < deadline, blocks
            time.sleep(0.1)
        return found

    def print_version() -> None:
        subprocess.run([cold_binary, "--version"], check=True, timeout=60,
                       stdout=subprocess.DEVNULL)

    _run_until_ready(datadir, args=args)
    print_version()
    found = read()
    unread = [block for block in code
              if found.isdisjoint((block - 1, block, block + 1))]
    assert len(unread) > 2, "a cold start read all of the code"
    every_command, used, server_only = (
        unread[0], unread[len(unread) // 2], unread[-1])
    with cold_binary.open("r+b") as file:
        file.seek(elf.table.start)
        file.write(struct.pack("<6H", used, used + 1, 1, 2, every_command,
                               server_only))
    _evict(cold_binary)
    print_version()
    assert not {used, server_only} & wait_for(every_command)
    server = _Server(datadir, args=(*args, "--log_level=debug"))
    try:
        _wait_logged(server, " MB of machine code moved into huge pages")
    finally:
        server.stop()
    assert {*constants} - wait_for(every_command, used, server_only)


def test_stacks_name_the_code_in_huge_pages(elf: Elf, tmp_path: Path) -> None:
    functions = sorted(elf.functions)
    server = _Server(tmp_path / "data", args=("--remap_executable=true",
                                              "--log_level=debug"))
    try:
        assert server.wait_ready(), server.output()
        _wait_logged(server, " MB of machine code moved into huge pages")
        if "huge pages are switched off" in server.output():
            pytest.skip("huge pages are switched off")
        with pytest.raises(psycopg.errors.InvalidTextRepresentation):
            _execute(server, "SELECT 'x'::int")
        frames = {frame for (stack,) in _rows(
            server, "SELECT frames FROM sdb_stack_trace()") for frame in stack}
        [waiting] = [frame for frame in frames if any(
            "3app15WaitForShutdown" in name for name in elf.functions[
                functions[bisect.bisect(functions, frame) - 1]])]
        anonymous = re.findall("(.*)-(.*) r-xp 00000000 00:00 0", Path(
            f"/proc/{server.proc.pid}/maps").read_text())
        assert any(int(begin, 16) <= waiting < int(end, 16)
                   for begin, end in anonymous), server.output()
        resource.prlimit(server.proc.pid, resource.RLIMIT_CORE, (0, 0))
        server.proc.send_signal(signal.SIGSEGV)
        server.proc.wait(timeout=60)
        assert "WaitForShutdown" in server.output()
    finally:
        server.stop()


def test_the_training_knows_starts_tests_and_restarts(
        elf: Elf, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    home, examples, work = (tmp_path / name
                            for name in ("home", "examples", "work"))
    home.mkdir()
    examples.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setattr(order_functions, "EXAMPLES", examples)
    monkeypatch.setattr(order_functions, "COMMON_TESTS", [])
    monkeypatch.setattr(order_functions, "SERVER_MEMORY", 1 << 60)
    monkeypatch.setattr(order_functions, "QUERIES",
                        {"tpch": ["SELECT 1"], "texts": [], "driver": []})
    monkeypatch.setattr(order_functions, "run_like_a_driver",
                        lambda server: None)
    run_over_http = order_functions.run_over_http

    def note_answers(server: trace_functions.Server) -> None:
        with (server.directory / "answers").open("a") as answers:
            print(*run_over_http(server), file=answers)

    monkeypatch.setattr(order_functions, "run_over_http", note_answers)
    with socket.create_server(("127.0.0.1", 0)) as outside:
        url = f"http://127.0.0.1:{outside.getsockname()[1]}/x.csv"
        for number in range(2):
            (examples / f"{number}.test").write_text(
                "control substitution on\n\n"
                "# a comment\nstatement ok\n"
                "CREATE TABLE ${__DATABASE__}.public.plain (i INT, s TEXT)\n\n"
                "statement ok\nINSERT INTO plain VALUES (1, 'once')\n\n"
                'statement ok\nCREATE SCHEMA "a schema"\n\n'
                'statement ok\nCREATE TABLE "a schema"."a table" (i INT)\n\n'
                "statement ok\nCREATE VIEW seen AS SELECT i, s FROM plain\n\n"
                "statement ok\n"
                "CREATE INDEX of_a_view ON seen USING inverted(s)\n\n"
                "query I\nCOPY plain TO '${__TEST_DIR__}/t.csv' (FORMAT csv)\n"
                "----\n1\n\n"
                "statement ok\nCOPY plain TO '~/t.csv' (FORMAT csv)\n\n"
                f"statement error\nSELECT * FROM read_csv('{url}')\n\n"
                "statement ok\nCREATE TABLE never AS SELECT '${UNKNOWN}'\n")
        starts, _, calls = order_functions.train(
            elf, work, order_functions.plan_servers())
        outside.setblocking(False)
        with pytest.raises(BlockingIOError):
            outside.accept()
    assert not any(home.iterdir())
    assert len([*work.glob("examples*/test*/t.csv")]) == 2

    def names(runs: Iterable[list[int]]) -> set[str]:
        return {name for places in runs for place in places
                for name in elf.functions.get(place, ())}

    assert all("main" in names([start]) for start in starts)
    assert all(set(start) - elf.functions.keys() for start in starts)
    for function in ("Csv", "StartSsl", "HttpSession"):
        assert any(function in name for name in names(calls))
    again = names([*starts[1::3], *starts[2::3]]) - names(starts[::3])
    assert any("Deserialize" in name for name in again)
    rest = [*["200"] * 7, "404", *["200"] * 3]
    assert (work / "texts/answers").read_text().split() == [
        "200", "200", "200", "201", *rest, "200", "400", "409", "409", *rest]

    server = _Server(work / "examples0/data")
    try:
        assert server.wait_ready(), server.output()
        [(database,)] = _rows(server, "SELECT datname FROM pg_database WHERE "
                              "datname LIKE 'test%'")
        with psycopg.connect(host="127.0.0.1", port=server.port,
                             user="postgres", dbname=database) as conn:
            options = dict(conn.execute(
                "SELECT relname, reloptions FROM pg_class WHERE relname IN "
                "('a table', 'plain', 'of_a_view', 'never')").fetchall())
            inserted = conn.execute("SELECT * FROM plain").fetchall()
    finally:
        server.stop()
    assert options == dict.fromkeys(
        ("a table", "plain", "of_a_view"), ["compaction_interval=0"])
    assert inserted == [(1, "once")]


@pytest.mark.parametrize("openssl, reason", [
    (None, "No such file or directory: 'openssl'"),
    ("echo no such curve >&2; false", "no such curve"),
], ids=["missing", "failing"])
def test_the_training_goes_on_without_tls(
        elf: Elf, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
        capfd: pytest.CaptureFixture, openssl: str | None,
        reason: str) -> None:
    program = tmp_path / "openssl"
    if openssl:
        program.write_text(f"#!/bin/sh\n{openssl}\n")
        program.chmod(0o755)
    monkeypatch.setenv("PATH", str(tmp_path))
    starts, *_ = order_functions.train(elf, tmp_path, {"tpch": []})
    assert len(starts) == 3
    assert f"the training knows no TLS: {reason}" in re.sub(
        r"\[Errno \d+\] ", "", capfd.readouterr().err)


def test_a_program_that_does_not_start_says_why() -> None:
    with pytest.raises(SystemExit, match="No such file or directory"):
        trace_functions.run_traced(lambda: os.execv("/missing", ["missing"]))


def test_a_kernel_brings_the_ones_for_other_processors() -> None:
    kernels = "_ZN3irs14vector_kernels"
    for names in (
            ("10NumberText4Tree13WriteUnsignedEmPc",
             "10NumberText4Ifma22WriteUnsignedOutOfLineEmPc"),
            ("5L2SqrEPKfS2_m", "8L2Sqr512EPKfS2_m"),
            ("6L2Sqr4EPKfPKS2_m", "9L2Sqr4512EPKfPKS2_m"),
            ("12_GLOBAL__N_17DotBase", "12_GLOBAL__N_16Dot512",
             "12_GLOBAL__N_17DotVnni", "12_GLOBAL__N_17DotI8mm")):
        assert len({order_functions.family(kernels + name)
                    for name in names}) == 1, names
    assert (order_functions.family(kernels + "5L2SqrEPKfS2_m")
            != order_functions.family(kernels + "6L2Sqr4EPKfPKS2_m"))


def test_what_many_statements_call_is_shared(elf: Elf, tmp_path: Path) -> None:
    tests = [functools.partial(order_functions.run_sql, sql=sql) for sql in (
        "COPY (SELECT 1) TO STDOUT (FORMAT csv)", *["SELECT 1"] * 36,
        *["SELECT rank() OVER (ORDER BY i) FROM generate_series(1, 9) g(i)"]
        * 3)]
    [(_, shared, calls)] = order_functions.run_together(
        [functools.partial(trace, elf, tmp_path, tests)])
    called, common = ({name for place in places
                       for name in elf.functions.get(place, ())}
                      for places in (calls, shared))
    assert any("Csv" in name for name in called)
    assert not any("Csv" in name for name in common)
    assert any("PhysicalWindow" in name for name in common)


def test_every_starting_server_reads_what_a_driver_calls() -> None:
    tests = order_functions.plan_servers()["driver"]
    assert order_functions.run_like_a_driver in tests
    assert trace_functions.SHARED * len(tests) < 1


def test_a_late_server_counts(elf: Elf, tmp_path: Path,
                              capfd: pytest.CaptureFixture) -> None:
    def sleep(server: trace_functions.Server) -> None:
        signal.alarm(1)
        order_functions.run_sql(server, "SELECT pg_sleep(600)")

    [(start, _, calls)] = order_functions.run_together(
        [functools.partial(trace, elf, tmp_path, [sleep])])
    assert 100 < len(start) < len(calls)
    assert "was stopped after 10 minutes" in capfd.readouterr().err


def test_a_crashed_server_stops_the_link(elf: Elf, tmp_path: Path,
                                         capfd: pytest.CaptureFixture) -> None:
    def crash(server: trace_functions.Server) -> None:
        os.kill(server.pid, signal.SIGKILL)
        order_functions.run_sql(server, "SELECT 1")

    with pytest.raises(SystemExit):
        order_functions.run_together(
            [functools.partial(trace, elf, tmp_path, [crash])])
    assert "the training run failed" in capfd.readouterr().err


def test_the_statements_of_the_training_work(tmp_path: Path) -> None:
    server = _Server(tmp_path / "data")
    try:
        assert server.wait_ready(), server.output()
        _execute(server, *(
            re.sub(r"(?<=generate_series\(1, )\d+", "5000", statement)
            for name in ("large", "texts", "driver")
            for statement in QUERIES[name]))
        order_functions.run_like_a_driver(SimpleNamespace(
            addresses={socket.AF_INET: ("127.0.0.1", server.port)}))
        [(rows,)] = _rows(server, "SELECT count(*) FROM typed")
        values = _rows(server,
                       "SELECT DISTINCT typed.* EXCLUDE (c1) FROM typed")
    finally:
        server.stop()
    copies = 2 ** len(("text", "csv", "binary"))
    assert rows == (3 + 3 * 5000 - 6) * copies
    assert len(values) == 1, values


PROGRAM = {
    "main.c": """
        #include <stdio.h>
        __attribute__((section(".data"), used))
        unsigned short SdbStartTable[1024];
        int hot(int), warm(int), cold(int), archived(int), native(int);
        int apart(int), sum_avx2(int), sum_evex(int), RemapExecutable(int);
        int pack7(int) __asm__("_ZN1n4PackILj7EEEii");
        int pack9(int) __asm__("_ZN1n4PackILj9EEEii");
        int pack7_wide(int) __asm__("_ZN1n8PackWideILj7EEEii");
        int main(int argc, char** argv) {
          if (argc > 3) {
            return cold(SdbStartTable[argc]) + sum_evex(argc) + pack9(argc) +
                   pack7_wide(argc);
          }
          printf("%d\\n", hot(argc) + warm(argc) + archived(argc) +
                              native(argc) + apart(argc) + sum_avx2(argc) +
                              pack7(argc) + RemapExecutable(argc));
          return 0;
        }""",
    "functions.c": """
        #define FUNCTION __attribute__((noinline))
        FUNCTION int cold(int x) { return x * 3; }
        FUNCTION int hot(int x) { return x * 5; }
        FUNCTION int RemapExecutable(int x) { return x * 41; }
        FUNCTION int warm(int x) {
          __asm__(".rept 200000\\n nop\\n .endr");
          return x * 7;
        }
        FUNCTION int sum_avx2(int x) { return x * 17; }
        FUNCTION int sum_evex(int x) { return x * 19; }
        int pack7(int) __asm__("_ZN1n4PackILj7EEEii");
        int pack9(int) __asm__("_ZN1n4PackILj9EEEii");
        int pack7_wide(int) __asm__("_ZN1n8PackWideILj7EEEii");
        FUNCTION int pack7(int x) { return x * 23; }
        FUNCTION int pack9(int x) { return x * 29; }
        FUNCTION int pack7_wide(int x) { return x * 37; }
        __attribute__((section("elsewhere"))) FUNCTION int apart(int x) {
          return x * 31;
        }""",
    "archived.c": "__attribute__((noinline)) int archived(int x) "
                  "{ return x * 11; }",
    "native.c": "int native(int x) { return x * 13; }",
}


@pytest.fixture
def link(tmp_path: Path, monkeypatch: pytest.MonkeyPatch
         ) -> Iterator[Callable[..., None]]:
    monkeypatch.chdir(tmp_path)
    for name, source in PROGRAM.items():
        Path(name).write_text(source)
        lto = [] if name == "native.c" else ["-flto=thin"]
        subprocess.run(["clang", "-O2", *lto, "-c", name], check=True)
    subprocess.run(["llvm-ar", "qcT", "library.a", "archived.o", "native.o"],
                   check=True)

    def run(*options: str) -> None:
        monkeypatch.setattr(sys, "argv", [
            "order_functions.py", "clang", "-static", "-fuse-ld=lld",
            "-flto=thin", "-Wl,-icf=safe", "-Wl,--gc-sections", "-Xlinker",
            "--dependency-file=link.d", "main.o", "functions.o", "-o",
            "program", "library.a", *options])
        order_functions.main()

    signals = (signal.SIGHUP, signal.SIGINT, signal.SIGTERM)
    handlers = [signal.getsignal(sent) for sent in signals]
    yield run
    for sent, handler in zip(signals, handlers):
        signal.signal(sent, handler)


@pytest.mark.parametrize("options", [
    [], ["-Wl,--thinlto-cache-dir=cache"]], ids=["", "cache"])
def test_a_program_is_linked_in_the_order_of_use(
        link: Callable[..., None], options: list[str],
        monkeypatch: pytest.MonkeyPatch) -> None:
    order = ["_start", "main", "RemapExecutable", "warm", "native", "hot",
             "sum_avx2", "_ZN1n4PackILj7EEEii", "archived"]
    caches = []

    def train(elf: Elf, *_: object) -> tuple[list[list[int]], ...]:
        *shared, rare = [
            next(place for place, names in elf.functions.items()
                 if name in names) for name in ("apart", *order)]
        return [shared[1:5]] * 3, [shared], [[rare, *shared]]

    def link_and_look(command: list[str]) -> None:
        subprocess.run(command, check=True)
        cache = [argument for argument in command if "thinlto" in argument][-1]
        caches.append(sorted(os.listdir(cache.split("=")[1])))

    monkeypatch.setattr(order_functions, "train", train)
    monkeypatch.setattr(order_functions, "link", link_and_look)
    link(*options)
    assert len(caches) == 2 and caches[0] == caches[1]
    assert sum(name.startswith("llvmcache-") for name in caches[0]) > 1

    elf = Elf(Path("program"))
    at = {name: place for place, names in elf.functions.items()
          for name in names}
    placed = [at[name] for name in order]
    assert placed == sorted(placed)
    assert placed[0] % HUGE_PAGE == 0
    assert at["cold"] > placed[-1]
    for name, *variants, after in (
            ("sum_avx2", "sum_evex", "_ZN1n4PackILj7EEEii"),
            ("_ZN1n4PackILj7EEEii", "_ZN1n4PackILj9EEEii",
             "_ZN1n8PackWideILj7EEEii", "archived")):
        assert all(at[name] < at[variant] < at[after] for variant in variants)
    begin, end, common, count, *blocks = struct.unpack_from(
        "<8H", elf.data, elf.table.start)
    assert begin == elf.blocks(placed[0]).start
    assert end == elf.blocks(placed[-1]).stop
    assert len(elf.blocks(at["warm"])) > 1
    assert common == 1
    assert blocks[:count] == [*range(begin, elf.blocks(at["warm"]).stop)]
    assert subprocess.run(["./program"], capture_output=True, text=True,
                          check=True).stdout == (
                              f"{5 + 7 + 11 + 13 + 17 + 23 + 31 + 41}\n")
    assert Path("link.d").read_text().startswith("program:")
    assert not Path("program.training").exists()


@pytest.mark.parametrize("module, name, value, error", [
    (order_functions, "train",
     lambda *_: os.kill(os.getpid(), signal.SIGTERM), "stopped by SIGTERM"),
    (order_functions, "COMMON_TESTS", [Path("half.py")], "half.py"),
    (trace_functions, "libc", SimpleNamespace(ptrace=lambda *_: -1),
     "a program cannot be traced here (ptrace); -DSDB_ORDER_FUNCTIONS=OFF "
     "links serenedb without the training run"),
], ids=["interrupted", "generator", "ptrace"])
def test_a_link_that_fails_leaves_nothing_behind(
        link: Callable[..., None], monkeypatch: pytest.MonkeyPatch,
        module: object, name: str, value: object, error: str) -> None:
    Path("half.py").write_text("print('statement ok', flush=True)\n"
                               "raise SystemExit('no more cases')\n")
    before = sorted(os.listdir())
    monkeypatch.setattr(module, name, value)
    with pytest.raises((SystemExit, subprocess.CalledProcessError),
                       match=re.escape(error)):
        link()
    assert sorted({*os.listdir()} - {"link.d"}) == before


def test_the_workers_end_with_their_parent() -> None:
    read, write = os.pipe()

    def work() -> None:
        os.write(write, struct.pack("I", os.getpid()))
        time.sleep(600)

    parent = os.fork()
    if parent == 0:
        order_functions.run_together([work, work])
        os._exit(0)
    workers = [struct.unpack("I", os.read(read, 4))[0] for _ in range(2)]
    os.kill(parent, signal.SIGKILL)
    os.waitpid(parent, 0)

    def runs(worker: int) -> bool:
        try:
            state = Path(f"/proc/{worker}/stat").read_text().split()[2]
        except OSError:
            return False
        return state != "Z"

    deadline = time.monotonic() + 60
    while any(map(runs, workers)):
        assert time.monotonic() < deadline
        time.sleep(0.05)


def test_the_ordered_code_is_found_in_the_middle_of_a_large_program(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    order = ["_start", "hot", "warm"]

    def function(name: str, size: int, code: str = "",
                 section: str = ".text") -> str:
        return (f'.section {section}.{name},"ax",%progbits\n.globl {name}\n'
                f".type {name},%function\n{name}:\n{code}\n.zero {size}\n"
                f".size {name},.-{name}\n")

    Path("large.s").write_text("".join((
        function("_start", 4096, "bl hot\nbl warm"),
        function("cold0", 16 << 20, "bl apart"),
        *(function(f"cold{at}", 16 << 20) for at in range(1, 9)),
        *(function(f"small{at}", 4) for at in range(1000)),
        function("hot", 4096), function("warm", 4096),
        function("apart", 4, section="far"),
        ".data\n.globl SdbStartTable\n.type SdbStartTable,%object\n"
        "SdbStartTable: .zero 2048\n.size SdbStartTable,2048\n")))
    Path("order").write_text("\n".join(order))
    link = ("ld.lld -m aarch64linux -z separate-code --image-base=0x200000 "
            "large.o -o ")
    for command in ("clang --target=aarch64-linux-gnu -c large.s -o large.o",
                    link + "first", link + "second "
                    "--symbol-ordering-file=order"):
        subprocess.run(command.split(), check=True)
    first, second = Elf(Path("first")), Elf(Path("second"))
    thunks = [{name for name in (b"hot", b"apart")
               if b"Thunk_" + name in elf.data} for elf in (first, second)]
    assert thunks == [{b"hot", b"apart"}, {b"apart"}]
    before, after = ({name: place for place, names in elf.functions.items()
                      for name in names} for elf in (first, second))
    assert before.keys() == after.keys()
    assert not any("Thunk" in name for name in after)
    assert after["cold0"] + (16 << 20) <= after["_start"] < after["cold8"]
    usual = [before["_start"], before["hot"]]
    del second.functions[after["cold1"]]
    order_functions.write_table(
        first, second, find_variants(first),
        [before[name] for name in (*order, "cold1", "apart")],
        [usual, usual, [*usual, before["cold1"]]])
    begin, end, common, count, *blocks = struct.unpack_from(
        "<6H", Elf(Path("second")).data, second.table.start)
    listed = {second.blocks(after[name]).start for name in order[:2]}
    assert begin == second.blocks(after["_start"]).start
    assert end == second.blocks(after["warm"]).stop
    assert common == count == len(listed) and {*blocks[:count]} == listed
    with pytest.raises(SystemExit, match="functions of the first link are "):
        order_functions.find_moved(first, SimpleNamespace(functions={}))
