from __future__ import annotations

import bisect
import ctypes
import json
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
from pathlib import Path
from types import SimpleNamespace

import psycopg
import pytest
import test_startup
from test_startup import _run_until_ready, _Server, pytestmark  # noqa: F401

if sys.platform != "linux":
    pytest.skip("functions are ordered on Linux only", allow_module_level=True)

SCRIPTS = Path(__file__).resolve().parents[3] / "scripts"
sys.path.insert(0, str(SCRIPTS))

from order_functions import (  # noqa: E402
    BLOCK, HUGE_PAGE, QUERIES, Elf, ordered_code, run_like_a_driver,
    stop_merges, write_table)

libc = ctypes.CDLL(None)
libc.mmap.restype = ctypes.c_void_p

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


def _run_script(code: str, *args: str | Path,
                **options: str) -> subprocess.Popen:
    return subprocess.Popen(
        [sys.executable, "-c", "import order_functions as o, sys\n"
         f"from unittest.mock import patch\n{code}", *map(str, args)],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        text=True, env={**os.environ, "PYTHONPATH": str(SCRIPTS), **options})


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


def _evict(path: Path) -> None:
    with path.open("rb") as file:
        os.fsync(file.fileno())
        os.posix_fadvise(file.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)


@pytest.fixture
def cold_binary(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    binary = tmp_path / "serened"
    shutil.copy2(test_startup.SERENED_BIN, binary)
    _evict(binary)
    if any(_cached(binary)):
        pytest.skip("the temporary directory is in memory")
    monkeypatch.setattr(test_startup, "SERENED_BIN", str(binary))
    return binary


def _write_table(binary: Path, elf: Elf, *values: int) -> None:
    with binary.open("r+b") as file:
        file.seek(elf.offset(elf.table))
        file.write(struct.pack(f"<{len(values)}H", *values))
    _evict(binary)


def test_a_cold_start_does_not_read_the_whole_code(cold_binary: Path,
                                                   tmp_path: Path) -> None:
    server = _Server(tmp_path / "data", args=("--remap_executable=false",))
    try:
        assert server.wait_ready(), server.output()
        counters = Path(f"/proc/{server.proc.pid}/io").read_text()
    finally:
        server.stop()
    assert int(counters.split()[9]) < Elf(cold_binary).code_size, counters


def test_listed_blocks_are_read_ahead(cold_binary: Path,
                                      tmp_path: Path) -> None:
    elf = Elf(cold_binary)
    _evict(cold_binary)
    datadir = tmp_path / "data"
    args = ("--remap_executable=false",)
    _run_until_ready(datadir, args=args)

    def is_cached(block: int) -> bool:
        page = elf.offset(elf.base + block * BLOCK) // mmap.PAGESIZE
        return all(_cached(cold_binary)[page:page + BLOCK // mmap.PAGESIZE])

    first = (elf.code - elf.base) // BLOCK + 1
    count = elf.code_size // BLOCK - 1
    cached = _cached(cold_binary)
    start = elf.offset(elf.base + first * BLOCK) // mmap.PAGESIZE
    unread = [first + i for i in range(count) if not any(
        cached[start + i * BLOCK // mmap.PAGESIZE:
               start + (i + 1) * BLOCK // mmap.PAGESIZE])]
    every_command, server_only, used = unread[0], unread[-1], unread[
        len(unread) // 2]

    _write_table(cold_binary, elf, used, used + 1, 1, 2, every_command,
                 server_only)
    subprocess.run([cold_binary, "--version"], check=True, timeout=60,
                   stdout=subprocess.DEVNULL)
    assert is_cached(every_command)
    assert not is_cached(server_only)
    assert not is_cached(used)

    _run_until_ready(datadir, args=args)
    assert is_cached(server_only)
    assert is_cached(used)


def test_stacks_name_the_code_in_huge_pages(tmp_path: Path) -> None:
    names = Elf(Path(test_startup.SERENED_BIN)).functions
    functions = sorted(names)
    server = _Server(tmp_path / "data", args=("--remap_executable=true",
                                              "--log_level=debug"))
    try:
        assert server.wait_ready(), server.output()
        deadline = time.monotonic() + 60
        while not (moved := re.search(
                "[0-9]+ MB of machine code moved.*", server.output())):
            assert time.monotonic() < deadline, server.output()
            time.sleep(0.05)
        if "huge pages are switched off" in moved[0]:
            pytest.skip(moved[0])
        with psycopg.connect(host="127.0.0.1", port=server.port,
                             user="postgres", dbname="postgres",
                             autocommit=True) as conn:
            with pytest.raises(psycopg.errors.InvalidTextRepresentation):
                conn.execute("SELECT 'x'::int")
            frames = [frame for (stack,) in conn.execute(
                "SELECT frames FROM sdb_stack_trace()") for frame in stack]
        [waiting] = {frame for frame in frames for name in
                     names[functions[bisect.bisect(functions, frame) - 1]]
                     if "3app15WaitForShutdown" in name}
        assert any(int(begin, 16) <= waiting < int(end, 16) for begin, end in (
            line.split()[0].split("-") for line in
            Path(f"/proc/{server.proc.pid}/maps").read_text().splitlines()
            if " r-xp 00000000 00:00 0" in line)), moved[0]
        resource.prlimit(server.proc.pid, resource.RLIMIT_CORE, (0, 0))
        server.proc.send_signal(signal.SIGSEGV)
        server.proc.wait(timeout=60)
        assert "WaitForShutdown" in server.output()
    finally:
        server.stop()


def test_the_training_traces_a_server_without_network_or_home(
        tmp_path: Path) -> None:
    work, examples, home = (tmp_path / name
                            for name in ("work", "examples", "home"))
    for path in (work, examples, home):
        path.mkdir()
    with socket.create_server(("127.0.0.1", 0)) as outside:
        url = f"http://127.0.0.1:{outside.getsockname()[1]}/x.csv"
        for name in range(9):
            (examples / f"{name}.test").write_text(
                "control substitution on\n\n"
                "# a comment\nstatement ok\n"
                "CREATE TABLE ${__DATABASE__}.public.t AS SELECT 1 AS a;\n\n"
                "query I\nCOPY t TO '${__TEST_DIR__}/t.csv' (FORMAT csv);\n"
                "----\n1\n\n"
                f"statement error\nSELECT * FROM read_csv('{url}');\n\n"
                "statement ok\nSELECT '${UNKNOWN}';\n")
        script = _run_script(
            "import json, pathlib\n"
            "patch.multiple(o, EXAMPLES=pathlib.Path(sys.argv[3]),\n"
            "               COMMON_TESTS=[], QUERIES={'tpch': ['SELECT 1']},\n"
            "               run_like_a_driver=lambda server: None).start()\n"
            "elf = o.Elf(pathlib.Path(sys.argv[1]))\n"
            "work, tests = pathlib.Path(sys.argv[2]), o.read_tests()\n"
            "used = o.train(elf, work, tests)\n"
            "starts = o.run_starts(elf, work / 'examples0')\n"
            "print(json.dumps([[elf.functions.get(place, [''])[0]\n"
            "                   for place in places] for places in\n"
            "                  (used, *(calls for _, calls in starts))]))",
            os.path.realpath(test_startup.SERENED_BIN), work, examples,
            HOME=str(home))
        output, error = script.communicate(timeout=300)
        assert script.returncode == 0, error
        outside.setblocking(False)
        with pytest.raises(BlockingIOError):
            outside.accept()
    used, *starts = json.loads(output)
    assert "" not in used
    for function in ("Csv", "StartSsl"):
        first = next(at for at, name in enumerate(used) if function in name)
        assert used.index("main") < first, function
    assert all("main" in calls and "" in calls for calls in starts)
    new, crashed, stopped = map(set, starts)
    assert any("Deserialize" in name for name in (crashed & stopped) - new)
    assert len([*work.glob("*/example*/t.csv")]) == 9
    assert not any(home.iterdir())


@pytest.mark.parametrize("run, last, code, message", [
    ("o.Server(elf, work, tests).samples",
     "lambda server: (signal.alarm(1), o.run_sql(server, "
     "'SELECT pg_sleep(600)'))", 0,
     "a server of the training was stopped after 10 minutes"),
    ("o.run_together(o.run_tests, [(elf, work, tests)])",
     "lambda server: (os.kill(server.pid, 9), o.run_sql(server, 'SELECT 1'))",
     1, "the training run failed"),
])
def test_a_late_server_counts_and_a_crashed_one_stops_the_link(
        tmp_path: Path, run: str, last: str, code: int, message: str) -> None:
    script = _run_script(
        "import functools, os, pathlib, signal\n"
        "elf = o.Elf(pathlib.Path(sys.argv[1]))\n"
        "work = pathlib.Path(sys.argv[2])\n"
        "tests = [('first', functools.partial(o.run_sql, sql='SELECT 1')),\n"
        f"         ('last', {last})]\n"
        f"print([(group, len(calls) > 100) for group, calls in {run}])",
        os.path.realpath(test_startup.SERENED_BIN), tmp_path)
    output, error = script.communicate(timeout=120)
    assert script.returncode == code, error
    assert message in error
    assert code or output == (
        "[('start', True), ('first', True), ('last', True)]\n")


def test_the_queries_on_a_large_table_run(tmp_path: Path) -> None:
    create, *queries = QUERIES["large"]
    assert create.count("5000000") == 1
    server = _Server(tmp_path / "data")
    try:
        assert server.wait_ready(), server.output()
        with psycopg.connect(host="127.0.0.1", port=server.port,
                             user="postgres", dbname="postgres",
                             autocommit=True) as conn:
            for sql in (create.replace("5000000", "5000"), *queries):
                conn.execute(sql)
    finally:
        server.stop()


def test_no_merges_run_in_the_trained_restarts(tmp_path: Path) -> None:
    server = _Server(tmp_path / "data")
    try:
        assert server.wait_ready(), server.output()
        with psycopg.connect(host="127.0.0.1", port=server.port,
                             user="postgres", dbname="postgres",
                             autocommit=True) as conn:
            for sql in ('CREATE SCHEMA "a schema"',
                        'CREATE TABLE "a schema"."a table" (i INT)',
                        "CREATE TABLE plain (i INT, s TEXT)",
                        "CREATE VIEW seen AS SELECT i, s FROM plain",
                        "CREATE INDEX of_a_view ON seen USING inverted(s)",
                        "CREATE DATABASE closed ALLOW_CONNECTIONS FALSE"):
                conn.execute(sql)
            stop_merges(SimpleNamespace(
                addresses={socket.AF_INET: ("127.0.0.1", server.port)}))
            options = dict(conn.execute(
                "SELECT relname, reloptions FROM pg_class WHERE relname IN "
                "('a table', 'plain', 'of_a_view')").fetchall())
    finally:
        server.stop()
    assert options == dict.fromkeys(
        ("a table", "plain", "of_a_view"), ["compaction_interval=0"])


def test_the_session_of_a_driver_runs(tmp_path: Path) -> None:
    server = _Server(tmp_path / "data")
    try:
        assert server.wait_ready(), server.output()
        for _ in range(2):
            run_like_a_driver(SimpleNamespace(
                addresses={socket.AF_INET: ("127.0.0.1", server.port)}))
        with psycopg.connect(host="127.0.0.1", port=server.port,
                             user="postgres", dbname="postgres") as conn:
            [(rows,)] = conn.execute("SELECT count(*) FROM typed").fetchall()
            values = conn.execute(
                "SELECT DISTINCT typed.* EXCLUDE (c1) FROM typed").fetchall()
    finally:
        server.stop()
    copies = 2 ** len(("text", "csv", "binary"))
    assert rows == (3 + 3 * 5000 - 6) * copies
    assert len(values) == 1, values


@pytest.fixture
def link_command(tmp_path: Path) -> list[str]:
    for name, source in PROGRAM.items():
        (tmp_path / name).write_text(source)
        lto = [] if name == "native.c" else ["-flto=thin"]
        subprocess.run(["clang", "-O2", *lto, "-c", name], cwd=tmp_path,
                       check=True)
    subprocess.run(["llvm-ar", "qcT", "library.a", "archived.o", "native.o"],
                   cwd=tmp_path, check=True)
    return ["clang", "-static", "-fuse-ld=lld", "-flto=thin", "-Wl,-icf=safe",
            "-Wl,--gc-sections", "-Xlinker", "--dependency-file=link.d",
            "main.o", "functions.o", "-o", "program", "library.a"]


@pytest.mark.parametrize("options", [
    [], ["-Wl,--thinlto-cache-dir=cache"]], ids=["", "cache"])
def test_a_program_is_linked_in_the_order_of_use(
        tmp_path: Path, link_command: list[str], options: list[str],
        monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    order = ["_start", "main", "RemapExecutable", "warm", "native", "hot",
             "sum_avx2", "_ZN1n4PackILj7EEEii", "archived"]
    script = _run_script(
        "import pathlib\n"
        "order, link, links = sys.argv.pop(1).split(), o.link, []\n"
        "def places(elf):\n"
        "    return [address for name in order for address, names\n"
        "            in elf.functions.items() if name in names]\n"
        "def train(elf, work, tests):\n"
        "    (work / 'server').mkdir(parents=True)\n"
        "    return places(elf)\n"
        "def link_a_page_off(command):\n"
        "    links.append(command)\n"
        "    link([*command, *['-Wl,--image-base=0x401000'][len(links) != 2:]])\n"
        "    cache = pathlib.Path([argument for argument in command if 'thinlto'\n"
        "                          in argument][-1].split('=')[1])\n"
        "    print(sorted(entry.name for entry in cache.iterdir()))\n"
        "patch.multiple(o, train=train, link=link_a_page_off, run_starts=\n"
        "               lambda elf, _: [('start', places(elf)[:4])]).start()\n"
        "o.main()\nprint(len(links), 'links')",
        " ".join([*order, "apart"]), *link_command, *options)
    output, error = script.communicate(timeout=120)
    assert script.returncode == 0, error
    first, *others, table, links = output.splitlines()
    assert first.count("llvmcache-") > 1 and others == [first] * 2, output
    assert table.startswith("a start reads ") and links == "3 links", output

    elf = Elf(Path("program"))
    at = {name: address for address, names in elf.functions.items()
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
        "<8H", elf.data, elf.offset(elf.table))
    assert begin == (placed[0] - elf.base) // BLOCK
    assert end == (placed[-1] - elf.base) // BLOCK + 1
    after = (at["warm"] + elf.sizes[at["warm"]] - 1 - elf.base) // BLOCK + 1
    assert after > begin + 1
    assert common == 1 and blocks[:count] == [*range(begin, after)]
    assert subprocess.run(["./program"], capture_output=True, text=True,
                          check=True).stdout == (
                              f"{5 + 7 + 11 + 13 + 17 + 23 + 31 + 41}\n")
    assert Path("link.d").read_text().startswith("program:")
    assert not Path("program.training").exists()


def test_a_link_that_never_fits_stops_after_three_tries(
        tmp_path: Path, link_command: list[str],
        monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    script = _run_script(
        "link, links = o.link, []\n"
        "def link_a_page_off(command):\n"
        "    links.append(command)\n"
        "    print(len(links), flush=True)\n"
        "    link([*command, *['-Wl,--image-base=0x401000'][len(links) == 1:]])\n"
        "patch.multiple(o, link=link_a_page_off, train=lambda elf, *_: [\n"
        "    next(a for a, names in elf.functions.items() if 'main' in names)\n"
        "]).start()\n"
        "o.main()", *link_command)
    output, error = script.communicate(timeout=120)
    assert script.returncode == 1
    assert output.split() == ["1", "2", "3", "4"]
    assert "does not begin at a 2 MB boundary after 3 links" in error
    assert not Path("program").exists()
    assert not Path("program.training").exists()


def test_the_ordered_code_is_found_in_the_middle_of_a_large_program(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    order = ["_start", "hot", "warm"]
    function = ('.section .text.{0},"ax",%progbits\n.globl {0}\n'
                ".type {0},%function\n{0}:\n.zero {1}\n.size {0},.-{0}\n")
    Path("large.s").write_text(
        "".join(function.format(f"cold{at}", 16 << 20) for at in range(8))
        + "".join(function.format(name, 4096) for name in order)
        + ".data\n.globl SdbStartTable\n.type SdbStartTable,%object\n"
        "SdbStartTable: .zero 2048\n.size SdbStartTable,2048\n")
    Path("order").write_text("\n".join(order))
    for command in (
            "clang --target=aarch64-linux-gnu -c large.s -o large.o",
            "ld.lld -m aarch64linux -z separate-code --image-base=0x200000 "
            "--symbol-ordering-file=order large.o -o large"):
        subprocess.run(command.split(), check=True)
    elf = Elf(Path("large"))
    at = {name: address for address, names in elf.functions.items()
          for name in names}
    code = ordered_code(elf, order)
    assert elf.text.start < at["cold0"] + (16 << 20) <= at["_start"]
    assert code == range(at["_start"], at["warm"] + 1)
    usual = [at["_start"], at["hot"]]
    write_table(elf, [*[("start", usual)] * 8,
                      ("start", [*usual, at["cold1"]])], code)
    begin, end, common, count, *blocks = struct.unpack_from(
        "<6H", Elf(Path("large")).data, elf.offset(elf.table))
    listed = {(at[name] - elf.base) // BLOCK for name in ("_start", "hot")}
    assert begin == (at["_start"] - elf.base) // BLOCK
    assert end == (at["warm"] - elf.base) // BLOCK + 1
    assert common == count == len(listed) and {*blocks[:count]} == listed


def _runs(process: int) -> bool:
    try:
        return "zombie" not in Path(f"/proc/{process}/status").read_text()
    except OSError:
        return False


def test_the_workers_end_with_their_parent() -> None:
    script = _run_script(
        "import os, time\n"
        "o.run_together(lambda: (print(os.getpid(), flush=True),\n"
        "                        time.sleep(600)), [(), ()])")
    assert script.stdout
    workers = [int(script.stdout.readline()) for _ in range(2)]
    script.kill()
    script.wait()
    deadline = time.monotonic() + 60
    while any(map(_runs, workers)):
        assert time.monotonic() < deadline
        time.sleep(0.05)


def test_an_interrupted_training_leaves_nothing_behind(
        tmp_path: Path, link_command: list[str],
        monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    before = sorted(tmp_path.iterdir())
    script = _run_script(
        "import time\n"
        "patch.object(o, 'train', lambda *_: (print('training', flush=True),\n"
        "                                     time.sleep(60))).start()\n"
        "o.main()", *link_command)
    assert script.stdout and script.stdout.readline() == "training\n"
    script.terminate()
    _, error = script.communicate(timeout=60)
    assert script.returncode == 1
    assert "stopped by SIGTERM; -DSDB_ORDER_FUNCTIONS=OFF links" in error
    assert sorted(tmp_path.iterdir()) == sorted([*before, tmp_path / "link.d"])


def test_a_failing_generator_stops_the_link(
        tmp_path: Path, link_command: list[str],
        monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    generator = tmp_path / "half.py"
    generator.write_text("print('statement ok', flush=True)\n"
                         "raise SystemExit('no more cases')\n")
    before = sorted(tmp_path.iterdir())
    script = _run_script(
        "import pathlib\n"
        "patch.multiple(o, COMMON_TESTS=[pathlib.Path(sys.argv.pop(1))],\n"
        "               train=lambda *_: []).start()\n"
        "o.main()", generator, *link_command)
    _, error = script.communicate(timeout=60)
    assert script.returncode == 1
    assert "no more cases" in error and "half.py" in error
    assert sorted(tmp_path.iterdir()) == before


def test_a_refused_ptrace_stops_before_the_link(
        tmp_path: Path, link_command: list[str],
        monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    before = sorted(tmp_path.iterdir())
    script = _run_script(
        "import types\n"
        "patch.object(o, 'libc', types.SimpleNamespace(\n"
        "    ptrace=lambda *_: -1)).start()\n"
        "o.main()", *link_command)
    _, error = script.communicate(timeout=60)
    assert script.returncode == 1
    assert error == ("order_functions.py: a program cannot be traced here "
                     "(ptrace); -DSDB_ORDER_FUNCTIONS=OFF links serenedb "
                     "without the training run\n")
    assert sorted(tmp_path.iterdir()) == before
