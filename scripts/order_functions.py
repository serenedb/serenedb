"""Link serenedb with its functions in the order of their use: CONTRIBUTING.md, "The order of the functions"."""
from __future__ import annotations

import collections
import functools
import http.client
import itertools
import multiprocessing
import os
import pathlib
import re
import shutil
import signal
import socket
import struct
import subprocess
import sys
import zlib
from collections.abc import Callable, Iterable
from multiprocessing import connection

from trace_functions import (BLOCK, Client, Elf, Server, Test, fail, libc,
                             run_traced, trace)

TESTS = pathlib.Path(__file__).resolve().parents[1] / "tests/sqllogic"
sys.path.append(str(TESTS))
from generated import generate, parts  # noqa: E402

Calls = list[int]

EXAMPLES = TESTS / "sdb/pg/site_docs"
COMMON_TESTS = [TESTS / test for test in (
    "sdb/pg/system/catalog_client_shapes.test",
    "sdb/pg/system/catalog_introspection.test",
    "sdb/pg/system/explorer_queries.test",
    "sdb/pg/simple/search_table_sorted_transaction_flush.test",
    "sdb/pg/index/vector_search.test",
    "generators/sdb/pg/simple/search_table_codec_types.py",
    "generators/any/pg/system/catalog_conformance.py",
)]
WORDS = "'a1', 'b1', 'c1', 'd1'"
FILTERS = (
    "'a1'", "ts_all(['a1', 'b1'])", f"ts_all([{WORDS}])",
    f"ts_any([{WORDS}])", f"ts_any([{WORDS}], 2)", "ts_phrase('a1', 'b1')",
    f"ts_phrase({WORDS})", "ts_regexp('d1.3')", "ts_starts_with('d7')",
    "ts_levenshtein('d777', 1)", "ts_like('%77%')")
CONDITIONS = (
    "{0} @@ {1}", "{0} @@ 'b2' AND NOT {0} @@ {1}",
    "{0} @@ 'b2' OR {0} @@ {1}", "{0} @@ {1} AND n > 300")
SEARCHES = (
    "SELECT count(*) FROM texts WHERE {}",
    "SELECT id, BM25(by_text.tableoid) AS s FROM by_text WHERE {} "
    "ORDER BY s DESC LIMIT 10",
    "SELECT * FROM texts WHERE {} ORDER BY at DESC LIMIT 100")
QUERIES = {
    "large": (
        "CREATE TABLE large WITH (compaction_interval = 0) AS SELECT (hash(i) "
        "% 3000000)::int AS k, 'user number ' || hash(-i) % 100000 AS t FROM "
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
        "SELECT t FROM large WHERE t <> '' ORDER BY t LIMIT 10",
        "SELECT k FROM large ORDER BY k OFFSET 4999990"),
    "texts": (
        "CREATE TEXT SEARCH DICTIONARY plain AS split_text()",
        "CREATE TEXT SEARCH DICTIONARY words AS split_by_non_alpha("
        "case := 'lower') WITH (frequency, norm, position)",
        "CREATE TABLE texts WITH (compaction_interval = 0, optimize_top_k = "
        "'bm25(1.2, 0.75)') AS SELECT i AS id, i % 1000 AS n, TIMESTAMP "
        "'2026-01-01' + to_seconds(i) AS at, concat_ws(' ', 'a' || hash(i) % "
        "2, 'b' || hash(i) % 10, 'c' || hash(i) % 1000, 'd' || hash(i) % "
        "100000, repeat('and ', (hash(i) % 7)::int), md5(i::text)) AS body, "
        "body AS title FROM generate_series(1, 200000) g(i)",
        "CREATE INDEX by_text ON texts USING inverted("
        "id, n, at, body words, title plain)",
        "INSERT INTO texts SELECT * FROM texts LIMIT 50000",
        "VACUUM (COMPACT_TABLE) texts",
        *(search.format(condition.format(column, kind))
          for search, condition, column, kind in itertools.product(
              SEARCHES, CONDITIONS, ("body", "title"), FILTERS))),
    "tpch": ("CALL dbgen(sf := 0.2)",
             *(f"PRAGMA tpch({query})" for query in range(1, 23))),
    "tpcds": ("CALL dsdgen(sf := 0.1, overwrite := true)",
              *(f"PRAGMA tpcds({query})" for query in range(1, 100))),
}
NOTES = "".join(
    f'{{"index": {{"_id": "{n}"}}}}\n{{"text": "the quick fox {n}", "tag": '
    f'"t{n % 7}", "n": {n}, "day": "2026-01-02T03:04:05Z"}}\n'
    for n in range(1000))
REQUESTS = {
    "es": """GET /
PUT /notes {"mappings": {"properties": {"text": {"type": "text"}, "tag": {"type": "keyword"}, "n": {"type": "long"}, "day": {"type": "date"}}}}
POST /notes/_bulk?refresh=true NOTES
PUT /notes/_doc/one {"text": "one fox", "n": 1}
GET /notes/_doc/one
POST /notes/_count {"query": {"match": {"text": "fox"}}}
POST /notes/_search {"query": {"match": {"text": "fox"}}}
POST /notes/_search {"query": {"match_phrase": {"text": "quick fox"}}, "size": 5}
POST /notes/_search {"query": {"bool": {"must": {"match": {"text": "fox"}}, "must_not": {"term": {"tag": "t1"}}, "filter": {"range": {"n": {"gte": 5}}}}}, "sort": {"day": "desc"}}
POST /notes/_search {"size": 0, "aggs": {"tags": {"terms": {"field": "tag"}}}}
GET /_cat/indices
GET /missing/_search""",
    "mcp": """POST /mcp {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-06-18"}}
POST /mcp {"jsonrpc": "2.0", "id": 2, "method": "tools/list"}
POST /mcp {"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "check_sql", "arguments": {"sql": "SELECT count(*) FROM pg_class"}}}""",
}
HTTP_HEADERS = {"Authorization": "Basic cG9zdGdyZXM6",
                "Content-Type": "application/json"}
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
RECORD = re.compile(
    r"^(statement|query)(?: [^\n]*)?\n(.+?)(?=\n----|\n\s*\n|\Z)",
    re.M | re.S)

LOADER = "RemapExecutable"
FEWEST_STARTS = 2
SHARED = 0.02
SERVER_MEMORY = 1 << 30
HUGE_PAGE = 2 << 20
PR_SET_PDEATHSIG = 1

LENGTH = re.compile(r"(?<!L[a-z])(?<![\dST])[1-9]\d*")
CPU = re.compile(
    r"Avx512|512|Wide|Vnni|Sve|Dotprod|I8mm|Base|Scalar|haswell|icelake")
CPU_AT_THE_END = re.compile(f"(?:{CPU.pattern})$")
CPU_OR_WIDTH = re.compile(
    r"_(?:avx512|avx2?|amx|bf16|evex512|evex|v?pclmulqdq|vnni|rtm|sve|generic)"
    r"|(?<=MultipleStreamsI)\w+?(?=EE)|(?<=_on_first_use)\w+"
    r"|(?<=Lj)\d+(?=E)")


def run_sql(server: Server, sql: str) -> None:
    client = Client(server)
    client.run(sql)
    client.close()


def run_test(server: Server, text: str) -> None:
    database = f"test{zlib.crc32(text.encode())}"
    directory = server.directory / database
    restarted = directory.exists()
    if not restarted:
        directory.mkdir()
        run_sql(server, f"CREATE DATABASE {database}")
    client = Client(server, database, socket.AF_UNIX)
    client.run("SET statement_timeout = '60s'")
    for kind, sql in RECORD.findall(text):
        sql = re.sub(r"\$\{?__DATABASE__\}?", database, sql)
        sql = sql.replace("${__TEST_DIR__}", str(directory))
        if "${" not in sql and not (restarted and kind == "statement"):
            client.run(sql)
    client.close()


def parameters(values: Iterable[str]) -> bytes:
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
    client.execute(parameters(VALUES.values()))
    client.prepare(insert, types=types)
    client.execute(parameters(VALUES.values()))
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
            client.execute(parameters("1" * sql.count("$1")),
                           name="statement")
    client.execute(parameters("x"), name="statement")
    for sql in client.column("SELECT query FROM tpch_queries()"):
        numbers = itertools.count(1)
        client.prepare(re.sub("'[^']*'", lambda _: f"${next(numbers)}", sql))
        client.execute(parameters(re.findall("'([^']*)'", sql)))
    client.close()


def run_over_http(server: Server) -> list[int]:
    statuses = []
    for api, requests in REQUESTS.items():
        client = http.client.HTTPConnection(*server.addresses[api])
        for request in requests.splitlines():
            method, path, *body = request.split(" ", 2)
            client.request(
                method, path, "".join(body).replace("NOTES", NOTES) or None,
                HTTP_HEADERS)
            answer = client.getresponse()
            answer.read()
            statuses.append(answer.status)
        client.close()
    return statuses


def stop_merges(server: Server) -> None:
    client = Client(server)
    for database in client.column(
            "SELECT datname FROM pg_database WHERE datallowconn"):
        session = Client(server, database)
        for statement in session.column(
                "SELECT format('ALTER %s %s.%I SET (compaction_interval = 0)', "
                "CASE relkind WHEN 'i' THEN 'INDEX' ELSE 'TABLE' END, "
                "relnamespace::regnamespace, relname) FROM pg_class "
                "WHERE relkind IN ('r', 'i') AND relnamespace::regnamespace"
                "::text NOT IN ('pg_catalog', 'information_schema')"):
            session.run(statement)
        session.close()
    client.close()


def read_tests(paths: Iterable[pathlib.Path]) -> list[Test]:
    texts = []
    for path in paths:
        head, *bodies = parts(generate(path) if path.suffix == ".py"
                              else path.read_text())
        texts += [head + body for body in bodies] or [head]
    return [functools.partial(run_test, text=text) for text in texts]


def plan_servers() -> dict[str, list[Test]]:
    servers = {name: [functools.partial(run_sql, sql=sql) for sql in queries]
               for name, queries in QUERIES.items()}
    servers["tpch"].insert(1, run_like_a_driver)
    servers["texts"].append(run_over_http)
    for name, paths in (("common", COMMON_TESTS),
                        ("examples", sorted(EXAMPLES.rglob("*.test")))):
        tests = read_tests(paths)
        for number in range(min(4, len(tests))):
            servers[f"{name}{number}"] = tests[number::4]
    return servers


def train_server(elf: Elf, directory: pathlib.Path, tests: list[Test]
                 ) -> list[list[Calls]]:
    tests = [*tests, stop_merges]
    return [trace(elf, directory, tests, signal.SIGKILL),
            trace(elf, directory, tests), trace(elf, directory)]


def train(elf: Elf, directory: pathlib.Path, servers: dict[str, list[Test]]
          ) -> list[list[Calls]]:
    for name in servers:
        (directory / name).mkdir(parents=True)
    try:
        subprocess.run(
            "openssl req -x509 -nodes -newkey ec -pkeyopt ec_paramgen_curve:"
            "prime256v1 -subj /CN=localhost -keyout tls.pem -out tls.pem"
            .split(), cwd=directory / "tpch", check=True, capture_output=True,
            text=True)
    except (OSError, subprocess.CalledProcessError) as error:
        print("order_functions.py: the training knows no TLS: "
              f"{getattr(error, 'stderr', error)}", file=sys.stderr)
        (directory / "tpch/tls.pem").unlink(missing_ok=True)
    jobs = [functools.partial(train_server, elf, directory / name, tests)
            for name, tests in servers.items()]
    at_once = servers_at_once()
    return [run for at in range(0, len(jobs), at_once)
            for runs in run_together(jobs[at:at + at_once]) for run in runs]


def servers_at_once() -> int:
    available = re.search(r"MemAvailable: +(\d+)",
                          pathlib.Path("/proc/meminfo").read_text())
    return max(1, int(available[1]) * 1024 // SERVER_MEMORY)


def run_together(jobs: Iterable[Callable[[], object]]) -> list:
    parent = os.getpid()

    def work(job: Callable[[], object],
             sender: connection.Connection) -> None:
        libc.prctl(PR_SET_PDEATHSIG, signal.SIGKILL, 0, 0, 0)
        if os.getppid() == parent:
            sender.send(job())

    fork = multiprocessing.get_context("fork")
    workers = []
    try:
        for job in jobs:
            receiver, sender = fork.Pipe(duplex=False)
            worker = fork.Process(target=work, args=(job, sender))
            worker.start()
            sender.close()
            workers.append((worker, receiver))
        return [receiver.recv() for _, receiver in workers]
    except EOFError:
        raise SystemExit(1) from None
    finally:
        for worker, _ in workers:
            worker.kill()
            worker.join()


@functools.cache
def family(name: str) -> str:
    done = ""
    while CPU.search(name) and (length := LENGTH.search(name)):
        end = length.end() + int(length[0])
        word = name[length.end():end]
        if end <= len(name) and word.isidentifier():
            word = CPU_AT_THE_END.sub("", word)
            done += f"{name[:length.start()]}{len(word)}{word}"
        else:
            end = length.end()
            done += name[:end]
        name = name[end:]
    return CPU_OR_WIDTH.sub("", done + name)


def find_variants(elf: Elf) -> dict[int, Calls]:
    families = collections.defaultdict(list)
    for function, names in elf.functions.items():
        for name in names:
            families[family(name)].append(function)
    return {
        function: [function, *itertools.chain(
            *(families[family(name)] for name in names))]
        for function, names in elf.functions.items()}


def find_moved(first: Elf, second: Elf) -> dict[int, int | None]:
    named = {name: function for function, names in second.functions.items()
             for name in names}
    moved = {function: next(filter(None, map(named.get, names)), None)
             for function, names in first.functions.items()}
    lost = list(moved.values()).count(None)
    if lost > len(moved) // 1000:
        fail(f"{lost} functions of the first link are not in the second")
    return moved


def order_calls(variants: dict[int, Calls], runs: list[list[Calls]]
                ) -> tuple[Calls, Calls]:
    def with_variants(calls: Iterable[int]) -> Iterable[int]:
        return itertools.chain(*(variants.get(place, ()) for place in calls))

    family = {function: min(same) for function, same in variants.items()}
    tested = [tests for _, *tests, _ in runs if tests]
    share = collections.Counter()
    for tests in tested:
        times = collections.Counter(itertools.chain(
            *({*map(family.get, calls)} for calls in tests)))
        for name, count in times.items():
            share[name] += count / len(tests) / len(tested)
    starts = itertools.chain(*(start for start, *_ in runs))
    called = dict.fromkeys(itertools.chain(*itertools.chain(*runs)))
    shared = (place for place in called if share[family.get(place)] >= SHARED)
    ahead = dict.fromkeys(with_variants(itertools.chain(starts, shared)))
    return list(ahead), list(dict.fromkeys([*ahead, *with_variants(called)]))


def write_table(first: Elf, second: Elf, variants: dict[int, Calls],
                ahead: Calls, starts: list[Calls]) -> None:
    moved = find_moved(first, second)
    loader = {function for function, names in first.functions.items()
              if any(LOADER in name for name in names)}

    def blocks(calls: Iterable[int]) -> dict[int, None]:
        places = (moved.get(variant, variant) for place in calls
                  for variant in variants.get(place, [place]))
        return dict.fromkeys(itertools.chain(
            *map(second.blocks, filter(None, places))))

    def most_touched(starts: Iterable[Iterable[int]]) -> list[int]:
        times = collections.Counter(itertools.chain(*map(blocks, starts)))
        return [block for block, count in times.most_common()
                if count >= FEWEST_STARTS]

    code = [moved[function] for function in ahead
            if moved[function] in second.text]
    begin = second.blocks(min(code)).start
    end = second.blocks(max(code)).stop
    common = most_touched(itertools.takewhile(
        lambda place: place not in loader, calls) for calls in starts)
    listed = [*dict.fromkeys([*common, *most_touched(starts)])][
        :len(second.table) // 2 - 4]
    with second.path.open("r+b") as file:
        file.seek(second.table.start)
        file.write(struct.pack(f"<{4 + len(listed)}H", begin, end,
                               len(common), len(listed), *listed))
    print(f"a start reads {len(listed) * BLOCK >> 20} MB, statements share "
          f"{(end - begin) * BLOCK >> 20} of {second.code_size >> 20} MB of "
          "code")


def link(command: list[str]) -> None:
    if code := subprocess.run(command, check=False).returncode:
        raise SystemExit(code)


def link_twice(command: list[str], work: pathlib.Path,
               servers: dict[str, list[Test]]) -> None:
    command[1:1] = [f"-Wl,--thinlto-cache-dir={work}/cache"]
    command += ["-Wl,-z,separate-code", f"-Wl,-z,max-page-size={HUGE_PAGE}"]
    output = command.index("-o") + 1
    binary = pathlib.Path(command[output])
    link(command)
    binary.replace(work / "first")
    first = Elf(work / "first")
    runs = train(first, work / "servers", servers)
    variants = find_variants(first)
    ahead, order = order_calls(variants, runs)
    (work / "order").write_text("\n".join(
        name for function in order for name in first.functions[function]))
    command[output] = str(work / "second")
    link([*command, f"-Wl,--dependency-file={work}/inputs",
          f"-Wl,--symbol-ordering-file={work}/order",
          "-Wl,--no-warn-symbol-ordering"])
    write_table(first, Elf(work / "second"), variants, ahead,
                [start for start, *_ in runs])
    (work / "second").replace(binary)


def main() -> None:
    command = sys.argv[1:]
    for sent in (signal.SIGHUP, signal.SIGINT, signal.SIGTERM):
        signal.signal(sent, lambda number, _: fail(
            f"stopped by {signal.Signals(number).name}"))
    servers = plan_servers()
    probe = run_traced(lambda: signal.raise_signal(signal.SIGSTOP))
    os.kill(probe, signal.SIGKILL)
    os.waitpid(probe, 0)
    work = pathlib.Path(
        command[command.index("-o") + 1] + ".training").resolve()
    shutil.rmtree(work, ignore_errors=True)
    work.mkdir()
    try:
        link_twice(command, work, servers)
    finally:
        shutil.rmtree(work)


if __name__ == "__main__":
    main()
