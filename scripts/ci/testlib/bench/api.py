import fcntl
import hashlib
import http.client
import json
import os
import re
import shutil
import struct
import subprocess
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path

from ..servers import Server
from . import box, counters, pgwire
from .scale import scale_factor

PLACEHOLDER = re.compile(r"\{\{(\w+)\}\}")
HEADER = re.compile(r"^--\s*(\S+)\s*(.*)$")
TRUST_HBA = "host all all 0.0.0.0/0 trust\nhost all all ::0/0 trust\nlocal all all trust\n"
IDLE_GAUGES = ("compaction_active", "compaction_pending", "cleanup_active", "cleanup_pending")
FLOAT_TYPES = (700, 701, 1700)
LOAD_TIMEOUT = 6 * 3600.0
REMAP = "--remap_executable=true"
NO_REMAP = "--remap_executable=false"
OPTIMIZED = ("Release", "RelWithDebInfo", "MinSizeRel")
CHECKS = ("sorted", "ordered", "count", "none")
UPSTREAM = re.compile(r"([\w.-]+/[\w.-]+)@([0-9a-f]{40}):(\S+)")
UPSTREAM_URL = "https://raw.githubusercontent.com/{}/{}/{}"
UPSTREAM_CACHE = Path("out") / "bench-upstream"


class Unsupported(Exception):
    pass


def fetch_text(url, attempts=4):
    for attempt in range(attempts):
        try:
            with urllib.request.urlopen(url, timeout=60) as r:
                return r.read().decode()
        except (OSError, http.client.HTTPException) as e:
            refused = isinstance(e, urllib.error.HTTPError) and e.code < 500 and e.code != 429
            if refused or attempt == attempts - 1:
                raise
        time.sleep(2 ** attempt)


@dataclass
class Case:
    id: str
    sql: str = ""
    setup: tuple = ()
    tags: dict = field(default_factory=dict)
    check: str = "sorted"
    title: str = ""

    def __post_init__(self):
        self.title = " ".join((self.title or self.sql).split())


@dataclass
class Outcome:
    digest: str | None = None
    metrics: dict = field(default_factory=dict)


def split_statements(text):
    statements = []
    buf = []
    quote = None
    i = 0
    while i < len(text):
        c = text[i]
        if quote:
            buf.append(c)
            if c == quote:
                if text[i + 1:i + 2] == quote:
                    buf.append(quote)
                    i += 1
                else:
                    quote = None
        elif c in "'\"":
            quote = c
            buf.append(c)
        elif text.startswith("--", i):
            end = text.find("\n", i)
            i = len(text) if end < 0 else end
            continue
        elif c == ";":
            statement = "".join(buf).strip()
            if statement:
                statements.append(statement)
            buf = []
        else:
            buf.append(c)
        i += 1
    statement = "".join(buf).strip()
    if statement:
        statements.append(statement)
    return statements


def parse_cases(text):
    cases = []
    header = None
    body = []

    def flush():
        statements = split_statements("\n".join(body))
        if not statements:
            return
        if header is None:
            raise ValueError("a statement comes before the first case header")
        check = header[1].get("check", "sorted")
        if check not in CHECKS:
            raise ValueError(f"case {header[0]}: check={check} is not one of {', '.join(CHECKS)}")
        cases.append(Case(header[0], statements[-1], tuple(statements[:-1]), header[1], check))

    for line in text.splitlines():
        m = HEADER.match(line.strip())
        if m:
            if body:
                flush()
                body = []
            header = (m.group(1), dict(t.split("=", 1) for t in m.group(2).split() if "=" in t))
        elif line.strip():
            body.append(line)
    flush()
    seen = set()
    for c in cases:
        if c.id in seen:
            raise ValueError(f"case {c.id} is defined twice")
        seen.add(c.id)
    return cases


def substitute(text, values):
    def repl(m):
        if m.group(1) not in values:
            raise KeyError(f"no value for {{{{{m.group(1)}}}}}")
        return str(values[m.group(1)])

    return PLACEHOLDER.sub(repl, text)


def sql_string(value):
    return "'" + str(value).replace("'", "''") + "'"


def sql_list(values):
    return "[" + ", ".join(sql_string(v) for v in values) + "]"


def digest(result, check):
    if check == "none":
        return None
    if check == "count":
        return str(len(result.rows))
    floats = [i for i, (_, oid) in enumerate(result.columns) if oid in FLOAT_TYPES]
    rows = result.rows
    if floats:
        rows = [tuple(_rounded(v) if i in floats else v for i, v in enumerate(row)) for row in rows]
    if check == "sorted":
        rows = sorted(rows, key=lambda row: tuple((0, b"") if v is None else (1, v) for v in row))
    h = hashlib.sha256()
    for row in rows:
        for v in row:
            h.update(b"\xff" if v is None else struct.pack("!I", len(v)) + v)
        h.update(b"\n")
    return f"{len(rows)} rows {h.hexdigest()[:16]}"


def _rounded(value):
    if value is None:
        return None
    try:
        return f"{float(value):.9g}".encode()
    except ValueError:
        return value


def background(pids):
    total, idle = box._cpu_ticks()
    cpu = sum(counters.cpu_time(pid) or 0 for pid in pids)
    used = time.process_time_ns() + cpu
    return time.monotonic(), (total - idle) / os.sysconf("SC_CLK_TCK") - used / 1e9, cpu / 1e9


def io_bytes(pid):
    try:
        rows = Path(f"/proc/{pid}/io").read_text().splitlines()
    except OSError:
        return {}
    return {k.rstrip(":"): int(v) for k, v in (r.split() for r in rows) if k.endswith("_bytes:")}


def directory_size(path):
    total = 0
    for p in Path(path).rglob("*"):
        try:
            if p.is_file() and not p.is_symlink():
                total += p.stat().st_size
        except OSError:
            pass
    return total


def shared_dir(path):
    path = Path(path)
    for p in reversed([path, *path.parents]):
        if not p.exists():
            p.mkdir()
            try:
                p.chmod(0o2777)
            except OSError:
                pass
    return path


def share(path):
    path = Path(path)
    for p in [path, *path.rglob("*")] if path.is_dir() else [path]:
        try:
            p.chmod(0o2777 if p.is_dir() else 0o666)
        except OSError:
            pass


def locked(path):
    fh = os.fdopen(os.open(path, os.O_RDWR | os.O_CREAT, 0o666), "r+")
    try:
        os.chmod(path, 0o666)
    except OSError:
        pass
    fcntl.flock(fh, fcntl.LOCK_EX)
    return fh


def file_digest(path):
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        while chunk := fh.read(1 << 22):
            h.update(chunk)
    return h.hexdigest()


class Side:
    def __init__(self, name, build, root, rev=None, args=()):
        self.name = name
        self.build = build
        self.root = Path(root)
        self.rev = rev
        self.args = tuple(args)

    def bin(self, name):
        return self.build.bin(name)

    def read(self, path):
        path = Path(path)
        rel = path.relative_to(self.root) if path.is_absolute() else path
        if self.rev:
            res = subprocess.run(["git", "-C", str(self.root), "show", f"{self.rev}:{rel.as_posix()}"],
                                 capture_output=True, text=True)
            if res.returncode == 0:
                return res.stdout
        return (self.root / rel).read_text()

    def upstream(self, pin):
        found = UPSTREAM.fullmatch(self.read(pin).strip())
        if not found:
            raise ValueError(f"{pin} must name <owner>/<repo>@<40-digit commit>:<path>")
        cached = self.root / UPSTREAM_CACHE / found.group(1) / found.group(2) / found.group(3)
        if not cached.is_file():
            text = fetch_text(UPSTREAM_URL.format(*found.groups()))
            cached.parent.mkdir(parents=True, exist_ok=True)
            cached.write_text(text)
        return cached.read_text()


class Env:
    def __init__(self, *, ctx, run, bench, scale, data_root, work, prep, log, reuse=False):
        self.ctx = ctx
        self.run = run
        self.bench = bench
        self.scale = scale
        self.data = Path(data_root) / bench.name
        self.work = Path(work)
        self.prep = prep
        self.log = log
        self.reuse = reuse

    @property
    def params(self):
        return self.bench.scale_params(self.scale)

    def shell(self, sql, cwd):
        argv = [str(self.prep.bin("serenedb")), "shell", "-jsonlines", "-c", sql]
        res = subprocess.run(argv, cwd=cwd, capture_output=True, text=True, timeout=7200)
        if res.returncode != 0:
            raise RuntimeError(f"serenedb shell failed ({res.returncode}): {res.stderr[-2000:]}")
        return [json.loads(line) for line in res.stdout.splitlines() if line.startswith("{")]

    def download(self, url, name=None, first=0, last=None):
        folder = shared_dir(self.data / "downloads")
        dest = folder / (name or url.rsplit("/", 1)[1])
        if dest.is_file():
            return dest
        with locked(folder / f".{dest.name}.lock"):
            if dest.is_file():
                return dest
            part = dest.with_name(dest.name + ".part")
            for attempt in range(5):
                try:
                    self._fetch(url, part, first, last)
                    break
                except (OSError, urllib.error.URLError) as e:
                    self.log(f"download of {url} broke off ({e}); resuming")
                    time.sleep(5 * (attempt + 1))
            else:
                raise RuntimeError(f"cannot download {url}")
            share(part)
            part.rename(dest)
        return dest

    def _fetch(self, url, part, first, last):
        have = part.stat().st_size if part.exists() else 0
        start = first + have
        if last is not None and start > last:
            return
        headers = {"User-Agent": "serenedb-bench"}
        if start or last is not None:
            headers["Range"] = f"bytes={start}-{'' if last is None else last}"
        with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=300) as r:
            if start and r.status != 206:
                raise RuntimeError(f"{url} does not serve byte ranges")
            total = start + int(r.headers.get("Content-Length", 0)) - first
            self.log(f"downloading {url} ({total >> 20} MB) into {part.name}")
            shown = time.monotonic()
            with open(part, "ab") as fh:
                while chunk := r.read(1 << 22):
                    fh.write(chunk)
                    if time.monotonic() - shown > 30:
                        shown = time.monotonic()
                        self.log(f"  {fh.tell() >> 20} of {total >> 20} MB")
            if part.stat().st_size < total:
                raise OSError("short read")

    def prepared(self, name, build):
        path = self.data / name
        if (path / ".complete").is_file():
            return path
        shared_dir(self.data)
        with locked(self.data / f".{name}.lock"):
            if (path / ".complete").is_file():
                return path
            tmp = self.data / f".{name}.tmp"
            shutil.rmtree(tmp, ignore_errors=True)
            tmp.mkdir()
            self.log(f"preparing {self.bench.name}/{name}")
            started = time.monotonic()
            build(tmp)
            (tmp / ".complete").write_text(json.dumps({"seconds": time.monotonic() - started}))
            share(tmp)
            shutil.rmtree(path, ignore_errors=True)
            tmp.rename(path)
        return path


class Benchmark:
    name = ""
    scales = {}
    default_scale = "ci"
    large_scale = ""
    factor_scale = False
    in_all = True
    cost = {}
    disk_gb = {}
    published = None
    published_rows = False
    compare = None

    def __init__(self, directory, root):
        self.dir = Path(directory)
        self.root = Path(root)

    def has_scale(self, scale):
        return scale in self.scales or (self.factor_scale and scale_factor(scale) is not None)

    def scale_params(self, scale):
        return self.scales[scale] if scale in self.scales else scale_factor(scale)

    def scale_cost(self, scale):
        return self.cost.get(scale)

    def scale_disk(self, scale):
        return self.disk_gb.get(scale)

    def query_sources(self, checkout, entry=""):
        return {}

    def cases(self, side):
        raise NotImplementedError

    def prepare(self, env):
        pass

    def inputs(self, env):
        return ()

    def open(self, env, side):
        raise NotImplementedError


class BenchServer(Server):
    def argv(self):
        return [*box.no_aslr(), *super().argv()]


class SqlInstance:
    def __init__(self, server, timeout, setup, limited=True):
        self.server = server
        self.timeout = timeout
        self.setup = setup
        self.applied = ()
        self.conn = None
        self.lock = None
        self.reset(limited)

    @property
    def pid(self):
        return self.server.pid()

    def reset(self, limited=True):
        if self.conn:
            try:
                self.conn.cancel()
            except OSError:
                pass
            self.conn.close()
            self.conn = None
        if limited:
            self.conn = pgwire.Connection("127.0.0.1", self.server.port, timeout=self.timeout + 60)
            self.conn.query(f"SET statement_timeout = '{int(self.timeout)}s'")
        else:
            self.conn = pgwire.Connection("127.0.0.1", self.server.port, timeout=LOAD_TIMEOUT)
        self.applied = ()

    def query(self, sql):
        return self.conn.query(sql)

    def prepare(self, case):
        if case.setup != self.applied:
            for statement in case.setup:
                self.conn.query(statement)
            self.applied = case.setup

    def run(self, case):
        return Outcome(digest(self.conn.query(case.sql), case.check))

    def explain(self, case):
        rows = self.conn.query("EXPLAIN " + case.sql).text()
        return "\n".join("\t".join(v or "" for v in row) for row in rows)

    def pause(self):
        if self.conn:
            self.conn.close()
            self.conn = None
        return self.server.stop()

    def resume(self):
        self.server.start(fresh=False)
        self.reset()

    def profiling(self):
        if NO_REMAP in self.server.extra_args:
            return
        self.conn.close()
        self.conn = None
        self.server.stop()
        self.server.extra_args.append(NO_REMAP)
        self.server.start(fresh=False)
        self.reset()

    def alive(self):
        return self.server.alive()

    def log(self):
        return self.server.log

    def close(self):
        if self.conn:
            self.conn.close()
            self.conn = None
        try:
            return self.server.stop()
        finally:
            if self.lock:
                self.lock.close()
                self.lock = None


def wait_idle(conn, timeout=3600, calm_polls=3, poll=1.0):
    gauges = ", ".join(sql_string(g) for g in IDLE_GAUGES)
    sql = (f"SELECT coalesce(sum(value), 0) FROM sdb_metrics WHERE (relation_id IS NULL AND metric IN "
           f"({gauges})) OR metric = 'num_buffered_docs'")
    deadline = time.monotonic() + timeout
    calm = 0
    while time.monotonic() < deadline:
        busy = int(conn.query(sql).text()[0][0] or 0)
        calm = calm + 1 if busy == 0 else 0
        if calm >= calm_polls:
            return
        time.sleep(poll)
    raise TimeoutError(f"background maintenance still busy after {timeout}s")


class SqlBenchmark(Benchmark):
    queries = "queries.sql"
    phases = (("load", ("create.sql", "load.sql")), ("compact", ("settle.sql",)))
    server_args = (REMAP,)
    timeout = 600.0
    instance = SqlInstance

    def substitutions(self, env):
        return {}

    def query_text(self, side):
        path = self.dir / self.queries
        return side.upstream(path) if path.suffix == ".pin" else side.read(path)

    def cases(self, side):
        return parse_cases(self.query_text(side))

    def statements(self, env, side, name):
        return split_statements(substitute(side.read(self.dir / name), self.substitutions(env)))

    def load_key(self, env, side):
        h = hashlib.sha256()
        h.update(file_digest(side.bin("serened")).encode())
        h.update(f"{self.name}\n{env.scale}\n{side.args}\n{self.server_args}\n".encode())
        for _, files in self.phases:
            for name in files:
                h.update(side.read(self.dir / name).encode())
        return h.hexdigest()[:20]

    def server(self, env, side):
        return BenchServer(env.ctx, env.work / side.name, binary=side.bin("serened"), hba=TRUST_HBA,
                           extra_args=(*self.server_args, *side.args))

    def open(self, env, side):
        if not side.bin("serened").is_file():
            raise Unsupported(f"{side.bin('serened')} is missing")
        server = self.server(env, side)
        if not env.reuse:
            server.start()
            return self._loaded(env, side, server, None)
        loaded = shared_dir(env.data / "loaded" / self.load_key(env, side))
        lock = locked(loaded / ".lock")
        record = loaded / "setup.json"
        datadir = loaded / "data"
        if not record.is_file():
            shutil.rmtree(datadir, ignore_errors=True)
            datadir.mkdir()
            (datadir / "pg_hba.conf").write_text(TRUST_HBA)
        server.datadir = datadir
        server.start(fresh=False)
        inst = self._loaded(env, side, server, record)
        inst.lock = lock
        return inst

    def _loaded(self, env, side, server, record):
        try:
            return self._load(env, side, server, record)
        except BaseException:
            server.stop()
            raise

    def _load(self, env, side, server, record):
        if record and record.is_file():
            env.log(f"{side.name}: reusing the data loaded in {record.parent}")
            setup = json.loads(record.read_text())
            return self.instance(server, self.timeout, {k: dict(v, reused=1) for k, v in setup.items()})
        inst = self.instance(server, self.timeout, {}, limited=False)
        setup = {}
        for phase, files in self.phases:
            statements = [s for name in files for s in self.statements(env, side, name)]
            env.log(f"{side.name}: {phase} ({len(statements)} statements)")
            pid = getattr(inst, "pid", None)
            monitor = counters.open_counters(pid)[0] if isinstance(pid, int) and pid > 0 else None
            try:
                reads = io_bytes(pid)
                begin, before, cpu = background([pid])
                if monitor:
                    monitor.start()
                started = time.perf_counter()
                for statement in statements:
                    inst.query(statement)
                setup[phase] = {"time": time.perf_counter() - started}
                events = monitor.stop() if monitor else {}
                end, after, used = background([pid])
                events.update({k: v - reads[k] for k, v in io_bytes(pid).items() if k in reads})
                events.update(ambient=(after - before) / (end - begin), cpu=used - cpu, **setup[phase])
                env.log(f"phase-stats {self.name} {side.name} {phase} {json.dumps(events)}")
            finally:
                if monitor:
                    monitor.close()
        wait_idle(inst.conn)
        setup["size"] = {"size": directory_size(server.datadir)}
        inst.setup = setup
        if record:
            record.write_text(json.dumps(setup))
        inst.reset()
        return inst
