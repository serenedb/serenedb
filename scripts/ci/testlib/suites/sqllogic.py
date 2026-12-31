import os
import re
import subprocess
import sys
import threading
from pathlib import Path

import services

from ..config import cpu_count
from ..scheduler import CRASHED, FAILED, STUCK, Fixture, Outcome, Unit
from ..servers import RestartingServer, Server, ServerPool, private_outcome
from . import Skip, plan, skipped

ENGINES = ("pg-wire-simple", "pg-wire-extended")
DUCK_ENGINE = "duckdb"
THREADS = {"SLURM_CPUS_ON_NODE": str(min(os.cpu_count() or 16, 16))}
LEAST_SERVER_THREADS = 8
PLANNED_EXITS = (0, 75)
STATEFUL_SERVICES = ("minio", "azurite", "iceberg", "postgres", "clickhouse")
INFERENCE_FIXTURES = ("svc:ollama", "svc:kev")
INFERENCE_TIMEOUT = 900.0
CORPUS = "any/sqlite/"
CORPUS_DIR = "tests/sqllogic/any/pg/sqlite"
CORPUS_SECONDS_PER_MB = 18.0
PART_SECONDS = 10.0
MAX_PARTS = 64
RECOVERY_RETRY = {"RETRY_ATTEMPTS": "60", "BACKOFF_DURATION": "500ms"}
RETRY = re.compile(r"^(?:statement|query|system)\s.*\sretry\s+(\S+)\s+backoff\s+(\S+)\s*$", re.M)
SERVER_WIDE = re.compile(r"^\s*(?:create\s+(?:or\s+replace\s+)?(?:persistent\s+|temporary\s+)?secret"
                         r"|drop\s+(?:persistent\s+|temporary\s+)?secret|(?:set|reset)\s+global|show\s+all)\b",
                         re.I | re.M)
OWN_SERVER_MEM_GB = 1.0
SERVER_SETTINGS = {"fsync_mode": "none"}
DURATION_UNIT_SECONDS = {"ms": 0.001, "s": 1.0, "m": 60.0, "h": 3600.0}
_runner_lock = threading.Lock()
_runner_path = None


def server_threads():
    return 0 if cpu_count() >= LEAST_SERVER_THREADS else LEAST_SERVER_THREADS


def sqllogic_dir(ctx):
    return ctx.root / "tests" / "sqllogic"


def runner_binary(ctx):
    global _runner_path
    with _runner_lock:
        if _runner_path:
            return _runner_path
        bundled = ctx.build.bin("sqllogictest") if ctx.build.dir else None
        if bundled and bundled.is_file():
            _runner_path = bundled
            return bundled
        target = Path(os.environ.get("CARGO_TARGET_DIR", ctx.root / ".cache" / "cargo-target"))
        manifest = ctx.root / "third_party" / "sqllogictest-rs" / "sqllogictest-bin" / "Cargo.toml"
        features = ["--features", "duckdb"] if os.environ.get("DUCKDB_LIB_DIR") else []
        subprocess.run(["cargo", "build", "--manifest-path", str(manifest), "--target-dir",
                        str(target), "--release", "--quiet", *features], check=True)
        _runner_path = target / "release" / "sqllogictest"
        return _runner_path


def prepare_tests(ctx, args, suites):
    roots = set()
    if "sqllogic" in suites or "internet" in suites:
        roots.update(("sdb", "any"))
    if ("recovery" in suites or "internet" in suites) and ctx.build.fault_injection:
        roots.add("recovery")
    if "postgres" in suites:
        roots.update(("pg", "any/pg"))
    if "duck" in suites:
        roots.update(("duck", "any/duck"))
    if not roots:
        return
    if args.test and all(re.fullmatch(r"[\w.-]+\.test(?:_slow)?", p.rsplit("/", 1)[-1])
                         and ".gen.test" not in p for p in args.test):
        return
    generated_tests(ctx, "write", roots=roots)


def generated_tests(ctx, command, only=None, engine="serenedb", roots=None):
    base = sqllogic_dir(ctx)
    for generator in sorted((base / "generators").rglob("*.py")):
        rel = generator.relative_to(base / "generators")
        if roots is not None and not any(rel.is_relative_to(root) for root in roots):
            continue
        if only is not None and os.path.realpath(base / rel.with_suffix("")) not in only:
            continue
        slow = any(rel.stem.endswith(suffix) for suffix in services.SUFFIX_SERVICES)
        target = base / rel.with_suffix(".gen.test_slow" if slow else ".gen.test")
        subprocess.run(["python3", str(base / "generated.py"), command, str(generator), str(target),
                        engine], check=True)


def file_skip(path, text):
    if "mode" not in text:
        return None
    records = (line.split() for line in text.splitlines() if not line.startswith("#"))
    first = next((words for words in records if words), [])
    if first[:2] != ["mode", "skip"]:
        return None
    depth = 1
    for words in records:
        if words[:2] == ["mode", "skip"]:
            depth += 1
        elif words == ["mode", "unskip"]:
            depth -= 1
            if depth == 0:
                return None
    return Skip(str(path), "mode skip", " ".join(first[2:]) or "no reason given")


def find_tests(root, fast):
    found = []
    seen = set()
    for dirpath, dirnames, filenames in os.walk(root, followlinks=True):
        real = os.path.realpath(dirpath)
        if real in seen:
            dirnames[:] = []
            continue
        seen.add(real)
        dirnames.sort()
        for name in sorted(filenames):
            if name.endswith(".test") or (not fast and name.endswith(".test_slow")):
                found.append(Path(dirpath) / name)
    return found


class ServicesFixture(Fixture):
    def __init__(self, ctx, names):
        self.names = names
        self.stateful = any(n in STATEFUL_SERVICES for n in names)
        self.services = services.ServiceSet(log_dir=ctx.out_dir / "services")
        self._env = {}

    def start(self, ctx):
        self._env = self.services.start(self.names)

    def env(self):
        return dict(self._env)

    def stop(self):
        self.services.stop()


class ExternalServer(Fixture):
    def __init__(self, address, ssl_port=None):
        self.host, _, port = (address or "").rpartition(":")
        self.port = int(port) if port else None
        self.ssl_port = ssl_port

    def start(self, ctx):
        ctx.tmp_root.chmod(0o755)
        if not services.tcp_open(self.host, self.port):
            raise RuntimeError(f"nothing listens on {self.host}:{self.port}")

    def env(self):
        return {"SLT_TEST_DIR_SHARED": "1"}

    def acquire(self):
        return 0, 0

    def release(self, i):
        pass

    def server(self, i):
        return self

    def watch(self, r, i):
        return self

    def pid(self):
        return None

    def crashed_during(self, i, generation):
        return None


class PostgresReference(ExternalServer):
    stateful = True

    def __init__(self, ctx):
        super().__init__(None)
        self.services = services.ServiceSet(log_dir=ctx.out_dir / "services", prefix="pgref")

    def start(self, ctx):
        image = f"serenedb/serenedb-test-postgres:{services.fixture_image_tag('postgres')}"
        ctx.tmp_root.chmod(0o755)
        resources = ctx.root / services.TEST_RESOURCES
        name = self.services.run("pgref", image, "-c", "max_connections=900", "-c", "fsync=off", ports=(5432,), extra=[
            "-v", f"{ctx.tmp_root}:{ctx.tmp_root}",
            "-v", f"{resources}:{resources}:ro",
            "-e", "POSTGRES_HOST_AUTH_METHOD=trust", "-e", "POSTGRES_INITDB_ARGS=--no-sync",
            "-e", "POSTGRES_DB=postgres"])
        services.wait_for("PostgreSQL", lambda: subprocess.run(
            ["docker", "exec", name, "pg_isready", "-h", "127.0.0.1", "-U", "postgres"],
            capture_output=True).returncode == 0, 120)
        host, port = self.services.address(name, 5432)
        self.host, self.port = host, int(port)

    def stop(self):
        self.services.stop()


def service_fixture_names(path, biglake, text=None):
    names = services.services_for_test(str(path), text)
    if biglake:
        names = ["biglake" if n == "iceberg" else n for n in names]
    return tuple(f"svc:{n}" for n in names)


class ServiceFactories(dict):
    def __missing__(self, name):
        service = name.removeprefix("svc:")
        if service == name:
            raise KeyError(name)
        return lambda ctx: ServicesFixture(ctx, [service])


def _runner_failure(log):
    what, last = None, ""
    try:
        with open(log, errors="replace") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                last = line
                if what is None:
                    what = "" if line == "Caused by:" else None
                elif not what:
                    what = line.rstrip(":")
                elif line.startswith("at "):
                    return f"{what} {line}"[:300]
    except OSError:
        return ""
    return (last if what is None else what)[:300]


def runner_labels(label):
    return ["--label", label, "--label", sys.platform]


def _runner_args(ctx, args, rel, engine, server, env, part=None, label="serenedb"):
    argv = [runner_binary(ctx), rel, "--host", server.host, "--port", str(server.port),
            "--engine", engine, "--jobs", "1", *runner_labels(label), "--shutdown-timeout", "60",
            "--retry-scale", f"{ctx.config.slowdown:g}"]
    if server.ssl_port:
        argv += ["--ssl-port", str(server.ssl_port)]
    if env.get("PGSOCKETDIR"):
        argv += ["--label", "pgsocket"]
    if CORPUS in rel:
        argv += ["--show-column-names", "false", "--flat-values", "true", "--hash-threshold", "8"]
    if part:
        argv += ["--part", f"{part[0]}/{part[1]}"]
    if args.override:
        argv += ["--override"]
    return argv


def corpus_parts(ctx, args, cost):
    if args.override:
        return 1
    return max(1, min(MAX_PARTS, round(cost / (PART_SECONDS * ctx.config.slowdown))))


def default_seconds(path, rel):
    if CORPUS in rel:
        return max(2.0, path.stat().st_size / 1e6 * CORPUS_SECONDS_PER_MB)
    return 30.0 if rel.endswith(".test_slow") else 2.0


def retry_seconds(text, env):
    seconds = 0.0
    for attempts, backoff in RETRY.findall(text):
        attempts, backoff = (env.get(v[1:], v) if v.startswith("$") else v for v in (attempts, backoff))
        if attempts.isdigit():
            seconds += int(attempts) * sum(int(n) * DURATION_UNIT_SECONDS[unit]
                                           for n, unit in re.findall(r"(\d+)(ms|s|m|h)", backoff))
    return seconds


def suite_of(path, suite):
    return "internet" if "_internet" in path.name.split(".", 1)[0] else suite


def unit_timeout(ctx, args, timeout, text, env=None):
    return timeout + retry_seconds(text, env or {}) * ctx.config.slowdown if args.override else timeout


def check_out_corpus(ctx):
    services.check_out(ctx.root, CORPUS_DIR)


def engines(args):
    return ENGINES[:1] if args.override else ENGINES


def sdb_tests(ctx, fast):
    base = sqllogic_dir(ctx)
    for path in find_tests(base / "sdb", fast):
        rel = str(path.relative_to(base))
        if not rel.startswith("sdb/faults/") or ctx.build.fault_injection:
            yield path, rel


def sqllogic_units(ctx, args, skips):
    if args.corpus:
        check_out_corpus(ctx)
    units = []
    pool = ("servers",) if args.server else ()
    shared = () if args.server else ("servers",)
    starts_servers = not args.server or ctx.build.dir
    for path, rel in sdb_tests(ctx, args.fast):
        if CORPUS in rel and not args.corpus:
            continue
        text = path.read_text(errors="replace")
        try:
            fixtures = service_fixture_names(path, args.biglake, text)
        except ValueError as e:
            raise SystemExit(str(e))
        if args.biglake and path.name.endswith("_fixture_iceberg.test_slow"):
            continue
        if args.biglake and "svc:biglake" not in fixtures:
            continue
        own = file_skip(path, text)
        alone = starts_servers and SERVER_WIDE.search(text) is not None
        for engine in engines(args):
            uid = f"sqllogic:{engine}:{rel}"
            skip = own or skipped(skips, uid)
            if skip:
                ctx.skips.append((uid, skip))
                continue
            cost, timeout = plan(ctx, uid, default_seconds(path, rel))
            timeout = unit_timeout(ctx, args, timeout, text)
            if CORPUS not in rel:
                inference = [f for f in fixtures if f in INFERENCE_FIXTURES]
                cpus = 1 + services.INFERENCE_CPUS * len(inference)
                if inference:
                    timeout = max(timeout, INFERENCE_TIMEOUT)
                units.append(Unit(uid, suite_of(path, "sqllogic"),
                                  _sqllogic_run(ctx, args, rel, engine, alone=alone),
                                  cpus=cpus, mem_gb=OWN_SERVER_MEM_GB if alone else 0.3,
                                  fixtures=fixtures if alone else pool + fixtures,
                                  shared=() if alone else shared, cost=cost,
                                  timeout=timeout, group=f"sqllogic:{rel}"))
                continue
            parts = corpus_parts(ctx, args, cost)
            for k in range(1, parts + 1):
                part = (k, parts) if parts > 1 else None
                units.append(Unit(f"{uid}#{k}/{parts}" if part else uid, "sqllogic",
                                  _sqllogic_run(ctx, args, rel, engine, part), cpus=1, mem_gb=0.3,
                                  fixtures=pool + fixtures, shared=shared, cost=cost / parts,
                                  timeout=max(ctx.timeout_floor, timeout / parts)))
    return units


def postgres_units(ctx, args, skips):
    base = sqllogic_dir(ctx)
    if args.corpus:
        check_out_corpus(ctx)
    units = []
    for path in find_tests(base / "pg", args.fast):
        rel = str(path.relative_to(base))
        if CORPUS in rel and not args.corpus:
            continue
        text = path.read_text(errors="replace")
        try:
            fixtures = service_fixture_names(path, False, text)
        except ValueError as e:
            raise SystemExit(str(e))
        own = file_skip(path, text)
        for engine in engines(args):
            uid = f"postgres:{engine}:{rel}"
            skip = own or skipped(skips, uid)
            if skip:
                ctx.skips.append((uid, skip))
                continue
            cost, timeout = plan(ctx, uid, default_seconds(path, rel))
            timeout = unit_timeout(ctx, args, timeout, text)
            units.append(Unit(uid, suite_of(path, "postgres"),
                              _shared_run(ctx, args, rel, engine, "pgref", "postgres"),
                              cpus=1, mem_gb=0.3, fixtures=("pgref",) + fixtures, cost=cost,
                              timeout=timeout, group=f"postgres:{rel}"))
    return units


def duck_units(ctx, args, skips):
    bundled = ctx.build.dir and ctx.build.bin("sqllogictest").is_file()
    if not bundled and not os.environ.get("DUCKDB_LIB_DIR"):
        raise SystemExit("the duck suite runs on DuckDB's library: set DUCKDB_LIB_DIR to the directory of "
                         "DuckDB 2.0.1's libduckdb.so (tests/sqllogic/README.md)")
    base = sqllogic_dir(ctx)
    units = []
    for path in find_tests(base / "duck", args.fast):
        rel = str(path.relative_to(base))
        uid = f"duck:{DUCK_ENGINE}:{rel}"
        text = path.read_text(errors="replace")
        skip = file_skip(path, text) or skipped(skips, uid)
        if skip:
            ctx.skips.append((uid, skip))
            continue
        cost, timeout = plan(ctx, uid, default_seconds(path, rel))
        try:
            fixtures = service_fixture_names(path, False, text)
        except ValueError as e:
            raise SystemExit(str(e))
        units.append(Unit(uid, suite_of(path, "duck"), _duck_run(ctx, args, rel), cpus=1, mem_gb=1.0,
                          cost=cost, timeout=unit_timeout(ctx, args, timeout, text), group=f"duck:{rel}",
                          fixtures=fixtures))
    return units


def _duck_run(ctx, args, rel):
    def run(r):
        argv = [runner_binary(ctx), rel, "--engine", DUCK_ENGINE, "--jobs", "1", *runner_labels("duckdb"),
                "--shutdown-timeout", "60", "--retry-scale", f"{ctx.config.slowdown:g}"]
        if args.override:
            argv += ["--override"]
        out = r.outcome(r.exec(argv, env=THREADS, cwd=sqllogic_dir(ctx)))
        if out.status == FAILED and not out.signature:
            out.detail = _runner_failure(r.log) or out.detail
        return out

    return run


def _private_run(ctx, args, rel, engine, part):
    def run(r):
        server = Server(ctx, r.dir / "server", threads=server_threads(), listen_ssl=True,
                        profile_dir=r.profile_dir, extra_env={"POSTGRES_PASSWORD": "postgres"},
                        settings=SERVER_SETTINGS).start()
        r.stack_pids = lambda: (server.pid(),)
        try:
            res = r.exec(_runner_args(ctx, args, rel, engine, server, r.env, part),
                         cwd=sqllogic_dir(ctx))
        finally:
            stop = server.stop()
        out = private_outcome(r.outcome(res, san_dirs=(server.san_dir,)), stop, server)
        if out.status in (STUCK, CRASHED):
            return out
        if out.status == FAILED and not out.signature:
            out.detail = _runner_failure(r.log) or out.detail
        return out

    return run


def _shared_run(ctx, args, rel, engine, fixture, label, part=None):
    def run(r):
        pool = r.fixture(fixture)
        i, generation = pool.acquire()
        try:
            server = pool.watch(r, i)
            res = r.exec(_runner_args(ctx, args, rel, engine, server, r.env, part, label),
                         cwd=sqllogic_dir(ctx))
        finally:
            pool.release(i)
        out = r.outcome(res)
        crash = pool.crashed_during(i, generation)
        if crash:
            return Outcome(CRASHED, f"shared serened died during this unit: {crash}", signature=crash)
        if out.status == FAILED and not out.signature:
            out.detail = _runner_failure(r.log) or out.detail
        return out

    return run


def _sqllogic_run(ctx, args, rel, engine, part=None, alone=False):
    private = _private_run(ctx, args, rel, engine, part)
    shared = _shared_run(ctx, args, rel, engine, "servers", "serenedb", part)

    def run(r):
        if alone or (r.alone and not args.server):
            return private(r)
        return shared(r)

    return run


def recovery_units(ctx, args, skips):
    base = sqllogic_dir(ctx)
    units = []
    for path in find_tests(base / "recovery", args.fast):
        rel = str(path.relative_to(base))
        text = path.read_text(errors="replace")
        try:
            fixtures = service_fixture_names(path, args.biglake, text)
        except ValueError as e:
            raise SystemExit(str(e))
        if args.biglake and (path.name.endswith("_fixture_iceberg.test_slow")
                             or "svc:biglake" not in fixtures):
            continue
        uid = f"recovery:{rel}"
        skip = file_skip(path, text) or skipped(skips, uid)
        if skip:
            ctx.skips.append((uid, skip))
            continue
        cost, timeout = plan(ctx, uid, 60.0 if rel.endswith(".test_slow") else 10.0)
        timeout = unit_timeout(ctx, args, timeout, text, RECOVERY_RETRY)
        units.append(Unit(uid, suite_of(path, "recovery"), _recovery_run(ctx, args, rel), cpus=2, mem_gb=1.5,
                          fixtures=fixtures, cost=cost, timeout=timeout))
    return units


def _recovery_run(ctx, args, rel):
    def run(r):
        server = RestartingServer(ctx, r.dir / "server", threads=server_threads(),
                                  profile_dir=r.profile_dir).start()
        r.stack_pids = lambda: (server.pid(),)
        env = {"SDB_DATADIR": str(server.datadir), **RECOVERY_RETRY}
        try:
            res = r.exec(_runner_args(ctx, args, rel, "pg-wire-simple", server.server, r.env),
                         cwd=sqllogic_dir(ctx), env=env)
        finally:
            stop = server.stop()
        out = r.outcome(res, san_dirs=(server.server.san_dir,))
        if out.status in (STUCK, CRASHED):
            return out
        unplanned = sorted({rc for rc in server.exits if rc not in PLANNED_EXITS})
        if stop and stop[0] == "stuck":
            return Outcome(STUCK, "serened did not stop on SIGTERM at the end of the test",
                           signature="serened stop stuck")
        if unplanned:
            sig = server.server.crash_signature()
            return Outcome(CRASHED, f"serened exited with {unplanned} (planned: 0, 75): {sig}",
                           signature=sig)
        if out.status == FAILED and not out.signature:
            out.detail = _runner_failure(r.log) or out.detail
        return out

    return run


def fixture_factories(ctx, args):
    factories = ServiceFactories()
    if args.server:
        factories["servers"] = lambda c: ExternalServer(args.server, args.server_ssl_port)
        factories["pgref"] = lambda c: ExternalServer(args.server, args.server_ssl_port)
        return factories
    factories["servers"] = lambda c: ServerPool(c, count=args.servers or max(
        1, c.jobs // c.config.units_per_server), threads=server_threads(),
        extra_env={"POSTGRES_PASSWORD": "postgres"}, settings=SERVER_SETTINGS)
    factories["pgref"] = PostgresReference
    return factories
