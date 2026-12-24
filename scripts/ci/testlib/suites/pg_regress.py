import os
import subprocess
import sys

import regress
import services

from ..scheduler import Unit
from ..servers import Server, private_outcome
from . import plan, skipped

STATEMENT_TIMEOUT_S = 8.0
POSTGRES_SLOTS = 8
POSTGRES_LIBDIR = "/usr/lib/postgresql/18/lib"
POSTGRES_UNITS = "postgres:pg-regress:"


def results_dir(ctx, target):
    return ctx.out_dir / "pg-regress" / target


def schedule(ctx):
    services.check_out(ctx.root, "third_party/postgres")
    return regress.schedule(regress.REGRESS)


def pg_regress_units(ctx, args, skips):
    units = []
    for test in schedule(ctx):
        uid = f"pg-regress:{test}"
        skip = skipped(skips, uid)
        if skip:
            ctx.skips.append((uid, skip))
            continue
        cost, timeout = plan(ctx, uid, regress.default_seconds(test))
        units.append(Unit(uid, "pg-regress", _serened_run(ctx, args, test), cpus=1, mem_gb=1.0, cost=cost,
                          timeout=timeout))
    return units


def postgres_units(ctx, args, skips):
    units = []
    for i, test in enumerate(schedule(ctx)):
        uid = f"{POSTGRES_UNITS}{test}"
        skip = skipped(skips, uid)
        if skip:
            ctx.skips.append((uid, skip))
            continue
        cost, timeout = plan(ctx, uid, regress.default_seconds(test))
        units.append(Unit(uid, "postgres", _postgres_run(ctx, args, test), cpus=1, mem_gb=1.0, cost=cost,
                          timeout=timeout, group=f"pg-regress-postgres:{i % POSTGRES_SLOTS}"))
    return units


def _argv(ctx, args, r, test, host, port, target):
    argv = [sys.executable, str(ctx.root / "tests" / "pg_regress" / "regress.py"), test, "--host", host,
            "--port", str(port), "--work", str(r.tmp / "pg_regress"), "--out", str(r.dir / "pg_regress"),
            "--result", str(results_dir(ctx, target) / f"{test}.json"), "--target", target]
    if target == "postgres":
        argv += ["--libdir", POSTGRES_LIBDIR]
    else:
        argv += ["--statement-timeout", str(STATEMENT_TIMEOUT_S * ctx.config.slowdown)]
    if args.override:
        argv.append("--record")
    return argv


def _summary(r, test):
    if not r.log.exists():
        return ""
    lines = r.log.read_text(errors="replace").splitlines()
    return next((ln for ln in lines if ln.startswith(f"{test}: ")), "")


def _serened_run(ctx, args, test):
    def run(r):
        server = Server(ctx, r.dir / "server", profile_dir=r.profile_dir, cwd=r.tmp).start()
        r.stack_pids = lambda: (server.pid(),)
        try:
            res = r.exec(_argv(ctx, args, r, test, server.host, server.port, "serenedb"))
        finally:
            stop = server.stop()
        out = private_outcome(r.outcome(res, san_dirs=(server.san_dir,)), stop, server)
        if not out.signature:
            out.detail = _summary(r, test) or out.detail
        return out

    return run


def _postgres_run(ctx, args, test):
    def run(r):
        uid, gid = os.getuid(), os.getgid()
        passwd = r.tmp / "passwd"
        passwd.write_text(f"root:x:0:0:root:/root:/bin/sh\npostgres:x:{uid}:{gid}::/var/lib/postgresql:/bin/sh\n")
        pg = services.ServiceSet(log_dir=r.dir / "services", prefix="pgregress")
        try:
            image = f"serenedb/serenedb-test-postgres:{services.fixture_image_tag('postgres')}"
            name = pg.run("postgres", image, "-c", "fsync=off", ports=(5432,), extra=[
                "--user", f"{uid}:{gid}", "-v", f"{passwd}:/etc/passwd:ro",
                "-v", f"{r.tmp}:{r.tmp}",
                "-e", "POSTGRES_HOST_AUTH_METHOD=trust",
                "-e", "POSTGRES_INITDB_ARGS=--no-locale --encoding=UTF8 --no-sync"])
            services.wait_for("PostgreSQL", lambda: subprocess.run(
                ["docker", "exec", name, "pg_isready", "-h", "127.0.0.1", "-U", "postgres"],
                capture_output=True).returncode == 0, 120)
            host, port = pg.address(name, 5432)
            res = r.exec(_argv(ctx, args, r, test, host, port, "postgres"))
        finally:
            pg.stop()
        out = r.outcome(res)
        if not out.signature:
            out.detail = _summary(r, test) or out.detail
        return out

    return run


def summarize(ctx):
    for target in ("serenedb", "postgres"):
        found = results_dir(ctx, target)
        if any(found.glob("*.json")):
            head = regress.report(found).splitlines()[0]
            print(f"pg-regress against {target}: {head} (per file and per error: {found / 'summary.txt'})")
