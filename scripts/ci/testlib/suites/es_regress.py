import secrets
import shutil
import subprocess
import sys

import services

from ..scheduler import PASSED, Unit
from ..servers import Server, private_outcome
from . import plan, skipped

VERSION = "9.6.0"
IMAGE = f"docker.elastic.co/elasticsearch/elasticsearch:{VERSION}"


def start_reference(docker, password):
    extra = docker.volatile_volume("elasticsearch", "/usr/share/elasticsearch/data")
    name = docker.run("elasticsearch", IMAGE, ports=(9200,), extra=[
        *extra, "-e", "discovery.type=single-node", "-e", "xpack.security.http.ssl.enabled=false",
        "-e", "ingest.geoip.downloader.enabled=false", "-e", f"ELASTIC_PASSWORD={password}",
        "-e", "ES_JAVA_OPTS=-Xms512m -Xmx512m -XX:ActiveProcessorCount=2"])

    def ready():
        if dead := docker.health():
            raise RuntimeError(f"Elasticsearch failed to start: {dead}")
        return subprocess.run(["docker", "exec", name, "curl", "-fs", "--max-time", "2",
                               "-u", f"elastic:{password}", "http://localhost:9200/"],
                              capture_output=True).returncode == 0

    services.wait_for("Elasticsearch", ready, 120)
    host, port = docker.address(name, 9200)
    return f"http://{host}:{port}"


def es_regress_units(ctx, args, skips):
    units = []
    for manifest in sorted((ctx.root / "tests" / "es_regress").glob("*.sha256")):
        uid = f"es-regress:{manifest.stem}"
        if skip := skipped(skips, uid):
            ctx.skips.append((uid, skip))
            continue
        cost, timeout = plan(ctx, uid, 45.0)
        units.append(Unit(uid, "es-regress", _run(ctx, args, manifest.stem), cpus=4, mem_gb=3.0, cost=cost,
                          timeout=timeout))
    return units


def _run(ctx, args, name):
    def run(r):
        out = r.dir / "es-regress"
        docker = services.ServiceSet(log_dir=r.dir / "services", prefix="esregress")
        password = secrets.token_hex(16)
        try:
            url = start_reference(docker, password)
            server = Server(ctx, r.dir / "server", http_listeners=(("es",),), threads=2,
                            profile_dir=r.profile_dir, cwd=r.tmp).start()
            r.stack_pids = lambda: (server.pid(),)
            try:
                argv = [sys.executable, str(ctx.root / "tests" / "es_regress" / "compare.py"), name,
                        "--reference", url, "--version", VERSION, "--out", str(out),
                        "--serened", f"http://{server.host}:{server.http_port('es')}"]
                if args.override:
                    argv.append("--record")
                res = r.exec(argv, env={"ES_REGRESS_PASSWORD": password})
            finally:
                stop = server.stop()
        finally:
            docker.stop()
        result = private_outcome(r.outcome(res, san_dirs=(server.san_dir,)), stop, server)
        if (out / "summary.txt").is_file():
            shutil.copytree(out, ctx.out_dir / "es-regress" / name, dirs_exist_ok=True)
            if args.override and result.status == PASSED:
                shutil.copyfile(out / "failing.txt", ctx.root / "tests" / "es_regress" / "failing" / f"{name}.txt")
        return result

    return run


def summarize(ctx):
    for summary in sorted((ctx.out_dir / "es-regress").glob("*/summary.txt")):
        print(f"es-regress:{summary.parent.name}: {summary.read_text().splitlines()[0]} (per request: {summary})")
