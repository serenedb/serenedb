import http.server
import json
import os
import re
import subprocess
import sys
import threading
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parents[1]
DOCKER_STUB = f"#!{sys.executable}\n" + r"""
import json, os, sys

args = sys.argv[1:]
if args[:2] == ["image", "inspect"]:
    print("sha256:stub")
elif args[0] in ("run", "rm"):
    sources = [args[i + 1].split(":")[0] for i, a in enumerate(args) if a == "-v"]
    with open(os.environ["DOCKER_LOG"], "a") as log:
        print(json.dumps({"args": args, "writable": [s for s in sources if os.access(s, os.W_OK)]}), file=log)
    if args[:2] == ["run", "-d"]:
        print("signer-id")
        sys.exit(int(os.environ.get("SIGNER_FAILS", 0)))
    sys.exit(args[0] == "run")
"""
CI_STUB = r"""#!/bin/bash
case "$2" in
image) echo image:tag ;;
digest) echo 0123 ;;
locate) echo none ;;
esac
"""


class NoBundles(http.server.BaseHTTPRequestHandler):
    def do_HEAD(self):
        self.send_response(404)
        self.end_headers()

    do_GET = do_HEAD

    def log_message(self, *args):
        pass


def build(tmp_path, stubs, vendor="Amazon EC2", **env):
    (tmp_path / "sys_vendor").write_text(f"{vendor}\n")
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name, body in stubs.items():
        (bin_dir / name).write_text(body)
        (bin_dir / name).chmod(0o755)
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    (workspace / "scripts").symlink_to(SCRIPTS.parent)
    log = tmp_path / "docker.log"
    full = {k: v for k, v in os.environ.items() if k not in ("SDB_STORE_S3", "SDB_DOCKER_OWNER", "GITHUB_OUTPUT")}
    full.update(PATH=f"{bin_dir}:{os.environ['PATH']}", DOCKER_LOG=str(log), WORKSPACE=str(workspace),
                CCACHE_HOST_DIR=str(tmp_path / "data" / ".ccache"), CCACHE_HOST_CONF=str(tmp_path / "ccache.conf"),
                CCACHE_HOST_VENDOR=str(tmp_path / "sys_vendor"), CI_HOST_SLICE=str(tmp_path / "ci.slice"),
                CARGO_HOME_CACHE=str(tmp_path / "cargo-home"), CARGO_TARGET_CACHE=str(tmp_path / "cargo-target"),
                SDB_BUNDLE_CACHE=str(tmp_path / "bundles"), SDB_MACHINE_LOCKS=str(tmp_path / "locks"), **env)
    res = subprocess.run(["bash", str(SCRIPTS / "build_bundle.sh"), "dev", "--suite", "sdb"], env=full,
                         capture_output=True, text=True, timeout=300)
    assert log.is_file(), res.stdout + res.stderr
    return [json.loads(line) for line in log.read_text().splitlines()]


def test_the_compiler_cache_of_a_fresh_machine_is_the_builds_own_before_docker_mounts_it(tmp_path):
    store = http.server.ThreadingHTTPServer(("127.0.0.1", 0), NoBundles)
    threading.Thread(target=store.serve_forever, daemon=True).start()
    try:
        [compile] = build(tmp_path, {"docker": DOCKER_STUB}, SDB_STORE_HOST=f"http://127.0.0.1:{store.server_port}")
    finally:
        store.shutdown()
    assert str(tmp_path / "data" / ".ccache") in compile["writable"]
    assert "--network" not in compile["args"]


def test_a_build_on_our_own_machine_never_asks_s3(tmp_path):
    (tmp_path / "ccache.conf").write_text("remote_storage = http://192.0.2.2:8641 read-only\n")
    [compile] = build(tmp_path, {"docker": DOCKER_STUB, "python3": CI_STUB}, vendor="Supermicro",
                      SDB_STORE_S3="s3://some-bucket?region=eu-central-1")
    assert "--network" not in compile["args"]
    assert "CCACHE_REMOTE_STORAGE=http://192.0.2.2:8641 read-only" in compile["args"]


def test_a_build_on_a_machine_people_work_on_takes_the_cpu_they_leave(tmp_path):
    (tmp_path / "ci.slice").touch()
    [compile] = build(tmp_path, {"docker": DOCKER_STUB, "python3": CI_STUB}, vendor="Supermicro")
    assert compile["args"][compile["args"].index("--cgroup-parent") + 1] == "ci.slice"


def test_a_build_on_an_aws_vm_compiles_beside_a_signer_of_its_own_and_removes_it(tmp_path):
    signer, compile, removed = build(tmp_path, {"docker": DOCKER_STUB, "python3": CI_STUB},
                                     SDB_STORE_S3="s3://some-bucket?region=eu-central-1", SDB_DOCKER_OWNER="ci-box-1")
    assert signer["args"][:5] == ["run", "-d", "--rm", "--label", "serenedb.owner=ci-box-1"]
    assert signer["args"][signer["args"].index("--host") + 1] == "some-bucket.s3.eu-central-1.amazonaws.com"
    assert compile["args"][compile["args"].index("--network") + 1] == "container:signer-id"
    assert "--cgroup-parent" not in compile["args"]
    assert "CCACHE_REMOTE_STORAGE=http://127.0.0.1:8641/ccache @operation-timeout=60000" in compile["args"]
    assert removed["args"] == ["rm", "-f", "signer-id"]


def test_a_signer_that_does_not_start_costs_only_the_s3_cache(tmp_path):
    _, compile = build(tmp_path, {"docker": DOCKER_STUB, "python3": CI_STUB},
                       SDB_STORE_S3="s3://some-bucket?region=eu-central-1", SIGNER_FAILS="1")
    assert "--network" not in compile["args"]
    assert "CCACHE_REMOTE_STORAGE=" in compile["args"]


def test_only_a_build_vm_turns_aslr_off_and_a_benchmark_vm_keeps_it_as_clickbenchs_machines_do():
    runners = (SCRIPTS / "aws" / "runners.tf").read_text()

    def pool(header):
        return runners.split(header, 1)[1].split("\n      }\n", 1)[0]

    assert re.search(r'^ +userdata_post_install += "sysctl -w kernel\.randomize_va_space=0"$',
                     pool('"build-${arch}" => {'), re.M)
    assert "randomize_va_space" not in pool("local.bench_machines : ") + pool("\n      test = {")
    assert "randomize_va_space" not in (SCRIPTS / "aws" / "templates" / "user-data.sh").read_text()
