import http.server
import os
import re
import subprocess
import threading
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parents[1]
DOCKER_STUB = r"""#!/usr/bin/env python3
import os, sys

args = sys.argv[1:]
if args[:2] == ["image", "inspect"]:
    print("sha256:stub")
elif args[:1] == ["run"]:
    with open(os.environ["DOCKER_LOG"], "a") as log:
        for source in (args[i + 1].split(":")[0] for i, a in enumerate(args) if a == "-v"):
            log.write(f"{source} {os.path.isdir(source) and os.access(source, os.W_OK)}\n")
    sys.exit(1)
"""


class NoBundles(http.server.BaseHTTPRequestHandler):
    def do_HEAD(self):
        self.send_response(404)
        self.end_headers()

    do_GET = do_HEAD

    def log_message(self, *args):
        pass


def test_the_compiler_cache_of_a_fresh_machine_is_the_builds_own_before_docker_mounts_it(tmp_path):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "docker").write_text(DOCKER_STUB)
    (bin_dir / "docker").chmod(0o755)
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    (workspace / "scripts").symlink_to(SCRIPTS.parent)
    ccache = tmp_path / "data" / ".ccache"
    log = tmp_path / "docker.log"
    store = http.server.ThreadingHTTPServer(("127.0.0.1", 0), NoBundles)
    threading.Thread(target=store.serve_forever, daemon=True).start()
    env = dict(os.environ, PATH=f"{bin_dir}:{os.environ['PATH']}", DOCKER_LOG=str(log), WORKSPACE=str(workspace),
               CCACHE_HOST_DIR=str(ccache), CARGO_HOME_CACHE=str(tmp_path / "cargo-home"),
               CARGO_TARGET_CACHE=str(tmp_path / "cargo-target"), SDB_BUNDLE_CACHE=str(tmp_path / "bundles"),
               SDB_MACHINE_LOCKS=str(tmp_path / "locks"), SDB_STORE_HOST=f"http://127.0.0.1:{store.server_port}")
    for name in ("SDB_STORE_S3", "SDB_DOCKER_OWNER", "GITHUB_OUTPUT"):
        env.pop(name, None)
    try:
        res = subprocess.run(["bash", str(SCRIPTS / "build_bundle.sh"), "dev", "--suite", "sdb"], env=env,
                             capture_output=True, text=True, timeout=300)
    finally:
        store.shutdown()
    assert log.is_file(), res.stdout + res.stderr
    assert f"{ccache} True" in log.read_text().splitlines()


def test_an_aws_vm_makes_the_compiler_cache_dir_for_builds_of_branches_whose_script_does_not():
    ccache = re.search(r'CCACHE_HOST_DIR:=([^}"]+)', (SCRIPTS / "build_bundle.sh").read_text()).group(1)
    made = re.search(r"^install -d -o \$user_name -g \$user_name (.+)$",
                     (SCRIPTS / "aws" / "templates" / "user-data.sh").read_text(), re.M).group(1).split()
    assert ccache in made


def test_only_a_build_vm_turns_aslr_off_and_a_benchmark_vm_keeps_it_as_clickbenchs_machines_do():
    runners = (SCRIPTS / "aws" / "runners.tf").read_text()

    def pool(header):
        return runners.split(header, 1)[1].split("\n      }\n", 1)[0]

    assert re.search(r'^ +userdata_post_install += "sysctl -w kernel\.randomize_va_space=0"$',
                     pool('"build-${arch}" => {'), re.M)
    assert "randomize_va_space" not in pool("local.bench_machines : ") + pool("\n      test = {")
    assert "randomize_va_space" not in (SCRIPTS / "aws" / "templates" / "user-data.sh").read_text()
