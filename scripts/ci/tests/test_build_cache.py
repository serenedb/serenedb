import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

CI = Path(__file__).resolve().parents[1]
STUBS = {
    "ip": 'case "$5" in 192.0.2.1) echo "2: eth0 inet 192.0.2.1/26" ;; esac',
    "curl": 'for url; do :; done; case "$url" in *192.0.2.2:*) printf 404 ;; *192.0.2.3:*) printf 403 ;; '
            '*) printf 000; exit 7 ;; esac',
    "docker": "exit 1",
    "df": 'echo Avail; echo "$FREE"',
    "ccache": 'printf "cache_size_kibibyte\\t%d\\n" $((USED * 1024 * 1024))',
}
HOST_STUBS = {
    "ssh": '[[ "$1" != -t ]] || shift; host=$1; shift; if [[ "$*" == "uname -m" ]]; then '
           'if [[ "$host" == 192.0.2.9 ]]; then echo aarch64; else echo x86_64; fi; '
           'else exec "$LOGIN_SHELL" -c "$*"; fi',
    "sudo": '[[ -x "$1" ]] && echo "$*" >>"$SUDO_LOG"; exit "$SUDO_EXIT"',
}


def container_args(tmp_path, conf=None):
    env = dict(os.environ, CCACHE_HOST_DIR=str(tmp_path / "cache"), CCACHE_HOST_CONF=str(tmp_path / "ccache.conf"))
    if conf is not None:
        (tmp_path / "ccache.conf").write_text(conf)
    script = 'source "$0"; ccache_s3 "$1"; ccache_container; printf "%s\\n" "${CCACHE_ARGS[@]}"'
    res = subprocess.run(["bash", "-euc", script, str(CI / "ccache.sh"), "s3://some-bucket?region=eu-central-1"],
                         env=env, capture_output=True, text=True, check=True)
    return res.stdout.splitlines()


@pytest.fixture
def setup(tmp_path):
    for name, body in STUBS.items():
        (tmp_path / name).write_text(f"#!/bin/bash\n{body}\n")
        (tmp_path / name).chmod(0o755)
    env = dict(os.environ, PATH=f"{tmp_path}:{os.environ['PATH']}", FREE="1000", USED="0")
    return lambda *args, **more: subprocess.run([str(CI.parent / "setup_build_cache.sh"), *args], env={**env, **more},
                                                capture_output=True, text=True)


def test_a_ci_build_asks_the_peers_of_its_machine_before_s3(tmp_path):
    args = container_args(tmp_path, "max_size = 1TB\nremote_storage = http://192.0.2.2:8641 read-only\n")
    assert args[-1] == ("CCACHE_REMOTE_STORAGE=http://192.0.2.2:8641 read-only "
                        "http://127.0.0.1:8641/ccache @operation-timeout=60000")
    assert f"{tmp_path}/ccache.conf:/usr/local/etc/ccache.conf:ro" in args
    assert not [a for a in args if "MAXSIZE" in a]


def test_a_ci_build_on_a_machine_without_peers_asks_only_s3(tmp_path):
    args = container_args(tmp_path, "max_size = 1TB\nremote_storage = \n")
    assert args[-1] == "CCACHE_REMOTE_STORAGE=http://127.0.0.1:8641/ccache @operation-timeout=60000"
    assert f"{tmp_path}/ccache.conf:/usr/local/etc/ccache.conf:ro" in args


def test_a_vm_nobody_set_up_makes_its_own_cache_and_asks_only_s3(tmp_path):
    args = container_args(tmp_path)
    assert args[-1] == "CCACHE_REMOTE_STORAGE=http://127.0.0.1:8641/ccache @operation-timeout=60000"
    assert "CCACHE_MAXSIZE=100GB" in args
    assert (tmp_path / "cache").is_dir()


def test_every_machine_takes_the_same_peers_and_leaves_itself_out(setup):
    res = setup("--peers", "192.0.2.1,192.0.2.2,192.0.2.3,192.0.2.4")
    assert res.returncode == 0, res.stderr
    asked = re.search(r"remote_storage = (.*)", res.stdout).group(1)
    assert re.findall(r"http://([0-9.]+):8641 read-only", asked) == ["192.0.2.2", "192.0.2.3", "192.0.2.4"]
    assert re.findall(r"allow (.+);", res.stdout) == ["127.0.0.1", "192.0.2.2", "192.0.2.3", "192.0.2.4"]
    assert ":/cache:ro" in res.stdout
    assert res.stdout.splitlines()[-3:] == [
        "192.0.2.2 lets this machine read its cache",
        "192.0.2.3 refuses this machine: its --peers lack it",
        "192.0.2.4 does not answer: run this there",
    ]


def test_a_machine_on_another_network_keeps_to_its_own_cache(setup):
    res = setup()
    assert res.returncode == 0, res.stderr
    assert re.search(r"^ *remote_storage = $", res.stdout, re.M)
    assert "docker run" not in res.stdout
    assert "listen" not in res.stdout


def test_an_aws_machine_asks_s3_through_a_signing_proxy_only_it_reaches(setup):
    res = setup("--s3", "s3://some-bucket/some/prefix?region=eu-central-1", "--max-size", "50GB")
    assert res.returncode == 0, res.stderr
    assert "remote_storage = http://127.0.0.1:8641/some/prefix/ccache " in res.stdout
    assert "max_size = 50GB" in res.stdout
    assert "--port 127.0.0.1:8641 --name s3 --region eu-central-1 " \
           "--host some-bucket.s3.eu-central-1.amazonaws.com" in res.stdout


@pytest.mark.parametrize("free, used, size", [
    ("1000", "0", 500), ("360", "90", 250), ("260", "90", 150), ("120", "90", 100), ("60", "0", 30),
])
def test_the_cache_takes_what_leaves_200_gb_free(setup, free, used, size):
    assert f"max_size = {size}GiB" in setup("--peers", "192.0.2.1", FREE=free, USED=used).stdout


@pytest.mark.parametrize("args", [
    ["--s3", "some-bucket"], ["--s3", "s3://some-bucket"], ["--unknown"],
    ["--peers", "192.0.2.2", "--s3", "s3://some-bucket?region=eu-central-1"],
])
def test_wrong_arguments_print_the_usage(setup, args):
    res = setup(*args)
    assert res.returncode == 2
    assert "usage: sudo" in res.stderr


def set_up_hosts(tmp_path, shell, *args, sudo_exit=0):
    if not shutil.which(shell):
        pytest.skip(f"no {shell} here")
    for name, body in HOST_STUBS.items():
        (tmp_path / name).write_text(f"#!/bin/bash\n{body}\n")
        (tmp_path / name).chmod(0o755)
    remote = tmp_path / "remote"
    remote.mkdir()
    log = tmp_path / "sudo.log"
    log.touch()
    env = dict(os.environ, PATH=f"{tmp_path}:{os.environ['PATH']}", TMPDIR=str(remote), LOGIN_SHELL=shell,
               SUDO_LOG=str(log), SUDO_EXIT=str(sudo_exit))
    res = subprocess.run([str(CI.parent / "setup_dev_toolchain.sh"), *args], env=env, capture_output=True, text=True)
    assert not list(remote.iterdir()), "a machine keeps the scripts"
    return res, [line.split()[1:] for line in log.read_text().splitlines()]


@pytest.mark.parametrize("shell", ["bash", "zsh", "fish"])
def test_one_command_sets_up_every_machine_with_the_peers_of_its_architecture(tmp_path, shell):
    res, ran = set_up_hosts(tmp_path, shell, "--yes", "--force", "--hosts", "192.0.2.1,192.0.2.9,192.0.2.2")
    assert res.returncode == 0, res.stderr
    amd64 = ["--peers", "192.0.2.1,192.0.2.2", "--yes", "--force"]
    assert ran == [amd64, ["--peers", "192.0.2.9", "--yes", "--force"], amd64]


@pytest.mark.parametrize("shell", ["bash", "zsh", "fish"])
def test_a_machine_that_fails_stops_the_ones_after_it(tmp_path, shell):
    res, ran = set_up_hosts(tmp_path, shell, "--hosts", "192.0.2.1,192.0.2.2", sudo_exit=3)
    assert res.returncode == 3
    assert ran == [["--peers", "192.0.2.1,192.0.2.2"]]


def test_an_aws_vm_makes_the_cache_dir_for_builds_of_branches_whose_script_does_not():
    cache = re.search(r"^CCACHE_CACHE=(.+)$", (CI / "ccache.sh").read_text(), re.M).group(1)
    made = re.search(r"^install -d -o \$user_name -g \$user_name (.+)$",
                     (CI / "aws" / "templates" / "user-data.sh").read_text(), re.M).group(1).split()
    assert cache in made
