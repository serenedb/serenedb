import os
import socket
import subprocess
import time

LABEL = "serenedb.graph-bench"


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def identity():
    return f"{os.getuid()}:{os.getgid()}"


def docker(*argv, timeout=None, check=True):
    res = subprocess.run(["docker", *argv], capture_output=True, text=True, timeout=timeout)
    if check and res.returncode != 0:
        raise RuntimeError(f"docker {argv[0]} failed ({res.returncode}): {(res.stderr or res.stdout)[-2000:]}")
    return res.stdout


def run(image, *command, memory, name=None, owner="", env=None, volumes=(), detach=False, options=(), timeout=None):
    argv = ["run", "--rm", "--network", "host", "--user", identity(), "--label", f"{LABEL}={owner}", "--memory",
            f"{memory}g", "--memory-swap", f"{memory}g"]
    if name:
        argv += ["--name", name]
    if detach:
        argv.append("-d")
    for key, value in (env or {}).items():
        argv += ["-e", f"{key}={value}"]
    for source, target in volumes:
        argv += ["-v", f"{source}:{target}"]
    return docker(*argv, *options, image, *command, timeout=timeout)


def running(name):
    return docker("ps", "-q", "--filter", f"name=^{name}$", check=False).strip() != ""


def stop(name, grace=60):
    docker("stop", "-t", str(grace), name, check=False)
    deadline = time.monotonic() + grace + 30
    while time.monotonic() < deadline and docker("ps", "-aq", "--filter", f"name=^{name}$", check=False).strip():
        time.sleep(0.5)


def logs(name, lines=50):
    res = subprocess.run(["docker", "logs", "--tail", str(lines), name], capture_output=True, text=True)
    return (res.stdout + res.stderr)[-4000:]


def reap(owner):
    ids = docker("ps", "-aq", "--filter", f"label={LABEL}={owner}", check=False).split()
    if ids:
        docker("rm", "-f", *ids, check=False)
    return len(ids)
