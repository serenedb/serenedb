import base64
import fcntl
import hashlib
import hmac
import http.client
import importlib.util
import json
import os
import random
import re
import shutil
import socket
import string
import subprocess
import tempfile
import time
import urllib.parse
import urllib.request
from email.utils import formatdate
from pathlib import Path

REPO = Path(__file__).resolve().parents[3]
FIXTURES = REPO / "tests" / "sqllogic" / "fixtures"

MINIO_IMAGE = "pgsty/minio:RELEASE.2026-08-04T00-00-00Z"
POD_IMAGE = "alpine:3.22"
AZURITE_IMAGE = "mcr.microsoft.com/azure-storage/azurite:3.37.0"
ICEBERG_REST_IMAGE = "apache/iceberg-rest-fixture:1.10.1"
KEV_IMAGE = "serenedb/serenedb-test-kev:1.0-0.5b-1534a08c"
CLICKHOUSE_IMAGE = "clickhouse/clickhouse-server:24.8"
PUBLIC_IMAGES = (MINIO_IMAGE, POD_IMAGE, AZURITE_IMAGE, ICEBERG_REST_IMAGE, CLICKHOUSE_IMAGE)
DOWNLOAD_SECONDS = 7200
AZURITE_ACCOUNT = "devstoreaccount1"
AZURITE_KEY = ("Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/"
               "K1SZFPTOtr/KBHBeksoGMGw==")

SUFFIX_SERVICES = {
    "_s3": ("minio",),
    "_azure": ("azurite",),
    "_iceberg": ("iceberg",),
    "_ollama": ("ollama",),
    "_kev": ("kev",),
    "_pgscan": ("postgres",),
    "_pgscan_tls": ("postgres",),
    "_chscan": ("clickhouse",),
    "_adbc": ("adbc",),
    "_adbcpg": ("adbc", "postgres"),
}
DEPENDS = {"iceberg": ("minio",)}
ICEBERG_DATA = "${RESOURCES}/tests/iceberg"
TEST_RESOURCES = "tests/resources"
TEST_RESOURCES_USE = re.compile(r"""[${]TEST_RESOURCES\b|\bTEST_RESOURCES\s*(?:[+/]|,\s*f?["'])""")
TEST_RESOURCES_DIRECTORY = re.compile(r"""\bTEST_RESOURCES\}?(?:\s*\+\s*f?["'])?/(\w+)""")
DUCKDB_S3_BUCKETS = ("test-bucket", "test-bucket-2", "test-bucket-public")
DUCKDB_S3_PRESIGNED = {
    "S3_SMALL_CSV_PRESIGNED_URL": ("phonenumbers.csv", "duckdb/data/csv/phonenumbers.csv"),
    "S3_SMALL_PARQUET_PRESIGNED_URL": ("t1.parquet", "duckdb/data/parquet-testing/glob/t1.parquet"),
    "S3_LARGE_PARQUET_PRESIGNED_URL": ("lineitem_large.parquet", None),
}
DUCKDB_AZURE_CONTAINERS = (("testing-private", None), ("testing-public", "blob"), ("writes", None))
DUCKDB_POSTGRES_FIXTURES = ("all_pg_types.sql", "decimals.sql", "other.sql")
INFERENCE_CPUS = min(8, os.cpu_count() or 8)
MAX_CPU_SHARES = 262144


def _download(fetch, attempts=4):
    for attempt in range(attempts):
        try:
            return fetch()
        except subprocess.CalledProcessError:
            if attempt == attempts - 1:
                raise
        time.sleep(2 ** attempt)


def check_out(root, submodule, directory=None):
    partial = directory and not os.environ.get("CI")
    lock = Path(tempfile.gettempdir()) / f"sdb-checkout-{hashlib.sha256(str(root).encode()).hexdigest()[:12]}.lock"

    def git(*args, cwd=root, **kwargs):
        return subprocess.run(["git", "-C", str(cwd), *args], **{"check": True, **kwargs})

    def download(*args, cwd=root):
        return _download(lambda: git(*args, cwd=cwd))

    with open(lock, "w") as held:
        fcntl.flock(held, fcntl.LOCK_EX)
        path = Path(root) / submodule
        if partial and not _cloned(git, submodule):
            url = git("config", "-f", ".gitmodules", f"submodule.{submodule}.url", capture_output=True,
                      text=True).stdout.strip()
            download("clone", "-q", "--no-checkout", "--depth=1", "--filter=blob:none", url, submodule)
            git("submodule", "absorbgitdirs", submodule)
            git("sparse-checkout", "set", "--cone", directory, cwd=path)
        download("submodule", "update", "--init", "--checkout", "--depth=1", submodule)
        if directory:
            sparse = git("sparse-checkout", "list", cwd=path, check=False, capture_output=True, text=True)
            if sparse.returncode == 0 and not partial:
                download("sparse-checkout", "disable", cwd=path)
            elif sparse.returncode == 0 and directory not in sparse.stdout.splitlines():
                download("sparse-checkout", "add", directory, cwd=path)
        download("checkout-index", "--all", "--force", "--quiet", cwd=path)


def _cloned(git, submodule):
    git_dir = git("rev-parse", "--path-format=absolute", "--git-path", f"modules/{submodule}", capture_output=True,
                  text=True).stdout.strip()
    return Path(git_dir).exists()


def resources_read_in(path, text):
    directories = TEST_RESOURCES_DIRECTORY.findall(text)
    if len(directories) != len(TEST_RESOURCES_USE.findall(text)):
        raise ValueError(f"{path}: a test names the directory of tests/resources it reads right after the variable: "
                         "${TEST_RESOURCES}/<directory>/ in SQL, {TEST_RESOURCES}/<directory>/ in python")
    return [f"resources/{directory}" for directory in sorted(set(directories))]


def adbc_driver(name):
    if path := os.environ.get(f"ADBC_{name.upper()}_DRIVER"):
        return path
    if name == "duckdb":
        if directory := os.environ.get("DUCKDB_LIB_DIR"):
            return str(Path(directory) / "libduckdb.so")
        raise RuntimeError("DuckDB's library is missing: set DUCKDB_LIB_DIR to its directory "
                           "(tests/sqllogic/README.md) or ADBC_DUCKDB_DRIVER to the library")
    spec = importlib.util.find_spec(f"adbc_driver_{name}")
    if spec is None:
        raise RuntimeError(f"the ADBC {name} driver is missing: install adbc-driver-{name} "
                           f"(scripts/ci/test-data-requirements.txt) or set ADBC_{name.upper()}_DRIVER to its library")
    return str(Path(spec.origin).parent / f"libadbc_driver_{name}.so")


def fixture_image_tag(name):
    dockerfile = (FIXTURES / name / "Dockerfile").read_text()
    m = re.search(r"^ARG [A-Z_]*VERSION=(\S+)", dockerfile, re.M)
    digest = hashlib.sha256((FIXTURES / name / "Dockerfile").read_bytes()).hexdigest()[:8]
    return f"{m.group(1) if m else 'latest'}-{digest}"


def services_for_test(path):
    name = os.path.basename(path)
    stem, ext = os.path.splitext(name)
    stem = re.sub(r"(\.\d+)?\.gen$", "", stem)
    found = []
    for suffix, services in SUFFIX_SERVICES.items():
        if stem.endswith(suffix):
            if ext != ".test_slow":
                raise ValueError(f"{path}: a test that starts a service must be named *.test_slow")
            found = list(services)
    try:
        text = Path(path).read_text(errors="replace")
    except OSError:
        return found
    return found + (["iceberg-data"] if ICEBERG_DATA in text else []) + resources_read_in(path, text)


def with_dependencies(names):
    out = []
    for name in names:
        for dep in DEPENDS.get(name, ()):
            if dep not in out:
                out.append(dep)
        if name not in out:
            out.append(name)
    return out


def _tag():
    return "".join(random.choice(string.ascii_lowercase + string.digits) for _ in range(4))


def _owner_args():
    owner = os.environ.get("SDB_DOCKER_OWNER")
    return ["--label", f"serenedb.owner={owner}"] if owner else []


def _inference_args(threads_variable):
    return ["--cpu-shares", str(MAX_CPU_SHARES), "-e", f"{threads_variable}={INFERENCE_CPUS}"]


class DockerError(subprocess.CalledProcessError):
    def __str__(self):
        return f"{super().__str__()} {' '.join(self.stderr.decode(errors='replace').split())[-1000:]}"


def _docker(*args, check=True, capture=False, input_bytes=None, timeout=600):
    done = subprocess.run(["docker", *args], input=input_bytes, timeout=timeout,
                          stdout=subprocess.PIPE if capture else subprocess.DEVNULL, stderr=subprocess.PIPE)
    if check and done.returncode != 0:
        raise DockerError(done.returncode, done.args, done.stdout, done.stderr)
    return done


def _fetch(image):
    if _docker("image", "inspect", image, check=False).returncode != 0:
        _download(lambda: _docker("pull", image, timeout=DOWNLOAD_SECONDS))


def wait_for(what, predicate, timeout, interval=1.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(interval)
    raise RuntimeError(f"{what} not ready within {timeout:.0f}s")


def tcp_open(host, port, timeout=2.0):
    try:
        with socket.create_connection((host, int(port)), timeout):
            return True
    except OSError:
        return False


_wait = wait_for


class ServiceSet:
    def __init__(self, bind=None, host=None, log_dir=None, prefix="sdb"):
        self.bind = bind or os.environ.get("SDB_SERVICE_BIND", "127.0.0.1")
        self.host = host or os.environ.get("SDB_SERVICE_HOST", self.bind)
        self.netns = os.environ.get("SDB_SERVICE_NETNS", "")
        self.log_dir = Path(log_dir) if log_dir else None
        self.name = f"{_tag()}-{prefix}-{os.getpid()}"
        self.network = None
        self.containers = {}
        self.pods = {}
        self.started = set()
        self.env = {}
        self.tmp_dirs = []
        self.volumes = []

    def _ensure_network(self):
        if self.network is None:
            self.network = f"{self.name}-net"
            _docker("network", "create", *_owner_args(), self.network)
        return self.network

    def pod(self, peer, fixed_ports):
        if self.netns or peer in self.pods:
            return
        name = f"{self.name}-{peer}-pod"
        publish = [a for ip, port in fixed_ports for a in ("-p", f"{ip}:{port}:{port}")]
        _fetch(POD_IMAGE)
        _docker("run", "-d", "--name", name, *_owner_args(), "--network", self._ensure_network(),
                *publish, POD_IMAGE, "sleep", "infinity")
        self.pods[peer] = name
        self.containers[f"{peer}-pod"] = name

    def join(self, peer, container):
        if not self.netns:
            self.pods[peer] = container

    def run(self, service, image, *args, ports=(), fixed_ports=(), extra=(), peer=None):
        name = f"{self.name}-{service}"
        if fixed_ports or peer:
            if self.netns:
                network = ["--network", self.netns]
            elif peer:
                self.pod(peer, fixed_ports)
                network = ["--network", f"container:{self.pods[peer]}"]
            else:
                network = ["--network", self._ensure_network()]
                network += [a for ip, port in fixed_ports for a in ("-p", f"{ip}:{port}:{port}")]
        else:
            network = ["--network", self._ensure_network()]
            for port in ports:
                network += ["-p", f"{self.bind}::{port}"]
        self.containers[service] = name
        _fetch(image)
        _docker("run", "-d", "--name", name, *_owner_args(), *network, *extra, image, *args)
        return name

    def oneshot(self, service, image, args, extra=(), peer=None, timeout=300):
        name = f"{self.name}-{service}"
        if self.netns:
            network = ["--network", self.netns]
        elif peer:
            network = ["--network", f"container:{self.pods[peer]}"]
        else:
            network = ["--network", self._ensure_network()]
        _fetch(image)
        res = _docker("run", "--rm", "--name", name, *_owner_args(), *network, *extra, image, *args,
                      check=False, capture=True, timeout=timeout)
        if res.returncode != 0:
            raise RuntimeError(f"{service} failed: {res.stderr.decode()[-1000:]}")

    def volatile_volume(self, service, target):
        root = Path(os.environ.get("SDB_TEST_TMP_ROOT", tempfile.gettempdir()))
        root.mkdir(parents=True, exist_ok=True)
        base = Path(tempfile.mkdtemp(prefix=f"sdb-{service}-", dir=root))
        self.tmp_dirs.append(base)
        for part in ("lower", "upper", "work"):
            (base / part).mkdir()
        (base / "upper").chmod(0o1777)
        volume = f"{self.name}-{service}-data"
        _docker("volume", "create", *_owner_args(), "--opt", "type=overlay", "--opt", "device=overlay", "--opt",
                f"o=lowerdir={base}/lower,upperdir={base}/upper,workdir={base}/work,volatile", volume)
        self.volumes.append(volume)
        return ["--mount", f"type=volume,src={volume},dst={target},volume-nocopy"]

    def address(self, name, port):
        return self.host, self._port(name, port)

    def _port(self, name, port):
        out = _docker("port", name, f"{port}/tcp", capture=True).stdout.decode()
        for line in out.splitlines():
            return line.rsplit(":", 1)[1].strip()
        raise RuntimeError(f"{name} publishes no port {port}")

    _run = run

    def start(self, names):
        for name in with_dependencies(names):
            if name not in self.started:
                if name.startswith("resources/"):
                    check_out(REPO, TEST_RESOURCES, name.removeprefix("resources/"))
                else:
                    getattr(self, "_start_" + name.replace("-", "_"))()
                self.started.add(name)
        return dict(self.env)

    def _start_iceberg_data(self):
        subprocess.run([str(REPO / "scripts" / "ensure_iceberg_fixture.sh")], check=True)

    def _start_biglake(self):
        self.env.update(biglake_env())

    def _start_minio(self):
        access, secret, bucket = "minioadmin", "minioadmin", "testbucket"
        name = self._run("minio", MINIO_IMAGE, "server", "/data", "--console-address", ":9001",
                         ports=(9000,), extra=["--ulimit", "nofile=65536:65536",
                                               *self.volatile_volume("minio", "/data"),
                                               "-e", f"MINIO_ROOT_USER={access}",
                                               "-e", f"MINIO_ROOT_PASSWORD={secret}"])
        _wait("MinIO", lambda: _docker("exec", name, "mc", "alias", "set", "local",
                                      "http://127.0.0.1:9000", access, secret,
                                      check=False).returncode == 0, 60)
        _docker("exec", name, "mc", "mb", f"local/{bucket}")
        self.env.update(MINIO_HOST=self.host, MINIO_PORT=self._port(name, 9000),
                        MINIO_ACCESS_KEY=access, MINIO_SECRET_KEY=secret, MINIO_BUCKET=bucket)
        self._provision_duckdb_s3(name)

    def _provision_duckdb_s3(self, name):
        for b in DUCKDB_S3_BUCKETS:
            _docker("exec", name, "mc", "mb", f"local/{b}")
        _docker("exec", name, "mc", "version", "enable", "local/test-bucket")
        _docker("exec", name, "mc", "anonymous", "set", "download", "local/test-bucket-public")
        check_out(REPO, TEST_RESOURCES, "duckdb")
        e = self.env
        for var, (key, source) in DUCKDB_S3_PRESIGNED.items():
            if source:
                _docker("exec", "-i", name, "mc", "pipe", f"local/test-bucket/presigned/{key}",
                        input_bytes=(REPO / TEST_RESOURCES / source).read_bytes())
            e[var] = _s3_presign(e["MINIO_HOST"], e["MINIO_PORT"], "test-bucket", f"presigned/{key}",
                                 e["MINIO_ACCESS_KEY"], e["MINIO_SECRET_KEY"])

    def _start_azurite(self):
        container = "testcont"
        name = self._run("azurite", AZURITE_IMAGE, "azurite-blob", "--blobHost", "0.0.0.0",
                         "--skipApiVersionCheck", ports=(10000,))
        port = self._port(name, 10000)
        _wait("Azurite", lambda: _azurite_create_container(self.host, port, container), 60)
        self.env.update(
            AZURITE_BLOB_CONTAINER=container,
            AZURITE_CONNECTION_STRING=(
                f"DefaultEndpointsProtocol=http;AccountName={AZURITE_ACCOUNT};"
                f"AccountKey={AZURITE_KEY};BlobEndpoint=http://{self.host}:{port}/{AZURITE_ACCOUNT};"),
        )
        self._provision_duckdb_azure(port)

    def _provision_duckdb_azure(self, port):
        for container, access in DUCKDB_AZURE_CONTAINERS:
            _azurite_create_container(self.host, port, container, access)
        check_out(REPO, TEST_RESOURCES, "duckdb_azure")
        data = REPO / TEST_RESOURCES / "duckdb_azure" / "data"
        for path in sorted(p for p in data.rglob("*") if p.is_file()):
            body = path.read_bytes()
            for container in ("testing-private", "testing-public"):
                _azurite_put_blob(self.host, port, container, str(path.relative_to(data)), body)

    def _start_iceberg(self):
        check_out(REPO, TEST_RESOURCES, "duckdb_iceberg")
        minio = self.containers["minio"]
        name = self._run("iceberg", ICEBERG_REST_IMAGE, ports=(8181,), extra=[
            "--ulimit", "nofile=65536:65536",
            "-e", f"AWS_ACCESS_KEY_ID={self.env['MINIO_ACCESS_KEY']}",
            "-e", f"AWS_SECRET_ACCESS_KEY={self.env['MINIO_SECRET_KEY']}",
            "-e", "AWS_REGION=us-east-1",
            "-e", f"CATALOG_WAREHOUSE=s3://{self.env['MINIO_BUCKET']}/warehouse/",
            "-e", "CATALOG_IO__IMPL=org.apache.iceberg.aws.s3.S3FileIO",
            "-e", f"CATALOG_S3_ENDPOINT=http://{minio}:9000",
            "-e", "CATALOG_S3_PATH__STYLE__ACCESS=true",
            "-e", "CATALOG_URI=jdbc:sqlite:/tmp/iceberg_catalog.db?journal_mode=WAL&synchronous=OFF&busy_timeout=30000",
        ])
        url = f"http://{self.host}:{self._port(name, 8181)}"
        warehouse = "demo"

        def answering():
            try:
                with urllib.request.urlopen(f"{url}/v1/config?warehouse={warehouse}", timeout=3) as r:
                    return r.status == 200
            except Exception:
                return False

        _wait("iceberg-rest", answering, 90)
        e = self.env
        self.env.update(
            ICEBERG_REST_URL=url,
            ICEBERG_WAREHOUSE=warehouse,
            ICEBERG_FIXTURES=str(REPO / TEST_RESOURCES / "duckdb_iceberg" / "data" / "persistent"),
            ICEBERG_BOOTSTRAP=(
                "CREATE OR REPLACE PERSISTENT SECRET iceberg_ci_storage (TYPE S3, "
                f"KEY_ID '{e['MINIO_ACCESS_KEY']}', SECRET '{e['MINIO_SECRET_KEY']}', "
                f"ENDPOINT '{e['MINIO_HOST']}:{e['MINIO_PORT']}', URL_STYLE 'path', USE_SSL false, "
                f"SCOPE 's3://{e['MINIO_BUCKET']}/warehouse/');"),
            ICEBERG_SERVER_OPTIONS=(
                f"warehouse '{warehouse}', uri '{url}', authorization_type 'none'"),
        )

    def _start_ollama(self):
        image = f"serenedb/serenedb-test-ollama:{fixture_image_tag('ollama')}"
        name = self._run("ollama", image, ports=(11434,), extra=_inference_args("LLAMA_ARG_THREADS"))
        _wait("Ollama", lambda: _docker("exec", name, "ollama", "list",
                                       check=False).returncode == 0, 60)
        model = os.environ.get("OLLAMA_MODEL", "all-minilm")
        chat = os.environ.get("OLLAMA_CHAT_MODEL", "qwen2.5:0.5b")
        for m in (model, chat):
            if _docker("exec", name, "ollama", "show", m, check=False).returncode != 0:
                raise RuntimeError(f"Ollama model {m} is not in {image}; add it to "
                                   "tests/sqllogic/fixtures/ollama/Dockerfile")
        port = self._port(name, 11434)
        for path, body in (("/api/embed", {"model": model, "input": "warm", "keep_alive": -1}),
                           ("/api/generate", {"model": chat, "prompt": "", "keep_alive": -1})):
            request = urllib.request.Request(
                f"http://{self.host}:{port}{path}", data=json.dumps(body).encode(),
                headers={"Content-Type": "application/json"})
            with urllib.request.urlopen(request, timeout=600) as r:
                r.read()
        self.env.update(OLLAMA_HOST=self.host, OLLAMA_PORT=port,
                        OLLAMA_MODEL=model, OLLAMA_CHAT_MODEL=chat)

    def _start_kev(self):
        name = self._run("kev", KEV_IMAGE, ports=(8009,), extra=_inference_args("OMP_NUM_THREADS"))
        probe = "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8009/v1/models')"
        _wait("Kev", lambda: _docker("exec", name, "python", "-c", probe,
                                    check=False).returncode == 0, 180)
        self.env.update(KEV_HOST=self.host, KEV_PORT=self._port(name, 8009))

    def _start_postgres(self):
        sock_root = Path(os.environ.get("SDB_SERVICE_SOCKET_ROOT", tempfile.gettempdir()))
        sock_root.mkdir(parents=True, exist_ok=True)
        sock = Path(tempfile.mkdtemp(prefix="sdb-pgsocket-", dir=sock_root))
        sock.chmod(0o777)
        self.tmp_dirs.append(sock)
        image = f"serenedb/serenedb-test-postgres:{fixture_image_tag('postgres')}"
        name = self._run("postgres", image, "-c", "wal_level=logical",
                         "-c", "max_replication_slots=64", "-c", "max_wal_senders=64",
                         "-c", "max_connections=1000", "-c", "fsync=off", ports=(5432,),
                         extra=["-v", f"{sock}:/var/run/postgresql",
                                "-e", "POSTGRES_HOST_AUTH_METHOD=trust",
                                "-e", "POSTGRES_INITDB_ARGS=--no-sync",
                                "-e", "POSTGRES_DB=postgres"])
        _wait("postgres", lambda: _docker("exec", name, "pg_isready", "-h", "127.0.0.1", "-U",
                                         "postgres", check=False).returncode == 0, 60)
        self.env.update(PGHOST=self.host, PGPORT=self._port(name, 5432), PGUSER="postgres",
                        PGDATABASE="postgres", PGSOCKETDIR=str(sock))
        self._provision_duckdb_postgres(name)

    def _provision_duckdb_postgres(self, name):
        def psql(db, sql=None, data=None):
            args = ["exec", "-i", name, "psql", "-h", "127.0.0.1", "-U", "postgres", "-d", db,
                    "-v", "ON_ERROR_STOP=1", "-q"]
            _docker(*args, *(["-c", sql] if sql else []), input_bytes=data)

        for db in ("postgis", "postgresscanner"):
            psql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 LOCALE 'C.UTF-8'")
        psql("postgis", "CREATE EXTENSION postgis")
        check_out(REPO, TEST_RESOURCES, "duckdb_postgres")
        for fixture in DUCKDB_POSTGRES_FIXTURES:
            psql("postgresscanner", data=(REPO / TEST_RESOURCES / "duckdb_postgres" / "test" / fixture).read_bytes())

    def _start_adbc(self):
        self.env.update({f"ADBC_{name.upper()}_DRIVER": adbc_driver(name)
                         for name in ("sqlite", "postgresql", "duckdb")})

    def _start_clickhouse(self):
        fixtures_sql = FIXTURES / "clickhouse" / "01_init.sql"
        name = self._run("clickhouse", CLICKHOUSE_IMAGE, ports=(8123,), extra=[
            "-e", "CLICKHOUSE_SKIP_USER_SETUP=1",
            "--health-cmd", 'clickhouse-client --query "SELECT 1"',
            "--health-interval", "5s", "--health-timeout", "3s", "--health-retries", "3",
            "--health-start-period", "60s",
        ])
        _wait("clickhouse", lambda: _docker("exec", name, "clickhouse-client", "--query",
                                           "SELECT 1", check=False).returncode == 0, 60)
        _docker("exec", "-i", name, "clickhouse-client", "--multiquery",
                input_bytes=fixtures_sql.read_bytes())

        def loaded():
            res = _docker("exec", name, "clickhouse-client", "--query",
                          "SELECT count() FROM system.tables WHERE database='chtest'",
                          check=False, capture=True)
            out = res.stdout.decode().strip()
            return out.isdigit() and int(out) >= 3

        _wait("clickhouse fixtures", loaded, 60)
        port = self._port(name, 8123)

        def answering():
            try:
                with urllib.request.urlopen(f"http://{self.host}:{port}/ping", timeout=3) as r:
                    return r.status == 200
            except Exception:
                return False

        _wait("clickhouse http interface", answering, 60)
        self.env.update(CHHOST=self.host, CHPORT=port, CHUSER="default")

    def logs(self):
        if not self.log_dir:
            return
        self.log_dir.mkdir(parents=True, exist_ok=True)
        for name in self.containers.values():
            res = _docker("logs", name, check=False, capture=True)
            (self.log_dir / f"{name}.log").write_bytes(res.stdout + res.stderr)

    def health(self):
        dead = []
        for service, name in self.containers.items():
            res = _docker("inspect", "-f", "{{.State.Status}} exit={{.State.ExitCode}} "
                          "oom={{.State.OOMKilled}}", name, check=False, capture=True)
            state = res.stdout.decode().strip() or "gone"
            if not state.startswith("running"):
                dead.append(f"{service}: {state}")
        return dead

    def stop(self):
        self.logs()
        for name in self.containers.values():
            _docker("rm", "-fv", name, check=False)
        self.containers.clear()
        for volume in self.volumes:
            _docker("volume", "rm", "-f", volume, check=False)
        self.volumes.clear()
        if self.network:
            _docker("network", "rm", self.network, check=False)
            self.network = None
        for d in self.tmp_dirs:
            shutil.rmtree(d, ignore_errors=True)
            if d.exists():
                _docker("run", "--rm", *_owner_args(), "-v", f"{d.parent}:/parent", POD_IMAGE,
                        "rm", "-rf", f"/parent/{d.name}", check=False)
        self.tmp_dirs.clear()


def _azurite_request(host, port, path, query="", headers=None, body=b"", timeout=2):
    path = urllib.parse.quote(path)
    ms = {"x-ms-date": formatdate(usegmt=True), "x-ms-version": "2021-08-06", **(headers or {})}
    length = str(len(body)) if body else ""
    kind = "application/octet-stream" if body else ""
    to_sign = (f"PUT\n\n\n{length}\n\n{kind}\n\n\n\n\n\n\n"
               + "".join(f"{k}:{v}\n" for k, v in sorted(ms.items()))
               + f"/{AZURITE_ACCOUNT}/{AZURITE_ACCOUNT}/{path}"
               + "".join(f"\n{k}:{v}" for k, v in sorted(p.split("=", 1) for p in query.split("&") if p)))
    sig = base64.b64encode(hmac.new(base64.b64decode(AZURITE_KEY), to_sign.encode(),
                                    hashlib.sha256).digest()).decode()
    conn = http.client.HTTPConnection(host, int(port), timeout=timeout)
    conn.request("PUT", f"/{AZURITE_ACCOUNT}/{path}" + (f"?{query}" if query else ""), body=body,
                 headers={**ms, "Authorization": f"SharedKey {AZURITE_ACCOUNT}:{sig}",
                          "Content-Length": str(len(body)), **({"Content-Type": kind} if kind else {})})
    return conn.getresponse().status


def _azurite_create_container(host, port, container, public_access=None):
    try:
        status = _azurite_request(host, port, container, "restype=container",
                                  {"x-ms-blob-public-access": public_access} if public_access else None)
    except OSError:
        return False
    if status in (201, 409):
        return True
    raise RuntimeError(f"Azurite container create failed: {status}")


def _azurite_put_blob(host, port, container, blob, body):
    status = _azurite_request(host, port, f"{container}/{blob}", headers={"x-ms-blob-type": "BlockBlob"},
                              body=body, timeout=60)
    if status != 201:
        raise RuntimeError(f"Azurite upload of {container}/{blob} failed: {status}")


def _s3_presign(host, port, bucket, key, access, secret, region="us-east-1", expires=7 * 24 * 3600):
    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    scope = f"{stamp[:8]}/{region}/s3/aws4_request"
    path = f"/{bucket}/{urllib.parse.quote(key)}"
    query = "&".join(f"{k}={urllib.parse.quote(v, safe='~')}" for k, v in sorted({
        "X-Amz-Algorithm": "AWS4-HMAC-SHA256", "X-Amz-Credential": f"{access}/{scope}", "X-Amz-Date": stamp,
        "X-Amz-Expires": str(expires), "X-Amz-SignedHeaders": "host"}.items()))
    request = f"GET\n{path}\n{query}\nhost:{host}:{port}\n\nhost\nUNSIGNED-PAYLOAD"
    signing = ("AWS4" + secret).encode()
    for part in (stamp[:8], region, "s3", "aws4_request"):
        signing = hmac.new(signing, part.encode(), hashlib.sha256).digest()
    to_sign = f"AWS4-HMAC-SHA256\n{stamp}\n{scope}\n{hashlib.sha256(request.encode()).hexdigest()}"
    return f"http://{host}:{port}{path}?{query}&X-Amz-Signature=" + \
        hmac.new(signing, to_sign.encode(), hashlib.sha256).hexdigest()


def biglake_env():
    project = os.environ["BIGLAKE_PROJECT"]
    catalog = os.environ["BIGLAKE_CATALOG"]

    def lit(s):
        return "'" + s.replace("'", "''") + "'"

    if os.environ.get("BIGLAKE_CLIENT_EMAIL"):
        body = (f"TYPE ICEBERG, PROVIDER google, CLIENT_EMAIL {lit(os.environ['BIGLAKE_CLIENT_EMAIL'])}, "
                f"PRIVATE_KEY {lit(os.environ['BIGLAKE_PRIVATE_KEY'])}, "
                f"PRIVATE_KEY_ID {lit(os.environ.get('BIGLAKE_PRIVATE_KEY_ID', ''))}, "
                f"EXTRA_HTTP_HEADERS MAP {{'x-goog-user-project': {lit(project)}}}")
    else:
        adc_path = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS",
                                  os.path.expanduser("~/.config/gcloud/application_default_credentials.json"))
        adc = json.loads(Path(adc_path).read_text())
        if adc.get("type") == "service_account":
            body = (f"TYPE ICEBERG, PROVIDER google, CLIENT_EMAIL {lit(adc['client_email'])}, "
                    f"PRIVATE_KEY {lit(adc['private_key'])}, "
                    f"PRIVATE_KEY_ID {lit(adc.get('private_key_id', ''))}, "
                    f"EXTRA_HTTP_HEADERS MAP {{'x-goog-user-project': {lit(project)}}}")
        else:
            body = ("TYPE ICEBERG, OAUTH2_GRANT_TYPE 'refresh_token', "
                    "OAUTH2_SERVER_URI 'https://oauth2.googleapis.com/token', "
                    f"CLIENT_ID {lit(adc['client_id'])}, CLIENT_SECRET {lit(adc['client_secret'])}, "
                    f"REFRESH_TOKEN {lit(adc['refresh_token'])}, "
                    f"EXTRA_HTTP_HEADERS MAP {{'x-goog-user-project': {lit(project)}}}")
    return {
        "ICEBERG_BOOTSTRAP": f"CREATE OR REPLACE PERSISTENT SECRET iceberg_ci_catalog ({body});",
        "ICEBERG_SERVER_OPTIONS": (
            f"warehouse 'bl://projects/{project}/catalogs/{catalog}', "
            "uri 'https://biglake.googleapis.com/iceberg/v1/restcatalog', secret 'iceberg_ci_catalog'"),
    }


class IcebergRestFixture:
    def __init__(self, prefix="sdbstress"):
        self.services = ServiceSet(prefix=prefix)
        self.env = {}

    def start(self, timeout=90.0):
        keys = ("MINIO_HOST", "MINIO_PORT", "MINIO_ACCESS_KEY", "MINIO_SECRET_KEY",
                "MINIO_BUCKET", "ICEBERG_REST_URL", "ICEBERG_WAREHOUSE")
        if os.environ.get("ICEBERG_REST_URL"):
            self.env = {k: os.environ[k] for k in keys if k in os.environ}
            return self.env
        env = self.services.start(["iceberg"])
        self.env = {k: env[k] for k in keys}
        return self.env

    def stop(self):
        self.services.stop()
