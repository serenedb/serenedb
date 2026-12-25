import os
import signal
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "scripts" / "ci")]

import ccache_s3  # noqa: E402
from testlib import store  # noqa: E402


def call(port, method, path, data=None):
    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", data=data, method=method)
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, b""


@pytest.fixture
def proxy(monkeypatch):
    objects = {}

    def read(key):
        if key.endswith("broken"):
            raise RuntimeError("GET s3:ccache/broken: HTTP 403 AccessDenied")
        return objects.get(key)

    def write(key, data):
        if key.endswith("broken"):
            raise OSError("connection reset")
        objects[key] = data

    monkeypatch.setattr(store, "read", read)
    monkeypatch.setattr(store, "write", write)
    monkeypatch.setattr(store, "exists", lambda key: key in objects)
    counts = ccache_s3.Counts()
    server = ThreadingHTTPServer(("127.0.0.1", 0), ccache_s3.handler(counts))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield server.server_address[1], objects, counts
    server.shutdown()
    server.server_close()


def test_ccache_reads_and_writes_its_entries_under_ccache_in_the_store(proxy):
    port, objects, counts = proxy
    assert call(port, "GET", "/ccache/ab/cdef") == (404, b"")
    assert call(port, "PUT", "/ccache/ab/cdef", b"entry") == (201, b"")
    assert objects == {"ccache/ab/cdef": b"entry"}
    assert call(port, "GET", "/ccache/ab/cdef") == (200, b"entry")
    assert call(port, "HEAD", "/ccache/ab/cdef")[0] == 200
    assert call(port, "HEAD", "/ccache/ab/none")[0] == 404
    assert str(counts) == "1 hits, 1 misses, 1 writes, 0 errors"


def test_only_ccache_entries_are_served_and_a_store_failure_is_a_miss_for_ccache(proxy, capsys):
    port, objects, counts = proxy
    for method in ("GET", "HEAD"):
        assert call(port, method, "/bundles/b.tar.zst")[0] == 400
        assert call(port, method, "/ccache/../bundles/b.tar.zst")[0] == 400
    assert call(port, "PUT", "/results/r.parquet", b"x")[0] == 400
    assert call(port, "GET", "/ccache/ab/broken")[0] == 502
    assert call(port, "PUT", "/ccache/ab/broken", b"x")[0] == 502
    assert objects == {}
    assert str(counts) == "0 hits, 0 misses, 0 writes, 2 errors"
    assert "ccache_s3: GET ccache/ab/broken: GET s3:ccache/broken: HTTP 403 AccessDenied" in capsys.readouterr().err


class Store(BaseHTTPRequestHandler):
    objects = {}

    def do_GET(self):
        body = self.objects.get(self.path)
        self.send_response(200 if body is not None else 404)
        self.send_header("Content-Length", str(len(body or b"")))
        self.end_headers()
        self.wfile.write(body or b"")

    def do_PUT(self):
        self.objects[self.path] = self.rfile.read(int(self.headers["Content-Length"]))
        self.send_response(200)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, *args):
        pass


def test_the_command_writes_its_port_serves_until_sigterm_and_prints_what_it_did(tmp_path):
    backend = ThreadingHTTPServer(("127.0.0.1", 0), Store)
    threading.Thread(target=backend.serve_forever, daemon=True).start()
    env = {k: v for k, v in os.environ.items() if k != "SDB_STORE_S3"}
    env["SDB_STORE_HOST"] = f"http://127.0.0.1:{backend.server_address[1]}"
    port_file = tmp_path / "port"
    proc = subprocess.Popen([sys.executable, "-I", str(ROOT / "scripts" / "ci" / "ccache_s3.py"),
                             "--port-file", str(port_file)], env=env, stderr=subprocess.PIPE, text=True)
    try:
        for _ in range(100):
            if port_file.exists():
                break
            time.sleep(0.05)
        port = int(port_file.read_text())
        assert call(port, "PUT", "/ccache/ab/cdef", b"entry") == (201, b"")
        assert call(port, "GET", "/ccache/ab/cdef") == (200, b"entry")
        assert Store.objects == {"/store/ccache/ab/cdef": b"entry"}
        proc.send_signal(signal.SIGTERM)
        assert proc.wait(timeout=10) == 0
        assert proc.stderr.read() == "ccache in S3: 1 hits, 0 misses, 1 writes, 0 errors\n"
    finally:
        proc.kill()
        backend.shutdown()
        backend.server_close()
