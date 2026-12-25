#!/usr/bin/env python3
import argparse
import os
import signal
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from testlib import store  # noqa: E402

PREFIX = "/ccache/"


class Counts:
    def __init__(self):
        self.lock = threading.Lock()
        self.values = {"hits": 0, "misses": 0, "writes": 0, "errors": 0}

    def add(self, name):
        with self.lock:
            self.values[name] += 1

    def __str__(self):
        return ", ".join(f"{v} {k}" for k, v in self.values.items())


def handler(counts):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def key(self):
            path = self.path.split("?", 1)[0]
            return path.lstrip("/") if path.startswith(PREFIX) and "/../" not in path else None

        def reply(self, code, body=b""):
            self.send_response(code)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        def failed(self, key, e):
            counts.add("errors")
            self.log_error("%s %s: %s", self.command, key, e)
            self.reply(502)

        def do_GET(self):
            key = self.key()
            if key is None:
                return self.reply(400)
            try:
                data = store.read(key)
            except (OSError, RuntimeError) as e:
                return self.failed(key, e)
            counts.add("misses" if data is None else "hits")
            self.reply(404) if data is None else self.reply(200, data)

        def do_HEAD(self):
            key = self.key()
            if key is None:
                return self.reply(400)
            try:
                found = store.exists(key)
            except (OSError, RuntimeError) as e:
                return self.failed(key, e)
            self.reply(200 if found else 404)

        def do_PUT(self):
            data = self.rfile.read(int(self.headers.get("Content-Length") or 0))
            key = self.key()
            if key is None:
                return self.reply(400)
            try:
                store.write(key, data)
            except (OSError, RuntimeError) as e:
                return self.failed(key, e)
            counts.add("writes")
            self.reply(201)

        def log_message(self, fmt, *args):
            pass

        def log_error(self, fmt, *args):
            sys.stderr.write(f"ccache_s3: {fmt % args}\n")

    return Handler


def main(argv=None):
    ap = argparse.ArgumentParser(description="serve ccache's HTTP remote storage on 127.0.0.1 from the CI store, "
                                             "under ccache/, until SIGTERM")
    ap.add_argument("--port-file", required=True, help="where to write the port it listens on")
    args = ap.parse_args(argv)
    counts = Counts()
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler(counts))
    server.daemon_threads = True
    signal.signal(signal.SIGTERM, lambda *_: threading.Thread(target=server.shutdown).start())
    tmp = f"{args.port_file}.tmp"
    Path(tmp).write_text(f"{server.server_address[1]}\n")
    os.replace(tmp, args.port_file)
    server.serve_forever()
    server.server_close()
    print(f"ccache in S3: {counts}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
