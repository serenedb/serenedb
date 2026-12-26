#!/usr/bin/env python3
"""proxy_source_test -- HBA decides on the PROXY-protocol source address.

The client's address is the source in the PROXY
header: a remote source must not get the loopback trust rules, and a header
without a source must not match any host rule. A client a proxy relays through
a unix socket listener is judged the same way, not as a local connection.

Runnable standalone:
    python3 tests/drivers/network/proxy_source_test.py --serened ./build_dev/bin/serened
"""

import argparse
import os
import shutil
import socket
import struct
import sys
import tempfile

from hba_mask_test import AUTH_REQUESTED, BROKEN, REJECTED, TRUST, _recvn, _startup

sys.path.insert(0, os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "harness"))

from serened import Serened, reserve_port  # noqa: E402


def connect(target, timeout: float, source: str = "127.0.0.1") -> socket.socket:
    if isinstance(target, int):
        return socket.create_connection(("127.0.0.1", target), timeout=timeout,
                                        source_address=(source, 0))
    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    s.settimeout(timeout)
    try:
        s.connect(target)
    except OSError:
        s.close()
        raise
    return s


def probe(target, header: bytes, timeout: float = 5.0,
          source: str = "127.0.0.1") -> str:
    try:
        s = connect(target, timeout, source)
    except OSError:
        return BROKEN
    try:
        s.sendall(header + _startup("postgres", "postgres"))
        tag = s.recv(1)
        if not tag:
            return BROKEN
        if tag == b"E":
            return REJECTED
        if tag == b"R":
            _recvn(s, 4)
            sub = struct.unpack("!I", _recvn(s, 4))[0]
            return TRUST if sub == 0 else AUTH_REQUESTED
        return BROKEN
    except (socket.timeout, ConnectionError):
        return BROKEN
    finally:
        s.close()


def v1(source: str, port: int) -> bytes:
    return f"PROXY TCP4 {source} 127.0.0.1 40000 {port}\r\n".encode()


def http_status(port: int, header: bytes, source: str,
                timeout: float = 5.0) -> str:
    try:
        s = connect(port, timeout, source)
    except OSError:
        return BROKEN
    try:
        s.sendall(header + b"GET / HTTP/1.1\r\nHost: localhost\r\n"
                  b"Authorization: Basic cG9zdGdyZXM6\r\n"
                  b"Connection: close\r\n\r\n")
        line = s.recv(64).split(b"\r\n", 1)[0].split(b" ")
        return line[1].decode() if len(line) > 1 else BROKEN
    except (socket.timeout, ConnectionError):
        return BROKEN
    finally:
        s.close()


def run(binary: str) -> int:
    socket_dir = tempfile.mkdtemp(prefix="pxs_")
    unix = os.path.join(socket_dir, "pg.sock")
    optional, http = reserve_port(), reserve_port()
    optional_port, http_port = (r.getsockname()[1] for r in (optional, http))
    srv = Serened(binary, prefix="proxy_source_",
                  ready=lambda host, p: probe(p, v1("127.0.0.1", p)) != BROKEN)
    srv.extra_args.append(
        f"--listen=postgres://127.0.0.1:{srv.port}?proxy_protocol=require"
        f"&proxy_from=127.0.0.1,"
        f"postgres://{unix}?proxy_protocol=require,"
        f"postgres://127.0.0.1:{optional_port}?proxy_protocol=optional"
        f"&proxy_from=127.0.0.1,"
        f"http://127.0.0.1:{http_port}?api=es&proxy_protocol=optional"
        f"&proxy_from=127.0.0.1")
    optional.close()
    http.close()
    srv.start()
    failures = []
    try:
        cases = [
            ("loopback source", srv.port, v1("127.0.0.1", srv.port),
             "127.0.0.1", {TRUST}),
            ("remote source", srv.port, v1("203.0.113.7", srv.port),
             "127.0.0.1", {AUTH_REQUESTED, REJECTED}),
            ("unknown source", srv.port, b"PROXY UNKNOWN\r\n", "127.0.0.1",
             {AUTH_REQUESTED, REJECTED}),
            ("unix socket, loopback source", unix, v1("127.0.0.1", srv.port),
             "", {TRUST}),
            ("unix socket, remote source", unix, v1("203.0.113.7", srv.port),
             "", {AUTH_REQUESTED, REJECTED}),
            ("unix socket, unknown source", unix, b"PROXY UNKNOWN\r\n", "",
             {AUTH_REQUESTED, REJECTED}),
            ("untrusted peer claims loopback", srv.port,
             v1("127.0.0.1", srv.port), "127.0.0.2", {BROKEN}),
            ("untrusted peer without a header", srv.port, b"", "127.0.0.2",
             {BROKEN}),
            ("optional, trusted proxy", optional_port,
             v1("127.0.0.1", optional_port), "127.0.0.1", {TRUST}),
            ("optional, untrusted peer claims loopback", optional_port,
             v1("127.0.0.1", optional_port), "127.0.0.2", {BROKEN, REJECTED}),
            ("optional, untrusted peer without a header", optional_port, b"",
             "127.0.0.2", {AUTH_REQUESTED}),
        ]
        for name, target, header, source, want in cases:
            got = probe(target, header, source=source)
            ok = got in want
            print(f"[{'OK' if ok else 'FAIL'}] {name} -> {got} "
                  f"(want {sorted(want)})")
            if not ok:
                failures.append(name)
        http_cases = [
            ("http, trusted proxy", v1("127.0.0.1", http_port), "127.0.0.1",
             "200"),
            ("http, untrusted peer claims loopback", v1("127.0.0.1", http_port),
             "127.0.0.2", "400"),
            ("http, untrusted peer without a header", b"", "127.0.0.2", "401"),
        ]
        for name, header, source, want in http_cases:
            got = http_status(http_port, header, source)
            ok = got == want
            print(f"[{'OK' if ok else 'FAIL'}] {name} -> {got} (want {want})")
            if not ok:
                failures.append(name)
    finally:
        srv.stop()
        shutil.rmtree(socket_dir, ignore_errors=True)
    if failures:
        print(f"\nFAILED: {', '.join(failures)}")
        return 1
    print("\nAll PROXY source cases passed.")
    return 0


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--serened", default="./build_dev/bin/serened",
                    help="path to the serened binary")
    args = ap.parse_args()
    if not os.path.exists(args.serened):
        sys.exit(f"serened not found: {args.serened}")
    sys.exit(run(args.serened))
