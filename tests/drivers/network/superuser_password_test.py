#!/usr/bin/env python3
"""superuser_password_test

Runnable standalone:
    python3 tests/drivers/network/superuser_password_test.py --serened ./build/bin/serened
"""

import argparse
import base64
import os
import socket
import subprocess
import sys

from hba_mask_test import AUTH_REQUESTED, TRUST, probe

sys.path.insert(0, os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "harness"))

from serened import Serened  # noqa: E402


def psql(port: int, sql: str, password: str = "") -> subprocess.CompletedProcess:
    env = dict(os.environ, PGPASSWORD=password, PGCONNECT_TIMEOUT="10")
    return subprocess.run(
        ["psql", "-h", "127.0.0.1", "-p", str(port), "-U", "postgres",
         "-d", "postgres", "-X", "-At", "-v", "ON_ERROR_STOP=1", "-w",
         "-c", sql],
        capture_output=True, text=True, env=env)


def http_status(port: int, password: str, timeout: float = 5.0) -> str:
    token = base64.b64encode(f"postgres:{password}".encode()).decode()
    with socket.create_connection(("127.0.0.1", port), timeout=timeout) as s:
        s.sendall(f"GET / HTTP/1.1\r\nHost: localhost\r\n"
                  f"Authorization: Basic {token}\r\n"
                  f"Connection: close\r\n\r\n".encode())
        return s.recv(64).split(b"\r\n", 1)[0].split(b" ")[1].decode()


def run(binary: str) -> int:
    srv = Serened(binary, prefix="superuser_password_", http="api=es")
    srv.start()
    failures = []

    def check(name, got, want):
        ok = got == want
        print(f"[{'OK' if ok else 'FAIL'}] {name} -> {got} (want {want})")
        if not ok:
            failures.append(name)

    try:
        check("no password yet, pg", probe("127.0.0.1", srv.port, "127.0.0.1"),
              TRUST)
        check("no password yet, http", http_status(srv.http_port, ""), "200")
        set_password = psql(srv.port, "ALTER ROLE postgres PASSWORD 'su_pw'")
        check("ALTER ROLE postgres PASSWORD", set_password.returncode, 0)
        check("password set, pg without it",
              probe("127.0.0.1", srv.port, "127.0.0.1"), AUTH_REQUESTED)
        check("password set, psql with it",
              psql(srv.port, "SELECT 1", "su_pw").stdout.strip(), "1")
        check("password set, psql with a wrong one",
              psql(srv.port, "SELECT 1", "wrong").returncode == 0, False)
        check("password set, http without it",
              http_status(srv.http_port, ""), "401")
        check("password set, http with it",
              http_status(srv.http_port, "su_pw"), "200")
        for name, hba, want in (
            ("password rule first",
             "host all all 0.0.0.0/0 scram-sha-256\n"
             "host all postgres 127.0.0.1/32 trust", AUTH_REQUESTED),
            ("reject everything", "host all all 0.0.0.0/0 reject",
             AUTH_REQUESTED),
            ("the built-in lines copied",
             "local all postgres trust\n"
             "host all postgres 127.0.0.1/32 trust\n"
             "host all postgres ::1/128 trust\n"
             "host all all 0.0.0.0/0 scram-sha-256", TRUST),
            ("explicit trust rule", "host all postgres 127.0.0.1/32 trust",
             TRUST),
        ):
            set_hba = psql(srv.port, f"SET hba = '{hba}'", "su_pw")
            check(f"SET hba, {name}", set_hba.returncode, 0)
            check(f"password set, {name}, pg without it",
                  probe("127.0.0.1", srv.port, "127.0.0.1"), want)
        check("RESET hba",
              psql(srv.port, "RESET hba", "su_pw").returncode, 0)
        expire = psql(srv.port,
                      "ALTER ROLE postgres VALID UNTIL '2020-01-01'", "su_pw")
        check("ALTER ROLE postgres VALID UNTIL", expire.returncode, 0)
        check("password expired, psql with it",
              psql(srv.port, "SELECT 1", "su_pw").returncode == 0, False)
        srv.graceful_stop()
        hba_file = os.path.join(srv.datadir, "pg_hba.conf")
        with open(hba_file, "w") as conf:
            conf.write("host all postgres 127.0.0.1/32 trust\n")
        os.chmod(hba_file, 0o666)
        srv.start()
        check("trust rule in a file every user can write, pg without it",
              probe("127.0.0.1", srv.port, "127.0.0.1"), AUTH_REQUESTED)
        srv.graceful_stop()
        os.chmod(hba_file, 0o664)
        srv.start()
        check("password expired, trust rule written, pg without it",
              probe("127.0.0.1", srv.port, "127.0.0.1"), TRUST)
        renew = psql(srv.port, "ALTER ROLE postgres VALID UNTIL 'infinity'")
        check("ALTER ROLE postgres VALID UNTIL infinity", renew.returncode, 0)
        check("RESET hba after the way back",
              psql(srv.port, "RESET hba").returncode, 0)
        check("password renewed, pg without it",
              probe("127.0.0.1", srv.port, "127.0.0.1"), AUTH_REQUESTED)
        check("password renewed, psql with it",
              psql(srv.port, "SELECT 1", "su_pw").stdout.strip(), "1")
        reset = psql(srv.port, "ALTER ROLE postgres PASSWORD NULL", "su_pw")
        check("ALTER ROLE postgres PASSWORD NULL", reset.returncode, 0)
        check("password removed, pg",
              probe("127.0.0.1", srv.port, "127.0.0.1"), TRUST)
    finally:
        srv.stop()
    if failures:
        print(f"\nFAILED: {', '.join(failures)}")
        return 1
    print("\nAll superuser password cases passed.")
    return 0


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--serened", default="./build/bin/serened",
                    help="path to the serened binary")
    args = ap.parse_args()
    if not os.path.exists(args.serened):
        sys.exit(f"serened not found: {args.serened}")
    sys.exit(run(args.serened))
