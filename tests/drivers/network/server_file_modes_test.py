#!/usr/bin/env python3
"""server_file_modes_test

Runnable standalone:
    python3 tests/drivers/network/server_file_modes_test.py --serened ./build/bin/serened
"""

import argparse
import os
import shutil
import stat
import subprocess
import sys
import tempfile

sys.path.insert(0, os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "harness"))

from serened import Serened  # noqa: E402


def psql(port: int, sql: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["psql", "-h", "127.0.0.1", "-p", str(port), "-U", "postgres",
         "-d", "postgres", "-X", "-At", "-v", "ON_ERROR_STOP=1", "-w",
         "-c", sql],
        capture_output=True, text=True,
        env=dict(os.environ, PGCONNECT_TIMEOUT="10"))


def run(binary: str) -> int:
    old_umask = os.umask(0o022)
    try:
        srv = Serened(binary, prefix="server_file_modes_")
        os.chmod(srv.datadir, 0o755)
        srv.start()
    finally:
        os.umask(old_umask)
    failures = []
    try:
        for sql in ("CREATE TABLE sfm_t AS SELECT 1 AS id",
                    "CREATE PERSISTENT SECRET sfm_secret "
                    "(TYPE s3, KEY_ID 'sfm', SECRET 'sfm')",
                    "CHECKPOINT"):
            done = psql(srv.port, sql)
            if done.returncode != 0:
                failures.append(f"{sql}: {done.stderr.strip()}")
        for root, dirs, files in os.walk(srv.datadir):
            for path in [root] + [os.path.join(root, name)
                                  for name in dirs + files]:
                mode = stat.S_IMODE(os.lstat(path).st_mode)
                if mode & 0o077:
                    failures.append(f"{os.path.relpath(path, srv.datadir)} "
                                    f"is {oct(mode)}")
        out_dir = tempfile.mkdtemp(prefix="server_file_modes_out_")
        try:
            existing = os.path.join(out_dir, "existing.csv")
            with open(existing, "w"):
                pass
            os.chmod(existing, 0o600)
            for sql in (f"COPY (SELECT 1 AS id) TO '{out_dir}/out.csv'",
                        f"COPY (SELECT 1 AS id) TO '{existing}'",
                        f"COPY (SELECT 1 AS id) TO '{out_dir}/out.parquet' "
                        "(FORMAT parquet)",
                        f"EXPORT DATABASE '{out_dir}/export'",
                        f"SET log_query_path = '{out_dir}/queries.log'; "
                        "SELECT 1",
                        "SET enable_profiling = 'json'; "
                        f"SET profiling_output = '{out_dir}/profile.json'; "
                        "SELECT 1"):
                done = psql(srv.port, sql)
                if done.returncode != 0:
                    failures.append(f"{sql}: {done.stderr.strip()}")
            logs = {"queries.log", "profile.json"}
            for name in logs:
                if not os.path.exists(os.path.join(out_dir, name)):
                    failures.append(f"{name} was not written")
            for root, dirs, files in os.walk(out_dir):
                for name in dirs + files:
                    path = os.path.join(root, name)
                    mode = stat.S_IMODE(os.lstat(path).st_mode)
                    expected = (0o755 if name in dirs else
                                0o600 if name in logs else 0o644)
                    if mode != expected:
                        failures.append(f"{os.path.relpath(path, out_dir)} "
                                        f"is {oct(mode)}, not "
                                        f"{oct(expected)}")
        finally:
            shutil.rmtree(out_dir)
    finally:
        srv.stop()
    for failure in failures:
        print(f"[FAIL] {failure}")
    if failures:
        return 1
    print("All server files are private to the server's user.")
    return 0


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--serened", default="./build/bin/serened",
                    help="path to the serened binary")
    args = ap.parse_args()
    if not os.path.exists(args.serened):
        sys.exit(f"serened not found: {args.serened}")
    sys.exit(run(args.serened))
