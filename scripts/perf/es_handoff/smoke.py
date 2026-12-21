import csv
from pathlib import Path
import subprocess
import tempfile

import es_ingest


def smoke(build):
    server = es_ingest.Server(str(Path(f"{build}-bin/serened").absolute()))
    try:
        with tempfile.TemporaryDirectory() as work:
            prefix = Path(work) / "request"
            keys = list(range(2049))
            actions = [
                (["index"], [1]),
                (["delete"], [1]),
                (["delete"], [1]),
                (["index"], keys),
                (["index"], keys),
                (["delete"], keys[1::2]),
                (["delete"], keys),
                (["index", "delete"], [42]),
                (["index"], [1]),
            ]
            for n, (ops, ids) in enumerate(actions):
                with open(f"{prefix}-{n}", "w") as out:
                    for key in ids:
                        for op in ops:
                            out.write('{"%s":{"_index":"bench","_id":"%d"}}\n' % (op, key))
                            if op == "index":
                                out.write('{"size":1000}\n')
            result = subprocess.run(
                ["harness/wire", str(server.http_port), str(prefix), "/_bulk",
                 str(len(actions)), "1", "1", "0"],
                text=True, capture_output=True, timeout=12)
            if result.returncode:
                raise RuntimeError(result.stderr)
            rows = list(csv.DictReader(result.stdout.splitlines()))
            assert len(rows) == len(actions)
            assert all(int(r["bytes"]) > 0 for r in rows)
            assert server.count() == 1
            with server.connect() as control, control.cursor() as cur:
                cur.execute("SELECT _id, size FROM es.bench")
                assert cur.fetchall() == [("1", 1000)]
            print(build, "fixed length, chunked, keepalive and readback passed")
    finally:
        server.stop()


if __name__ == "__main__":
    for build in ("mark", "pending"):
        smoke(build)
