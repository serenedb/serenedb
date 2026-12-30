import json
import os
import sys
import time
from pathlib import Path

from iceberg_catalog import Catalog


class ReplyCatalog(Catalog):
    def answer(self, method, path, body):
        if method == "POST" and path.endswith("/plan"):
            (self.directory / "request.json").write_text(json.dumps(body))
        if method == "DELETE":
            (self.directory / "cancelled").write_text(path)
            return 200, {}
        source = self.directory / "replies.json"
        if source.exists():
            replies = json.loads(source.read_text())
            if path in replies:
                return 200, replies[path]
        return super().answer(method, path, body)


directory = Path(sys.argv[1])
with ReplyCatalog(directory, "server") as catalog:
    url = directory / "catalog.url"
    url.write_text(f"http://127.0.0.1:{catalog.server.server_port}")
    deadline = time.monotonic() + 30 * float(os.environ["SDB_SLOWDOWN"])
    while url.exists() and time.monotonic() < deadline:
        time.sleep(0.05)
