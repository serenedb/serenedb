import json
import os
import sys
import time
from pathlib import Path

from iceberg_catalog import Catalog


class ReplyCatalog(Catalog):
    def answer(self, method, path, body):
        if method == "POST":
            name = "request" if path.endswith("/plan") else Path(path).name
            (self.directory / f"{name}.json").write_text(json.dumps(body))
        if method == "DELETE":
            (self.directory / "cancelled").write_text(path)
            return 200, {}
        source = self.directory / "replies.json"
        if source.exists():
            replies = json.loads(source.read_text())
            reply = replies.get(f"{method} {path}", replies.get(path))
            if reply is not None:
                if path == "/v1/oauth/tokens":
                    reply = reply[body["grant_type"]]
                if isinstance(reply, list):
                    status, payload = reply
                    return status, payload
                return 200, reply
        return super().answer(method, path, body)


directory = Path(sys.argv[1])
with ReplyCatalog(directory, "server") as catalog:
    url = directory / "catalog.url"
    url.write_text(f"http://127.0.0.1:{catalog.server.server_port}")
    deadline = time.monotonic() + 30 * float(os.environ["SDB_SLOWDOWN"])
    while url.exists() and time.monotonic() < deadline:
        time.sleep(0.05)
