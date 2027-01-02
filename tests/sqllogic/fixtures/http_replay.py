import base64
import http.client
import json
import os
import sys
from contextlib import closing
from pathlib import Path

from serened import Serened

root = Path(sys.argv[1])
api = sys.argv[2]
server = Serened(os.environ["SDB_DRV_SERENED_BIN"], datadir_root=root, http=f"api={api}",
                 extra_args=["--cpu_threads=2"], log_path=root / "replay.log")
headers = {
    "Authorization": "Basic " + base64.b64encode(b"postgres:").decode(),
    "Content-Type": "application/json",
}
cursor = None
with server.start(), closing(http.client.HTTPConnection(server.host, server.http_port, timeout=60)) as client:
    with (root / "requests.jsonl").open() as requests, (root / "responses.jsonl").open("w") as out:
        for line in requests:
            request = json.loads(line)
            payload = request["payload"]
            if request["path"] == "/_search/scroll":
                payload = json.dumps({"scroll_id": cursor})
            client.request(request["method"], request["path"], payload.encode(), headers)
            response = client.getresponse()
            body = json.load(response)
            cursor = body.get("_scroll_id")
            print(json.dumps({"ticket": request["ticket"], "status": response.status, "body": body}), file=out)
if server.last_exit != 0:
    raise RuntimeError(f"serened exited with {server.last_exit}")
