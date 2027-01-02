system ok
PYTHONPATH=../drivers/harness python3 - '$__TEST_DIR__' <<'PY'
import base64
import http.client
import json
import os
import subprocess
import sys
from contextlib import closing
from pathlib import Path
from serened import Serened
root = Path(sys.argv[1])
draft, = root.glob("*.requests")
server = Serened(os.environ["SDB_DRV_SERENED_BIN"], datadir_root=root, http=f"api={draft.stem}",
                 extra_args=["--cpu_threads=2"], log_path=root / "replay.log")
headers = {
    "Authorization": "Basic " + base64.b64encode(b"postgres:").decode(),
    "Content-Type": "application/json",
}
cursor = None
with server.start(), closing(http.client.HTTPConnection(server.host, server.http_port, timeout=60)) as client:
    subprocess.run(["psql", "-X", "-v", "ON_ERROR_STOP=1", "-d", server.dsn(),
                    "-c", "SET GLOBAL fsync_mode = none"], check=True)
    with draft.open() as requests, (root / "responses.jsonl").open("w") as out:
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
PY

statement ok
CREATE TABLE replies AS
SELECT json->>'ticket' AS ticket, (json->>'status')::int AS status, json->'body' AS body
FROM read_json_objects('${__TEST_DIR__}/responses.jsonl');
