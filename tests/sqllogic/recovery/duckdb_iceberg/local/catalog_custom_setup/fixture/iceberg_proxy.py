import base64
import csv
import json
import os
import re
import sys
import time
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from botocore.auth import S3SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials

REST = urlsplit(os.environ["ICEBERG_REST_URL"]).netloc
S3 = os.environ["MINIO_HOST"] + ":" + os.environ["MINIO_PORT"]
BUCKET = os.environ["MINIO_BUCKET"]
WAREHOUSE = f"/{BUCKET}/warehouse/"
ROOT = "vended_credentials_refresh/"
URL = Path("proxy.url")
KEYS_ENDPOINT = "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials"
TABLES = {
    "empty_table": "SCAN",
    "vended_refresh_table": "TABLE_SCAN",
    "vended_mixed_delete_refresh_a": "MIXED_REFRESH_A",
    "vended_mixed_delete_refresh_b": "MIXED_REFRESH_B",
    **{f"vended_{name}_refresh": name.upper() for name in
       ("init", "range", "head", "get", "put", "post", "list", "delete", "direct_delete", "same_bad", "range_fail",
        "soon", "soon_fail")},
}
REFRESHED = set()
ENDS = {}
SIGNER = S3SigV4Auth(Credentials(os.environ["MINIO_ACCESS_KEY"], os.environ["MINIO_SECRET_KEY"]), "s3", "us-east-1")


def forward(host, method, path, headers, body):
    connection = HTTPConnection(host, timeout=15)
    try:
        connection.request(method, path, body, headers)
        response = connection.getresponse()
        return response.status, response.getheaders(), response.read()
    finally:
        connection.close()


def storage(method, path, headers, body):
    request = AWSRequest(method=method, url=f"http://{S3}{path}", data=body, headers=headers)
    SIGNER.add_auth(request)
    return forward(S3, method, path, dict(request.headers), body)


def seed_files():
    base = Path(os.environ["ICEBERG_FIXTURES"])
    tiny = next((base / "expression_filter/data").glob("*.parquet")).read_bytes()
    large = next((base / "iceberg/lineitem_iceberg_gz/data").glob("*.parquet")).read_bytes()
    for name in ("init", "head", "get", "same_bad", "range", "range_fail"):
        data = large if name.startswith("range") else tiny
        status, _, _ = storage("PUT", WAREHOUSE + ROOT + name + "/data.parquet", {}, data)
        assert status == 200, (name, status)
    for name in ("soon", "soon_fail"):
        for i in range(8):
            status, _, _ = storage("PUT", WAREHOUSE + ROOT + f"{name}/data_{i}.parquet", {}, tiny)
            assert status == 200, (name, status)


def vend(name):
    prefix = f"s3://{BUCKET}/warehouse/"
    if name.startswith("MIXED_REFRESH_"):
        prefix += ROOT + "mixed_delete_refresh/part_col=" + name[-1].lower()
        key_id = f"NEW_{name}_KEY" if name in REFRESHED else "OLD_MIXED_REFRESH_KEY"
    elif name == "TABLE_SCAN":
        key_id = "REFRESHED_TABLE_SCAN_KEY" if name in REFRESHED else "INITIAL_TABLE_SCAN_KEY"
    else:
        if name not in ("SCAN", "DIRECT_DELETE"):
            prefix += ROOT + name.lower()
        key_id = ("NEW_" if name in REFRESHED and name != "SAME_BAD" else "OLD_") + name + "_KEY"
    ends = {}
    if name.startswith("SOON"):
        ends["s3.session-token-expires-at-ms"] = str(ENDS.setdefault(name, int(time.time() * 1000) + 240_000))
    return {"prefix": prefix, "config": {
        "s3.access-key-id": key_id,
        "s3.secret-access-key": key_id + "_SECRET",
        "s3.region": "us-east-1",
        "s3.endpoint": "http://" + S3,
        "s3.path-style-access": "true",
        **ends,
    }}


def reject(key, method, path, query, ranged, body):
    if method == "POST" and "delete" in query and b"mixed_delete" in body:
        parts = set(re.findall(rb"part_col=([ab])/", body))
        part = parts.pop().decode().upper()
        if b"mixed_delete_refresh/" not in body:
            return key != f"MIXED_DELETE_{part}_KEY"
        if key == "OLD_MIXED_REFRESH_KEY":
            REFRESHED.add("MIXED_REFRESH_" + part)
            return True
        return key != f"NEW_MIXED_REFRESH_{part}_KEY"
    if key == "INITIAL_TABLE_SCAN_KEY" and "/data/" in path:
        REFRESHED.add("TABLE_SCAN")
        return True
    if key == "NEW_RANGE_FAIL_KEY":
        return True
    if not key.startswith("OLD_"):
        return False
    name = key[4:-4]
    if {
        "SCAN": True,
        "INIT": True,
        "RANGE": method == "GET" and ranged,
        "HEAD": method == "HEAD",
        "GET": method == "GET" and not ranged,
        "PUT": method == "PUT",
        "POST": method == "POST" and "uploads" in query,
        "LIST": method == "GET" and "list-type" in query,
        "DELETE": method == "POST" and "delete" in query,
        "DIRECT_DELETE": method == "POST" and "delete" in query,
        "SAME_BAD": True,
        "RANGE_FAIL": method == "GET" and ranged,
    }.get(name):
        REFRESHED.add(name)
        return True
    return False


def json_response(status, obj):
    return status, [("Content-Type", "application/json")], json.dumps(obj).encode()


class Proxy(BaseHTTPRequestHandler):
    def catalog(self, path, headers, body):
        table = re.fullmatch(r"/v1/namespaces/[^/]+/tables/([^/]+)(/credentials)?", path)
        name = TABLES.get(table[1]) if table else None
        if name == "DIRECT_DELETE" and self.command == "POST" and b"add-snapshot" in body:
            return json_response(500, {"error": {"message": "forced direct delete refresh rollback",
                                                  "type": "TestFailure", "code": 500, "stack": []}})
        if name == "SOON_FAIL" and table[2]:
            return json_response(500, {"error": {"message": "no keys at the moment",
                                                  "type": "TestFailure", "code": 500, "stack": []}})
        if name and self.command == "GET" and table[2]:
            return json_response(200, {"storage-credentials": [vend(name)]})
        result = forward(REST, self.command, path, headers, body)
        if urlsplit(path).path == "/v1/config" and result[0] == 200:
            config = json.loads(result[2])
            return json_response(200, {**config, "endpoints": [*config["endpoints"], KEYS_ENDPOINT]})
        if name and self.command == "GET" and result[0] == 200:
            return json_response(200, {**json.loads(result[2]), "storage-credentials": [vend(name)]})
        return result

    def request_s3(self, key, path, query, headers, body):
        if self.command == "POST" and "delete" in query and b"part_col=a/" in body and b"part_col=b/" in body:
            return 403, [("Content-Type", "application/xml")], b"<Error><Code>MixedPartitionDelete</Code></Error>"
        if reject(key, self.command, path, query, "Range" in self.headers, body):
            return 403, [("Content-Type", "application/xml")], b"<Error><Code>ExpiredToken</Code></Error>"
        for field in ("Authorization", "x-amz-date", "x-amz-content-sha256"):
            headers.pop(field, None)
        result = storage(self.command, path, headers, body)
        direct = WAREHOUSE + ROOT + "direct/"
        if self.command == "PUT" and path.startswith(direct + "data/") and result[0] == 200:
            status, _, _ = storage("PUT", direct + "metadata/version-hint.text", {}, b"1")
            assert status == 200
        return result

    def serve(self):
        target = urlsplit(self.path)
        if target.scheme != "http" or target.netloc not in (REST, S3):
            return self.send_error(403)
        if target.netloc == S3 and not (target.path.startswith(WAREHOUSE) or target.path == f"/{BUCKET}/"):
            return self.send_error(403)
        path = target.path + ("?" + target.query if target.query else "")
        headers = {k: v for k, v in self.headers.items()
                   if k.lower() not in ("connection", "proxy-authorization", "accept-encoding", "host")}
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        key = ""
        if self.server.plain:
            result = forward(target.netloc, self.command, path, headers, body)
        elif target.netloc == REST:
            result = self.catalog(path, headers, body)
        else:
            credential = re.search(r"Credential=([A-Z_]+)/", self.headers.get("Authorization", ""))
            if not credential:
                return self.send_error(403)
            key = credential[1]
            result = self.request_s3(key, path, parse_qs(target.query, keep_blank_values=True), headers, body)
        status, response_headers, data = result
        with Path("proxy.csv").open("a") as log:
            auth = self.headers.get("Proxy-Authorization") == "Basic " + base64.b64encode(
                b"refresh_proxy_user:refresh_proxy_password").decode()
            csv.writer(log, lineterminator="\n").writerow([
                self.command, self.path, status, key, "Range" in self.headers, self.headers.get("x-refresh-test"), auth])
        self.send_response_only(status)
        for k, v in response_headers:
            if k.lower() not in ("connection", "content-length", "transfer-encoding"):
                self.send_header(k, v)
        length = dict(response_headers).get("Content-Length", 0) if self.command == "HEAD" else len(data)
        self.send_header("Content-Length", str(length))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(data)

    do_GET = do_POST = do_DELETE = do_PUT = do_HEAD = serve


os.chdir(sys.argv[2])
with HTTPServer(("127.0.0.1", 0), Proxy) as server:
    server.plain = sys.argv[1] == "plain"
    if not server.plain:
        seed_files()
    Path("proxy.csv").write_text("verb,url,status,key_id,ranged,extra,auth\n")
    URL.write_text(f"http://127.0.0.1:{server.server_port}")
    server.timeout = 0.1
    deadline = time.monotonic() + 60 * float(os.environ["SDB_SLOWDOWN"])
    while URL.exists() and time.monotonic() < deadline:
        server.handle_request()
    assert not URL.exists(), "The client did not stop the proxy"
