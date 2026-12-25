import base64
import datetime
import hashlib
import hmac
import json
import os
import shutil
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from pathlib import Path

RELEASE_IMAGE = ("serenedb/serenedb:26.10.2"
                 "@sha256:d8b14726c5c9ec3740d5d081413e6603d5ae4e6b3db82a446f0a74c42ce59ba3")
IMDS = "http://169.254.169.254/latest"
S3_NS = "{http://s3.amazonaws.com/doc/2006-03-01/}"
_instance_credentials = {}


def _s3():
    spec = os.environ.get("SDB_STORE_S3", "")
    if not spec:
        return None
    parts = urllib.parse.urlsplit(spec)
    region = urllib.parse.parse_qs(parts.query).get("region", [""])[0]
    if parts.scheme != "s3" or not parts.netloc or not region:
        raise RuntimeError("SDB_STORE_S3 must be s3://<bucket>[/<prefix>]?region=<region>")
    prefix = parts.path.strip("/")
    return parts.netloc, f"{prefix}/" if prefix else "", region


def _credentials():
    key_id = os.environ.get("AWS_ACCESS_KEY_ID")
    if key_id:
        return key_id, os.environ.get("AWS_SECRET_ACCESS_KEY", ""), os.environ.get("AWS_SESSION_TOKEN")
    if _instance_credentials.get("expires", 0) > time.time() + 300:
        return _instance_credentials["value"]
    try:
        request = urllib.request.Request(f"{IMDS}/api/token", method="PUT",
                                         headers={"X-aws-ec2-metadata-token-ttl-seconds": "300"})
        with urllib.request.urlopen(request, timeout=2) as r:
            token = {"X-aws-ec2-metadata-token": r.read().decode()}
        roles = f"{IMDS}/meta-data/iam/security-credentials/"
        with urllib.request.urlopen(urllib.request.Request(roles, headers=token), timeout=2) as r:
            role = r.read().decode().split()[0]
        with urllib.request.urlopen(urllib.request.Request(roles + role, headers=token), timeout=2) as r:
            found = json.load(r)
        value = found["AccessKeyId"], found["SecretAccessKey"], found["Token"]
        expires = datetime.datetime.fromisoformat(found["Expiration"].replace("Z", "+00:00")).timestamp()
    except (OSError, IndexError, KeyError, ValueError) as e:
        raise RuntimeError("SDB_STORE_S3 needs AWS credentials: AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY "
                           "(with AWS_SESSION_TOKEN for temporary ones), or an EC2 instance role") from e
    _instance_credentials.update(value=value, expires=expires)
    return value


def _quote(value, safe="-_.~"):
    return urllib.parse.quote(value, safe=safe)


def _query(query):
    return "&".join(f"{_quote(k)}={_quote(v)}" for k, v in sorted(query.items()))


def _signature(secret, stamp, scope, canonical):
    text = "\n".join(["AWS4-HMAC-SHA256", stamp, scope, hashlib.sha256(canonical.encode()).hexdigest()])
    key = f"AWS4{secret}".encode()
    for part in scope.split("/"):
        key = hmac.new(key, part.encode(), hashlib.sha256).digest()
    return hmac.new(key, text.encode(), hashlib.sha256).hexdigest()


def signed_url(host, path, region, credentials, now, seconds):
    key_id, secret, token = credentials
    stamp = now.strftime("%Y%m%dT%H%M%SZ")
    scope = f"{stamp[:8]}/{region}/s3/aws4_request"
    query = {"X-Amz-Algorithm": "AWS4-HMAC-SHA256", "X-Amz-Credential": f"{key_id}/{scope}", "X-Amz-Date": stamp,
             "X-Amz-Expires": str(seconds), "X-Amz-SignedHeaders": "host"}
    if token:
        query["X-Amz-Security-Token"] = token
    path = _quote(path, safe="/-_.~")
    canonical = "\n".join(["GET", path, _query(query), f"host:{host}\n", "host", "UNSIGNED-PAYLOAD"])
    return f"https://{host}{path}?{_query(query)}&X-Amz-Signature={_signature(secret, stamp, scope, canonical)}"


def sign(method, host, path, query, headers, region, credentials, now):
    key_id, secret, token = credentials
    stamp = now.strftime("%Y%m%dT%H%M%SZ")
    headers = {name.lower(): str(value).strip() for name, value in headers.items()}
    headers.update({"host": host, "x-amz-date": stamp})
    headers.setdefault("x-amz-content-sha256", "UNSIGNED-PAYLOAD")
    if token:
        headers["x-amz-security-token"] = token
    names = sorted(headers)
    canonical = "\n".join([method, _quote(path, safe="/-_.~"), _query(query),
                           "".join(f"{name}:{headers[name]}\n" for name in names),
                           ";".join(names), headers["x-amz-content-sha256"]])
    scope = f"{stamp[:8]}/{region}/s3/aws4_request"
    headers["authorization"] = (f"AWS4-HMAC-SHA256 Credential={key_id}/{scope}, SignedHeaders={';'.join(names)}, "
                                f"Signature={_signature(secret, stamp, scope, canonical)}")
    return headers


def _s3_host(s3):
    bucket, _, region = s3
    return f"{bucket}.s3.{region}.amazonaws.com"


def _s3_request(s3, method, path, timeout, data=None, headers=None, query=None, attempts=4):
    region = s3[2]
    host = _s3_host(s3)
    query = query or {}
    target = f"https://{host}{_quote(path, safe='/-_.~')}" + (f"?{_query(query)}" if query else "")
    for attempt in range(attempts):
        if hasattr(data, "seek"):
            data.seek(0)
        signed = sign(method, host, path, query, headers or {}, region, _credentials(),
                      datetime.datetime.now(datetime.timezone.utc))
        try:
            return urllib.request.urlopen(urllib.request.Request(target, data=data, method=method, headers=signed),
                                          timeout=timeout)
        except urllib.error.HTTPError as e:
            if e.code not in (500, 502, 503, 504) or attempt == attempts - 1:
                raise
        except OSError:
            if attempt == attempts - 1:
                raise
        time.sleep(2 ** attempt)


def _address():
    host = os.environ.get("SDB_STORE_HOST", "").rstrip("/")
    if not host:
        raise RuntimeError("SDB_STORE_HOST is not set: it holds the address of the CI store")
    parts = urllib.parse.urlsplit(host)
    if parts.username is None:
        return host, {}
    user = urllib.parse.unquote(parts.username)
    password = urllib.parse.unquote(parts.password or "")
    token = base64.b64encode(f"{user}:{password}".encode()).decode()
    bare = urllib.parse.urlunsplit(parts._replace(netloc=parts.netloc.rpartition("@")[2]))
    return bare, {"Authorization": f"Basic {token}"}


def url(path):
    s3 = _s3()
    if s3:
        return f"s3:{s3[1]}{path.lstrip('/')}"
    return f"{_address()[0]}/store/{path.lstrip('/')}"


def link(path, seconds):
    s3 = _s3()
    if not s3:
        return url(path)
    return signed_url(_s3_host(s3), f"/{s3[1]}{path.lstrip('/')}", s3[2], _credentials(),
                      datetime.datetime.now(datetime.timezone.utc), seconds)


def _open(path, timeout, method="GET", data=None, headers=None):
    s3 = _s3()
    if s3:
        return _s3_request(s3, method, f"/{s3[1]}{path.lstrip('/')}", timeout, data, headers)
    auth = _address()[1]
    req = urllib.request.Request(url(path), data=data, method=method, headers={**auth, **(headers or {})})
    return urllib.request.urlopen(req, timeout=timeout)


def _failed(method, path, e):
    body = e.read().decode(errors="replace").strip()
    return RuntimeError(f"{method} {url(path)}: HTTP {e.code} {body}".rstrip())


def _fetch(path, timeout, use):
    try:
        with _open(path, timeout) as r:
            return use(r)
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return None
        raise _failed("GET", path, e) from e


def get(path, dest, timeout=600):
    def save(r):
        with open(dest, "wb") as fh:
            shutil.copyfileobj(r, fh, 1 << 20)
        return True

    return bool(_fetch(path, timeout, save))


def read(path, timeout=60):
    return _fetch(path, timeout, lambda r: r.read())


def exists(path, timeout=30):
    try:
        with _open(path, timeout, method="HEAD"):
            return True
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return False
        raise _failed("HEAD", path, e) from e


def _put(path, data, size, timeout):
    try:
        with _open(path, timeout, method="PUT", data=data,
                   headers={"Content-Length": str(size), "Content-Type": "application/octet-stream"}):
            pass
    except urllib.error.HTTPError as e:
        raise _failed("PUT", path, e) from e


def put(path, src, timeout=1800):
    with open(src, "rb") as fh:
        _put(path, fh, os.path.getsize(src), timeout)


def write(path, data, timeout=300):
    _put(path, data, len(data), timeout)


def _s3_files(s3, path, timeout):
    inner = path.strip("/")
    prefix = s3[1] + (f"{inner}/" if inner else "")
    names, token = [], None
    while True:
        query = {"list-type": "2", "prefix": prefix, "delimiter": "/"}
        if token:
            query["continuation-token"] = token
        try:
            with _s3_request(s3, "GET", "/", timeout, query=query) as r:
                root = ET.parse(r).getroot()
        except urllib.error.HTTPError as e:
            raise _failed("GET", path, e) from e
        names += [key[len(prefix):] for key in (c.findtext(f"{S3_NS}Key") for c in root.iter(f"{S3_NS}Contents"))
                  if key and len(key) > len(prefix)]
        token = root.findtext(f"{S3_NS}NextContinuationToken")
        if root.findtext(f"{S3_NS}IsTruncated") != "true" or not token:
            return names


def files(path, timeout=60):
    s3 = _s3()
    if s3:
        return _s3_files(s3, path, timeout)
    try:
        with _open(path.rstrip("/") + "/", timeout) as r:
            return [e["name"] for e in json.load(r) if e["type"] == "file"]
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return []
        raise _failed("GET", path, e) from e


def run_files(kind, run, prefix):
    run_id, _, attempt = run.rpartition("-")
    attempts = range(int(attempt), 0, -1) if run_id and attempt.isdigit() else ()
    dirs = [f"{kind}/{run_id}-{a}" for a in attempts] or [f"{kind}/{run}"]
    latest = {}
    for d in dirs:
        for name in files(f"{d}/"):
            if name.startswith(prefix):
                latest.setdefault(name, f"{d}/{name}")
    return sorted(latest.values())


def recent(prefix, days):
    now = time.time()
    for i in range(days):
        day = time.strftime("%Y-%m-%d", time.gmtime(now - i * 86400))
        for name in files(f"{prefix}/{day}/"):
            yield f"{prefix}/{day}/{name}"


def quoted(values):
    return ", ".join("'" + str(v).replace("'", "''") + "'" for v in values)


def fetch_all(keys, work):
    local = []
    for key in keys:
        dest = Path(work) / key.replace("/", "_")
        if get(key, dest):
            local.append(dest)
    return local


def reachable(timeout=5):
    try:
        s3 = _s3()
        if s3:
            with _s3_request(s3, "HEAD", "/", timeout):
                return True
        if not os.environ.get("SDB_STORE_HOST"):
            return False
        with _open("", timeout, method="HEAD"):
            return True
    except (OSError, RuntimeError):
        return False


def shell(sql, workdir):
    workdir = Path(workdir).resolve()
    local = os.environ.get("SDB_SHELL")
    if local:
        argv = [local, "shell", "-jsonlines", "-c", sql]
        res = subprocess.run(argv, cwd=workdir, capture_output=True, text=True, timeout=1800)
    else:
        argv = ["docker", "run", "--rm", "--entrypoint", "serened",
                "-u", f"{os.getuid()}:{os.getgid()}", "-e", "HOME=/tmp",
                "-v", f"{workdir}:{workdir}", "-w", str(workdir), RELEASE_IMAGE,
                "shell", "-jsonlines", "-c", sql]
        res = subprocess.run(argv, capture_output=True, text=True, timeout=1800)
    if res.returncode != 0:
        raise RuntimeError(f"serened shell failed ({res.returncode}): {res.stderr[-2000:]}")
    rows = []
    for line in res.stdout.splitlines():
        line = line.strip()
        if line.startswith("{"):
            rows.append(json.loads(line))
    return rows


def jsonl_to_parquet(src, dest):
    src, dest = Path(src).resolve(), Path(dest).resolve()
    shell(f"COPY (SELECT * FROM read_json('{src}', format = 'newline_delimited')) "
          f"TO '{dest}' (FORMAT parquet, COMPRESSION zstd)", src.parent)


def timing_snapshot(work, sources, dest):
    units, priors = {}, {}
    if sources:
        work = Path(work).resolve()
        roles = {str(Path(path).resolve()): (scale, measured) for path, scale, measured in sources}
        rows = shell(f"SELECT unit, p95, filename FROM read_parquet([{quoted(roles)}], filename = true)",
                     work)
        for r in rows:
            scale, measured = roles[r["filename"]]
            if measured:
                units[r["unit"]] = r["p95"]
            else:
                priors[r["unit"]] = max(r["p95"] * scale, priors.get(r["unit"], 0.0))
    priors = {unit: p95 for unit, p95 in priors.items() if unit not in units}
    Path(dest).write_text(json.dumps({"units": units, "priors": priors}))
