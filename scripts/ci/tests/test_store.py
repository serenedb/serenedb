import base64
import datetime
import io
import json
import sys
import urllib.error
import urllib.parse
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "scripts" / "ci")]

from testlib import store  # noqa: E402


class Response(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


@pytest.fixture(autouse=True)
def no_s3(monkeypatch):
    monkeypatch.delenv("SDB_STORE_S3", raising=False)


@pytest.fixture
def calls(monkeypatch):
    seen = []

    def urlopen(req, timeout):
        seen.append(req)
        if "/store/missing" in req.full_url:
            raise urllib.error.HTTPError(req.full_url, 404, "Not Found", {}, io.BytesIO(b""))
        if req.full_url.endswith("/"):
            return Response(json.dumps([{"name": "a.parquet", "type": "file"},
                                        {"name": "dir", "type": "directory"}]).encode())
        return Response(b"payload")

    monkeypatch.setattr(store.urllib.request, "urlopen", urlopen)
    return seen


def basic(user, password):
    return "Basic " + base64.b64encode(f"{user}:{password}".encode()).decode()


def test_an_unset_address_is_an_error(monkeypatch):
    monkeypatch.delenv("SDB_STORE_HOST", raising=False)
    with pytest.raises(RuntimeError, match="SDB_STORE_HOST is not set"):
        store.url("x")


def test_an_address_without_credentials_sends_no_authorization(monkeypatch, calls, tmp_path):
    monkeypatch.setenv("SDB_STORE_HOST", "http://store.example:8640/")
    assert store.url("/bundles/b.tar.zst") == "http://store.example:8640/store/bundles/b.tar.zst"
    assert store.get("bundles/b.tar.zst", tmp_path / "b")
    assert calls[0].get_header("Authorization") is None


def test_credentials_go_into_a_header_and_never_into_the_url(monkeypatch, calls, tmp_path):
    monkeypatch.setenv("SDB_STORE_HOST", "http://ci:p%40ss%3Aword@store.example:8640")
    assert store.url("timing/t.parquet") == "http://store.example:8640/store/timing/t.parquet"
    src = tmp_path / "src"
    src.write_bytes(b"0123456789")

    assert store.get("results/r.parquet", tmp_path / "r")
    assert (tmp_path / "r").read_bytes() == b"payload"
    assert not store.get("missing", tmp_path / "m")
    assert store.exists("results/r.parquet")
    assert not store.exists("missing")
    store.put("results/r.parquet", src)
    assert store.files("results/day") == ["a.parquet"]
    assert store.files("missing") == []
    assert store.reachable()

    assert [(r.get_method(), r.full_url) for r in calls] == [
        ("GET", "http://store.example:8640/store/results/r.parquet"),
        ("GET", "http://store.example:8640/store/missing"),
        ("HEAD", "http://store.example:8640/store/results/r.parquet"),
        ("HEAD", "http://store.example:8640/store/missing"),
        ("PUT", "http://store.example:8640/store/results/r.parquet"),
        ("GET", "http://store.example:8640/store/results/day/"),
        ("GET", "http://store.example:8640/store/missing/"),
        ("HEAD", "http://store.example:8640/store/"),
    ]
    assert {r.get_header("Authorization") for r in calls} == {basic("ci", "p@ss:word")}
    assert calls[4].get_header("Content-length") == "10"


def test_a_failed_request_names_the_url_without_credentials(monkeypatch):
    monkeypatch.setenv("SDB_STORE_HOST", "http://ci:secret@store.example:8640")

    def urlopen(req, timeout):
        raise urllib.error.HTTPError(req.full_url, 401, "Unauthorized", {}, io.BytesIO(b"no"))

    monkeypatch.setattr(store.urllib.request, "urlopen", urlopen)
    with pytest.raises(RuntimeError) as failure:
        store.exists("bundles/b.tar.zst")
    assert "secret" not in str(failure.value)
    assert "HEAD http://store.example:8640/store/bundles/b.tar.zst: HTTP 401" in str(failure.value)


def test_an_unreachable_store_is_not_reachable(monkeypatch):
    monkeypatch.setenv("SDB_STORE_HOST", "http://ci:secret@store.example:8640")

    def urlopen(req, timeout):
        raise OSError("connection refused")

    monkeypatch.setattr(store.urllib.request, "urlopen", urlopen)
    assert not store.reachable()


EMPTY_SHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
AWS_EXAMPLE_CREDENTIALS = ("EXAMPLE-KEY-ID", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", None)
S3_HOST = "https://ci-store.s3.eu-central-1.amazonaws.com"
NO_AWS_ENV = ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN")


def signature(headers):
    return headers["authorization"].rpartition("Signature=")[2]


def listing(keys, token=None):
    contents = "".join(f"<Contents><Key>{key}</Key></Contents>" for key in keys)
    more = (f"<IsTruncated>true</IsTruncated><NextContinuationToken>{token}</NextContinuationToken>" if token
            else "<IsTruncated>false</IsTruncated>")
    return Response(f'<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">{contents}{more}'
                    "</ListBucketResult>".encode())


def test_signatures_match_the_aws_examples():
    now = datetime.datetime(2013, 5, 24, tzinfo=datetime.timezone.utc)
    get = store.sign("GET", "examplebucket.s3.amazonaws.com", "/test.txt", {},
                     {"Range": "bytes=0-9", "x-amz-content-sha256": EMPTY_SHA256}, "us-east-1",
                     AWS_EXAMPLE_CREDENTIALS, now)
    assert signature(get) == "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
    listed = store.sign("GET", "examplebucket.s3.amazonaws.com", "/", {"max-keys": "2", "prefix": "J"},
                        {"x-amz-content-sha256": EMPTY_SHA256}, "us-east-1", AWS_EXAMPLE_CREDENTIALS, now)
    assert signature(listed) == "34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7"


def test_a_link_to_a_file_is_signed_in_its_query(monkeypatch):
    seen = []
    monkeypatch.setattr(store, "_signature", lambda *args: seen.append(args) or "signed")
    now = datetime.datetime(2013, 5, 24, tzinfo=datetime.timezone.utc)
    link = store.signed_url("examplebucket.s3.amazonaws.com", "/a b.txt", "us-east-1",
                            ("EXAMPLE-KEY-ID", "secret", "session/+"), now, 86400)
    query = ("X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=EXAMPLE-KEY-ID%2F20130524%2Fus-east-1%2Fs3%2Faws4_request"
             "&X-Amz-Date=20130524T000000Z&X-Amz-Expires=86400&X-Amz-Security-Token=session%2F%2B"
             "&X-Amz-SignedHeaders=host")
    assert link == f"https://examplebucket.s3.amazonaws.com/a%20b.txt?{query}&X-Amz-Signature=signed"
    assert seen == [("secret", "20130524T000000Z", "20130524/us-east-1/s3/aws4_request",
                     f"GET\n/a%20b.txt\n{query}\nhost:examplebucket.s3.amazonaws.com\n\nhost\nUNSIGNED-PAYLOAD")]


def test_a_link_matches_the_aws_example(monkeypatch):
    now = datetime.datetime(2013, 5, 24, tzinfo=datetime.timezone.utc)
    link = store.signed_url("examplebucket.s3.amazonaws.com", "/test.txt", "us-east-1",
                            ("AKIAIOSFODNN7" + "EXAMPLE", AWS_EXAMPLE_CREDENTIALS[1], None), now, 86400)
    assert link.endswith("&X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404")


@pytest.fixture
def s3(monkeypatch):
    monkeypatch.setenv("SDB_STORE_S3", "s3://ci-store/pre?region=eu-central-1")
    monkeypatch.delenv("SDB_STORE_HOST", raising=False)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "AKIDEXAMPLE")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "secret")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "session")
    monkeypatch.setattr(store, "_instance_credentials", {})
    seen = []

    def urlopen(req, timeout):
        seen.append(req)
        parts = urllib.parse.urlsplit(req.full_url)
        if parts.path.endswith("/missing"):
            raise urllib.error.HTTPError(req.full_url, 404, "Not Found", {}, io.BytesIO(b""))
        query = urllib.parse.parse_qs(parts.query)
        if query.get("prefix") == ["pre/"]:
            return listing(["pre/top.json"])
        if "continuation-token" in query:
            return listing(["pre/results/day/b.parquet"])
        if "prefix" in query:
            return listing(["pre/results/day/", "pre/results/day/a.parquet"], token="next")
        return Response(b"payload")

    monkeypatch.setattr(store.urllib.request, "urlopen", urlopen)
    return seen


def test_the_s3_store_signs_every_request_to_its_bucket(s3, tmp_path):
    src = tmp_path / "src"
    src.write_bytes(b"0123456789")
    assert store.url("/bundles/b.tar.zst") == "s3:pre/bundles/b.tar.zst"

    assert store.get("results/r.parquet", tmp_path / "r")
    assert (tmp_path / "r").read_bytes() == b"payload"
    assert not store.get("missing", tmp_path / "m")
    assert store.exists("results/r.parquet")
    assert not store.exists("missing")
    store.put("results/a b+c.parquet", src)
    assert store.files("results/day/") == ["a.parquet", "b.parquet"]
    assert store.files("") == ["top.json"]
    assert store.reachable()

    assert [(r.get_method(), r.full_url) for r in s3] == [
        ("GET", f"{S3_HOST}/pre/results/r.parquet"),
        ("GET", f"{S3_HOST}/pre/missing"),
        ("HEAD", f"{S3_HOST}/pre/results/r.parquet"),
        ("HEAD", f"{S3_HOST}/pre/missing"),
        ("PUT", f"{S3_HOST}/pre/results/a%20b%2Bc.parquet"),
        ("GET", f"{S3_HOST}/?delimiter=%2F&list-type=2&prefix=pre%2Fresults%2Fday%2F"),
        ("GET", f"{S3_HOST}/?continuation-token=next&delimiter=%2F&list-type=2&prefix=pre%2Fresults%2Fday%2F"),
        ("GET", f"{S3_HOST}/?delimiter=%2F&list-type=2&prefix=pre%2F"),
        ("HEAD", f"{S3_HOST}/"),
    ]
    assert all(r.get_header("Authorization").startswith("AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/") for r in s3)
    assert {r.get_header("X-amz-security-token") for r in s3} == {"session"}
    assert s3[4].get_header("Content-length") == "10"
    assert s3[4].get_header("Content-type") == "application/octet-stream"


def test_the_s3_store_reads_and_writes_bytes(s3):
    assert store.read("ccache/ab/cdef") == b"payload"
    assert store.read("missing") is None
    store.write("ccache/ab/cdef", b"0123")
    assert [(r.get_method(), r.full_url) for r in s3] == [("GET", f"{S3_HOST}/pre/ccache/ab/cdef"),
                                                         ("GET", f"{S3_HOST}/pre/missing"),
                                                         ("PUT", f"{S3_HOST}/pre/ccache/ab/cdef")]
    assert (s3[2].data, s3[2].get_header("Content-length")) == (b"0123", "4")


def test_the_s3_store_retries_transient_failures_only(monkeypatch, s3, tmp_path):
    src = tmp_path / "src"
    src.write_bytes(b"0123456789")
    monkeypatch.setattr(store.time, "sleep", lambda seconds: None)
    outcomes, bodies = [], []

    def urlopen(req, timeout):
        bodies.append(req.data.read() if req.data else None)
        outcome = outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return Response(b"")

    monkeypatch.setattr(store.urllib.request, "urlopen", urlopen)

    outcomes[:] = [urllib.error.URLError("handshake timed out"),
                   urllib.error.HTTPError("u", 503, "Slow Down", {}, io.BytesIO(b"")), "ok"]
    store.put("results/r.parquet", src)
    assert bodies == [b"0123456789"] * 3

    outcomes[:] = [urllib.error.HTTPError("u", 403, "Forbidden", {}, io.BytesIO(b"AccessDenied")), "ok"]
    with pytest.raises(RuntimeError, match="HTTP 403"):
        store.exists("results/r.parquet")
    assert outcomes == ["ok"]

    outcomes[:] = [urllib.error.URLError("down")] * 4
    with pytest.raises(urllib.error.URLError):
        store.exists("results/r.parquet")
    assert outcomes == []


def test_the_s3_store_asks_the_instance_for_its_role_once(monkeypatch):
    monkeypatch.setenv("SDB_STORE_S3", "s3://ci-store?region=eu-central-1")
    for name in NO_AWS_ENV:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(store, "_instance_credentials", {})
    seen = []

    def urlopen(req, timeout):
        seen.append(req)
        if req.full_url.endswith("/api/token"):
            return Response(b"imds-token")
        if req.full_url.endswith("/security-credentials/"):
            return Response(b"ci-runner\n")
        if req.full_url.endswith("/security-credentials/ci-runner"):
            return Response(json.dumps({"AccessKeyId": "ASIAROLE", "SecretAccessKey": "s", "Token": "role-session",
                                        "Expiration": "2999-01-01T00:00:00Z"}).encode())
        return Response(b"")

    monkeypatch.setattr(store.urllib.request, "urlopen", urlopen)
    assert store.exists("timing/t.parquet")
    assert store.exists("timing/t.parquet")

    imds = [r for r in seen if r.full_url.startswith(store.IMDS)]
    assert [r.get_method() for r in imds] == ["PUT", "GET", "GET"]
    assert {r.get_header("X-aws-ec2-metadata-token") for r in imds[1:]} == {"imds-token"}
    requests = [r for r in seen if not r.full_url.startswith(store.IMDS)]
    assert len(requests) == 2
    assert all("Credential=ASIAROLE/" in r.get_header("Authorization") for r in requests)
    assert {r.get_header("X-amz-security-token") for r in requests} == {"role-session"}


def test_the_s3_store_without_credentials_says_what_it_needs(monkeypatch):
    monkeypatch.setenv("SDB_STORE_S3", "s3://ci-store?region=eu-central-1")
    for name in NO_AWS_ENV:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(store, "_instance_credentials", {})

    def urlopen(req, timeout):
        raise urllib.error.URLError("no route to host")

    monkeypatch.setattr(store.urllib.request, "urlopen", urlopen)
    assert not store.reachable()
    with pytest.raises(RuntimeError, match="needs AWS credentials"):
        store.exists("timing/t.parquet")


@pytest.mark.parametrize("address", ["s3://ci-store", "https://ci-store?region=eu-central-1",
                                     "s3:///pre?region=eu-central-1"])
def test_an_s3_address_needs_a_bucket_and_a_region(monkeypatch, address):
    monkeypatch.setenv("SDB_STORE_S3", address)
    with pytest.raises(RuntimeError, match="SDB_STORE_S3 must be"):
        store.url("x")


def test_a_failed_s3_request_names_the_key_but_not_the_bucket(monkeypatch, s3):
    def urlopen(req, timeout):
        raise urllib.error.HTTPError(req.full_url, 403, "Forbidden", {}, io.BytesIO(b"AccessDenied"))

    monkeypatch.setattr(store.urllib.request, "urlopen", urlopen)
    with pytest.raises(RuntimeError) as failure:
        store.exists("bundles/b.tar.zst")
    assert "ci-store" not in str(failure.value)
    assert "HEAD s3:pre/bundles/b.tar.zst: HTTP 403 AccessDenied" in str(failure.value)
    with pytest.raises(RuntimeError, match="GET s3:pre/results/day: HTTP 403"):
        store.files("results/day")
