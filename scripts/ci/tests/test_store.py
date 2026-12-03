import base64
import io
import json
import sys
import urllib.error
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
