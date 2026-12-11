from __future__ import annotations

import base64
import http.client
import os
from pathlib import Path

import pytest
from serened import Serened

SERENED_BIN = os.environ.get(
    "SDB_DRV_SERENED_BIN",
    str(Path(__file__).resolve().parents[3] / "build" / "bin" / "serened"),
)

pytestmark = pytest.mark.skipif(
    not (Path(SERENED_BIN).is_file() and os.access(SERENED_BIN, os.X_OK)),
    reason=f"serened binary not found or not executable: {SERENED_BIN}",
)

AUTH = "Basic " + base64.b64encode(b"postgres:").decode()


def serve(tmp_path, origins):
    return Serened(SERENED_BIN, datadir_root=str(tmp_path),
                   log_path=str(tmp_path / "serened.log"), http="api=test",
                   extra_args=[f"--http_cors_origins={origins}"])


def request(port, method, origin):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
    try:
        conn.request(method, "/test/ping",
                     headers={"Authorization": AUTH, "Origin": origin})
        response = conn.getresponse()
        response.read()
        return response.status, response.headers
    finally:
        conn.close()


def test_a_wildcard_allows_every_origin_without_credentials(tmp_path):
    with serve(tmp_path, "*") as server:
        server.start()
        for method, expected in (("GET", 200), ("OPTIONS", 204)):
            status, headers = request(server.http_port, method,
                                      "https://app.example")
            assert status == expected
            assert headers["Access-Control-Allow-Origin"] == "*"
            assert "Access-Control-Allow-Credentials" not in headers


def test_a_listed_origin_is_echoed_with_credentials(tmp_path):
    with serve(tmp_path, "https://app.example, https://other.example") as server:
        server.start()
        for method, expected in (("GET", 200), ("OPTIONS", 204)):
            status, headers = request(server.http_port, method,
                                      "https://other.example")
            assert status == expected
            assert headers["Access-Control-Allow-Origin"] == "https://other.example"
            assert headers["Access-Control-Allow-Credentials"] == "true"
            assert headers["Vary"] == "Origin"
        status, headers = request(server.http_port, "GET", "https://evil.example")
        assert status == 200
        assert "Access-Control-Allow-Origin" not in headers
        assert "Access-Control-Allow-Credentials" not in headers


def test_origins_change_on_one_connection(tmp_path):
    with serve(tmp_path, "https://app.example, https://other.example") as server:
        server.start()
        conn = http.client.HTTPConnection("127.0.0.1", server.http_port,
                                          timeout=30)
        try:
            for origin, allowed in (("https://app.example", True),
                                    ("https://evil.example", False),
                                    ("https://other.example", True),
                                    ("https://other.example", True),
                                    ("https://app.example", True)):
                conn.request("GET", "/test/ping",
                             headers={"Authorization": AUTH, "Origin": origin})
                response = conn.getresponse()
                response.read()
                assert response.status == 200
                assert response.headers.get("Access-Control-Allow-Origin") == (
                    origin if allowed else None), origin
        finally:
            conn.close()
