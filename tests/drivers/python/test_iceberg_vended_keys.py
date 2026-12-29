"""S3 keys that an Iceberg REST catalog gives with a table: path-style access doesn't turn TLS off, the scheme of
the endpoint decides it."""

from __future__ import annotations

import socket
import threading

import pytest
from iceberg_catalog import Catalog, query
from shell_harness import shell  # noqa: F401

TLS_HANDSHAKE = b"\x16\x03"


class Listener:
    """Keeps the first bytes that a client sends."""

    def __init__(self) -> None:
        self.socket = socket.create_server(("127.0.0.1", 0))
        self.address = f"127.0.0.1:{self.socket.getsockname()[1]}"
        self.received: list[bytes] = []

    def __enter__(self) -> Listener:
        threading.Thread(target=self.serve, daemon=True).start()
        return self

    def __exit__(self, *exc) -> None:
        self.socket.close()

    def serve(self) -> None:
        while True:
            try:
                connection, _ = self.socket.accept()
            except OSError:
                return
            with connection:
                connection.settimeout(10)
                self.received.append(connection.recv(4096))


@pytest.mark.parametrize("scheme, path_style, is_tls", [
    ("", "true", True), ("", "false", True), ("https://", "true", True), ("http://", "true", False), ("http://", None, False),
])
def test_the_scheme_of_the_endpoint_decides_tls(shell, tmp_path, scheme, path_style, is_tls):
    with Catalog(tmp_path) as catalog, Listener() as listener:
        catalog.metadata["location"] = "s3://bucket/events"
        catalog.metadata["snapshots"][0]["manifest-list"] = "s3://bucket/events/list.avro"
        catalog.config = {"s3.access-key-id": "key", "s3.secret-access-key": "secret", "s3.session-token": "session",
                          "s3.endpoint": f"{scheme}{listener.address}"}
        if path_style:
            catalog.config["s3.path-style-access"] = path_style
        result = query(shell, catalog, "SET http_retries = 0", "SELECT count(*) FROM lake.db.events")
        assert result.status_code != 0
        assert listener.received, result.stderr
        assert {first.startswith(TLS_HANDSHAKE) for first in listener.received} == {is_tls}
        assert is_tls or all(b"session" in first for first in listener.received)
