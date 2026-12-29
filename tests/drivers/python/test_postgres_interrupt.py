from __future__ import annotations

import contextlib
import socket
import struct
import threading
import time
from collections.abc import Iterator

import psycopg
import pytest
from serened import SLOWDOWN

CONNECT_TIMEOUT = 30
RESET_LIMIT = 5
STATEMENT_TIMEOUT = min(0.5 * SLOWDOWN, RESET_LIMIT / 2)
LOGGED_IN = b"".join(
    kind + struct.pack("!I", 4 + len(body)) + body
    for kind, body in ((b"R", bytes(4)), (b"K", bytes(8)), (b"Z", b"I")))
STAGES = {
    "startup": ("disable", b""),
    "tls_request": ("prefer", b""),
    "tls_handshake": ("require", b"S"),
    "logged_in": ("disable", LOGGED_IN),
}
STOPS = {
    "cancel": "canceling statement due to user request",
    "limit": "canceling statement due to statement timeout",
    "terminate": "connection",
}


class _SilentServer:
    def __init__(self, listener: socket.socket, answer: bytes) -> None:
        self.listener = listener
        self.answer = answer
        self.waited_for = threading.Event()
        self.peers: list[socket.socket] = []
        self.received: list[bytes] = []

    def serve(self) -> None:
        with contextlib.suppress(OSError):
            while True:
                peer = self.listener.accept()[0]
                self.peers.append(peer)
                received = peer.recv(4096)
                if self.answer and len(self.peers) == 1:
                    peer.sendall(self.answer)
                    received += peer.recv(4096)
                self.received.append(received)
                self.waited_for.set()

    def address(self, sslmode: str) -> str:
        port = self.listener.getsockname()[1]
        return (f"host=127.0.0.1 port={port} user=u dbname=d sslmode={sslmode} "
                f"connect_timeout={CONNECT_TIMEOUT}")

    def attach(self, sslmode: str) -> str:
        return f"ATTACH '{self.address(sslmode)}' AS silent (TYPE postgres)"

    def subscribe(self, sslmode: str) -> str:
        return f"CREATE SUBSCRIPTION silent CONNECTION '{self.address(sslmode)}' PUBLICATION p"

    def hang_up(self) -> None:
        for peer in self.peers:
            with contextlib.suppress(OSError):
                peer.shutdown(socket.SHUT_RDWR)

    def closed_by_clients(self) -> bool:
        for peer in self.peers:
            peer.settimeout(10)
            with contextlib.suppress(ConnectionResetError):
                while peer.recv(4096):
                    pass
        return True


@contextlib.contextmanager
def _silent_server(answer: bytes) -> Iterator[_SilentServer]:
    with socket.create_server(("127.0.0.1", 0)) as listener:
        server = _SilentServer(listener, answer)
        thread = threading.Thread(target=server.serve)
        hang_up = threading.Timer(CONNECT_TIMEOUT, server.hang_up)
        thread.start()
        hang_up.start()
        try:
            yield server
        finally:
            hang_up.cancel()
            listener.shutdown(socket.SHUT_RDWR)
            server.hang_up()
            thread.join()
            for peer in server.peers:
                peer.close()


@pytest.mark.parametrize("stop", STOPS)
@pytest.mark.parametrize("statement, stage", [
    *((_SilentServer.attach, stage) for stage in STAGES),
    (_SilentServer.subscribe, "startup"),
], ids=lambda value: value if isinstance(value, str) else value.__name__)
def test_a_statement_stops_waiting_for_a_server_that_never_answers(
        own_server_module, statement, stage: str, stop: str) -> None:
    sslmode, answer = STAGES[stage]
    dsn = own_server_module.dsn()
    with (_silent_server(answer) as silent,
          psycopg.connect(dsn, autocommit=True) as conn,
          psycopg.connect(dsn, autocommit=True) as other):
        pid = conn.info.backend_pid
        if stop == "limit":
            conn.execute(f"SET statement_timeout = '{STATEMENT_TIMEOUT:g}s'")

        def interrupt() -> None:
            silent.waited_for.wait(CONNECT_TIMEOUT)
            if stop == "cancel":
                conn.cancel()
            elif stop == "terminate":
                other.execute("SELECT pg_terminate_backend(%s)", (pid,))

        interrupter = threading.Thread(target=interrupt)
        began = time.monotonic()
        interrupter.start()
        with pytest.raises(psycopg.OperationalError, match=STOPS[stop]):
            conn.execute(statement(silent, sslmode))
        assert time.monotonic() - began < CONNECT_TIMEOUT / 2
        interrupter.join()
        assert len(silent.received) == 1
        assert silent.closed_by_clients()


@pytest.mark.parametrize("stage", ["startup", "logged_in"])
def test_a_shutdown_does_not_wait_for_a_server_that_never_answers(own_server, stage: str) -> None:
    sslmode, answer = STAGES[stage]
    with (_silent_server(answer) as silent,
          psycopg.connect(own_server.dsn(), autocommit=True) as conn):

        def attach() -> None:
            with contextlib.suppress(psycopg.Error):
                conn.execute(silent.attach(sslmode))

        attaching = threading.Thread(target=attach)
        attaching.start()
        assert silent.waited_for.wait(CONNECT_TIMEOUT)
        stopped_at = time.monotonic()
        assert own_server.graceful_stop() == 0
        assert time.monotonic() - stopped_at < CONNECT_TIMEOUT / 2
        attaching.join()
        assert len(silent.received) == 1
