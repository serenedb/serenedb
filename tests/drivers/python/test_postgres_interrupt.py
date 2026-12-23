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
CANCEL_KEY = struct.pack("!II", 4321, 8765)
CANCEL_REQUEST = struct.pack("!II", 8 + len(CANCEL_KEY), 80877102) + CANCEL_KEY
LOGGED_IN = b"".join(
    kind + struct.pack("!I", 4 + len(body)) + body
    for kind, body in ((b"R", bytes(4)), (b"K", CANCEL_KEY), (b"Z", b"I")))
STAGES = {
    "startup": ("disable", b"", []),
    "tls_request": ("prefer", b"", []),
    "tls_handshake": ("require", b"S", []),
    "query": ("disable", LOGGED_IN, [CANCEL_REQUEST]),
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

    def attach(self, sslmode: str) -> str:
        port = self.listener.getsockname()[1]
        return (f"ATTACH 'host=127.0.0.1 port={port} user=u dbname=d sslmode={sslmode} "
                f"connect_timeout={CONNECT_TIMEOUT}' AS silent (TYPE postgres)")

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
@pytest.mark.parametrize("stage", STAGES)
def test_an_attach_stops_waiting_for_a_server_that_never_answers(
        own_server_module, stage: str, stop: str) -> None:
    sslmode, answer, more = STAGES[stage]
    dsn = own_server_module.dsn()
    with (_silent_server(answer) as silent,
          psycopg.connect(dsn, autocommit=True) as conn,
          psycopg.connect(dsn, autocommit=True) as other):
        pid = conn.info.backend_pid
        if stop == "limit":
            conn.execute(f"SET statement_timeout = {500 * SLOWDOWN:.0f}")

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
            conn.execute(silent.attach(sslmode))
        assert time.monotonic() - began < CONNECT_TIMEOUT / 2
        interrupter.join()
        assert silent.received[1:] == more
        assert silent.closed_by_clients()


@pytest.mark.faults
def test_a_terminated_session_closes_without_the_error_of_its_statement(own_server_module) -> None:
    sslmode, answer, _ = STAGES["startup"]
    dsn = own_server_module.dsn()
    with (_silent_server(answer) as silent,
          psycopg.connect(dsn, autocommit=True) as conn,
          psycopg.connect(dsn, autocommit=True) as other,
          psycopg.connect(dsn, autocommit=True) as watcher):
        pid = conn.info.backend_pid

        def terminate() -> None:
            silent.waited_for.wait(CONNECT_TIMEOUT)
            other.execute("SELECT pg_terminate_backend(%s)", (pid,))

        terminator = threading.Thread(target=terminate)
        watcher.execute("SET sdb_faults = 'pause_after_interrupt'")
        terminator.start()
        try:
            with pytest.raises(psycopg.OperationalError) as ended:
                conn.execute(silent.attach(sslmode))
            assert ended.value.sqlstate is None, ended.value
            watcher.execute("SET sdb_faults = '-pause_after_interrupt:parked'")
        finally:
            watcher.execute("RESET sdb_faults")
            terminator.join()


@pytest.mark.parametrize("stage", ["startup", "query"])
def test_a_shutdown_does_not_wait_for_a_server_that_never_answers(own_server, stage: str) -> None:
    sslmode, answer, more = STAGES[stage]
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
        assert silent.received[1:] == more
