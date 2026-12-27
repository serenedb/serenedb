import socket
import struct
import sys
import threading
from pathlib import Path

sys.path[:0] = [str(Path(__file__).resolve().parents[3] / "tests" / "drivers" / "harness")]

from fake_s3 import FakeS3


def cancel_a_held_read(fake):
    host, port = fake.endpoint.split(":")
    client = socket.create_connection((host, int(port)))
    client.sendall(b"GET /bucket/data.bin HTTP/1.1\r\nHost: store\r\nRange: bytes=0-4194303\r\n\r\n")
    assert fake.read_held.wait(10)
    fake.read_held.clear()
    client.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    client.close()


def test_a_read_that_the_client_cancels_prints_nothing(capfd):
    with FakeS3() as fake:
        fake.replace("bucket", "data.bin", bytes(4 << 20))
        fake.hold_read("data.bin", 64 * 1024, every=True)
        others = set(threading.enumerate())
        for _ in range(3):
            cancel_a_held_read(fake)
        handlers = set(threading.enumerate()) - others
        assert len(handlers) == 3
        fake.read_resumed.set()
        for handler in handlers:
            handler.join(10)
            assert not handler.is_alive()
    assert capfd.readouterr().err == ""
