"""Pytest config that pulls the shared spec loader onto sys.path."""

import os
import sys
import tempfile
from pathlib import Path

HARNESS = Path(__file__).resolve().parent.parent / "harness"
if str(HARNESS) not in sys.path:
    sys.path.insert(0, str(HARNESS))

# pytest-asyncio mode: each async test handles its own event loop via
# `@pytest.mark.asyncio`; no autouse needed.
import pytest
from serened import Serened

SERENED_BIN = os.environ.get(
    "SDB_DRV_SERENED_BIN",
    str(Path(__file__).resolve().parents[3] / "build" / "bin" / "serened"),
)
FAULT_INJECTION = os.environ.get("SDB_FAULT_INJECTION", "1") != "0"
MEMORY_DIR = "/dev/shm" if os.access("/dev/shm", os.W_OK) else None

SHELL_AGENT_MARKERS = (
    "AI_AGENT",
    "AGENT",
    "CLAUDECODE",
    "CODEX_CI",
    "CODEX_SANDBOX",
    "CODEX_THREAD_ID",
    "CURSOR_AGENT",
    "GEMINI_CLI",
    "COPILOT_AGENT",
    "COPILOT_CLI",
    "COPILOT_AGENT_SESSION_ID",
    "SDB_AGENT_MODE",
)
for name in SHELL_AGENT_MARKERS:
    os.environ.pop(name, None)


def _own_server(tmp_dir: Path, extra_args=()):
    if not (Path(SERENED_BIN).is_file() and os.access(SERENED_BIN, os.X_OK)):
        pytest.skip(f"serened binary not found or not executable: {SERENED_BIN}")
    server = Serened(SERENED_BIN, datadir_root=MEMORY_DIR or str(tmp_dir),
                     log_path=str(tmp_dir / "serened.log"),
                     extra_args=extra_args)
    try:
        server.start()
        with pytest.MonkeyPatch.context() as env:
            env.setenv("SDB_DRV_HOST", "127.0.0.1")
            env.setenv("SDB_DRV_PORT", str(server.port))
            yield server
    finally:
        server.stop()


@pytest.fixture()
def own_server(tmp_path):
    yield from _own_server(tmp_path)


@pytest.fixture()
def own_server_two_io_threads(tmp_path):
    yield from _own_server(tmp_path, ["--io_threads=2"])


@pytest.fixture(scope="module")
def own_server_module(tmp_path_factory):
    yield from _own_server(tmp_path_factory.mktemp("serened"))


@pytest.fixture()
def memory_path():
    with tempfile.TemporaryDirectory(prefix="sdb-", dir=MEMORY_DIR, ignore_cleanup_errors=True) as path:
        yield Path(path)


@pytest.fixture(scope="session")
def faults() -> bool:
    return FAULT_INJECTION


def pytest_configure(config):
    config.addinivalue_line("markers", "faults: needs serened built with fault injection")


def pytest_collection_modifyitems(config, items):
    if FAULT_INJECTION:
        return
    skip = pytest.mark.skip(reason="serened is built without fault injection")
    for item in items:
        if item.get_closest_marker("faults"):
            item.add_marker(skip)
