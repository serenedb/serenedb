"""A serened that believes it runs on a machine with little memory.

SLURM_MEM_PER_NODE stands in for the size of the machine, and `peak_while` says
how much anonymous memory the server held at most while some work ran: the
memory the kernel can't take back, for whose sake it kills a process on a
machine that small. A sanitizer needs far more memory than the server itself,
so its builds only get the memory_limit of such a machine.
"""

from __future__ import annotations

import os
import threading
from collections.abc import Callable
from pathlib import Path

import psycopg
from serened import (  # type: ignore[import-untyped]
    DEFAULT_START_TIMEOUT,
    Serened,
)

SERENED_BIN = os.environ.get(
    "SDB_DRV_SERENED_BIN",
    str(Path(__file__).resolve().parents[3] / "build" / "bin" / "serened"),
)
SANITIZED = any(name in os.environ
                for name in ("ASAN_OPTIONS", "MSAN_OPTIONS", "TSAN_OPTIONS"))


class SmallMachine(Serened):
    def __init__(self, root: Path, megabytes: int, threads: int = 0,
                 http: tuple[str, ...] = ()) -> None:
        self.memory = megabytes * 1_000_000
        env = {} if SANITIZED else {"SLURM_MEM_PER_NODE": str(megabytes)}
        super().__init__(
            SERENED_BIN, datadir=str(root / "data"),
            log_path=str(root / "serened.log"),
            extra_args=(f"--cpu_threads={threads}",),
            env={**os.environ, **env}, http=http)

    def start(self, timeout: float = DEFAULT_START_TIMEOUT) -> SmallMachine:
        super().start(timeout)
        if SANITIZED:
            with self.connect() as conn:
                conn.execute("SET GLOBAL memory_limit = "
                             f"'{self.memory // 2}B'")
        return self

    def connect(self) -> psycopg.Connection:
        return psycopg.connect(self.dsn(), autocommit=True)

    def use_most_memory(self) -> None:
        with self.connect() as conn:
            conn.execute(f"SELECT length(repeat('x', {self.memory * 3 // 8}))")

    def peak_while(self, work: Callable[[], object]) -> int:
        peak = 0
        done = threading.Event()

        def watch() -> None:
            nonlocal peak
            while not done.wait(0.05):
                peak = max(peak, self._anonymous())

        watcher = threading.Thread(target=watch)
        watcher.start()
        try:
            work()
        finally:
            done.set()
            watcher.join()
        return peak

    def _anonymous(self) -> int:
        for line in Path(f"/proc/{self.pid()}/status").read_text().splitlines():
            if line.startswith("RssAnon:"):
                return int(line.split()[1]) << 10
        raise AssertionError("no RssAnon")
