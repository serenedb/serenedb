"""Loads of more rows than fit in the server's memory."""

from __future__ import annotations

from pathlib import Path

import pytest
from fake_s3 import FakeS3
from loads_beyond_memory import (
    a_load_from_an_object_store,
    pytestmark,
    store,
)


@pytest.mark.parametrize("megabytes, threads", [(1024, 4), (4096, 16)])
def test_a_load_from_an_object_store(tmp_path: Path, store: FakeS3,
                                     megabytes: int, threads: int) -> None:
    a_load_from_an_object_store(tmp_path, store, megabytes, threads)
