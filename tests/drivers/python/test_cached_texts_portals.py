"""Open portals whose rows refer to cached texts hold a bounded part of the memory."""

from __future__ import annotations

import os
from pathlib import Path

import asyncpg
import pytest
from serened import Serened  # type: ignore[import-untyped]


SERENED_BIN = os.environ.get(
    "SDB_DRV_SERENED_BIN",
    str(Path(__file__).resolve().parents[3] / "build" / "bin" / "serened"),
)

pytestmark = pytest.mark.skipif(
    not (Path(SERENED_BIN).is_file() and os.access(SERENED_BIN, os.X_OK)),
    reason=f"serened binary not found or not executable: {SERENED_BIN}",
)

TABLES = 10
GROUPS = 100_000
READ_FIRST = 10
MEMORY_LIMIT = 400_000_000
ONE_DICTIONARY = 12_000_000


async def _connect(server: Serened) -> asyncpg.Connection:
    return await asyncpg.connect(host=server.host, port=server.port,
                                 user="postgres", database="postgres")


async def _bytes_held(conn: asyncpg.Connection) -> int:
    await conn.execute("SET GLOBAL sdb_object_cache_size = 1")
    held = await conn.fetchval(
        "SELECT memory_usage_bytes FROM sdb_memory() WHERE tag = 'OBJECT_CACHE'")
    await conn.execute("RESET GLOBAL sdb_object_cache_size")
    return held


@pytest.mark.asyncio
async def test_open_portals_hold_a_bounded_part_of_the_memory(tmp_path: Path) -> None:
    server = Serened(SERENED_BIN, datadir_root=str(tmp_path),
                     log_path=str(tmp_path / "serened.log"), extra_args=("--cpu_threads=4",))
    try:
        server.start()
        admin = await _connect(server)
        for table in range(TABLES):
            await admin.execute(
                f"CREATE TABLE texts_{table} (i INTEGER, t TEXT USING COMPRESSION dict_fsst)")
            await admin.execute(
                f"INSERT INTO texts_{table} SELECT i, repeat(md5((i % {GROUPS})::TEXT || '{table}'), 3) "
                f"FROM range({2 * GROUPS}) r(i)")
        await admin.execute("CHECKPOINT")
        for _ in range(3):
            for table in range(TABLES):
                assert await admin.fetchval(f"SELECT max(length(t)) FROM texts_{table}") == 96
        await admin.execute(f"SET GLOBAL memory_limit = '{MEMORY_LIMIT}B'")

        readers = []
        for table in range(TABLES):
            reader = await _connect(server)
            transaction = reader.transaction()
            await transaction.start()
            portal = await reader.cursor(
                f"SELECT t, count(*) AS c FROM texts_{table} GROUP BY t HAVING sum(i * 0 + 2) > 1")
            assert len(await portal.fetch(READ_FIRST)) == READ_FIRST
            readers.append((reader, transaction, portal))
        assert 0 < await _bytes_held(admin) <= MEMORY_LIMIT // 8 + ONE_DICTIONARY
        assert await admin.fetchval(
            "SELECT count(*) FROM (SELECT i, count(*) FROM range(3000000) r(i) GROUP BY i)") == 3_000_000

        for reader, transaction, portal in readers:
            await reader.execute("SET memory_limit = '64MB'")
            rest = await portal.fetch(GROUPS)
            assert len(rest) == GROUPS - READ_FIRST
            assert {row["c"] for row in rest} == {2}
            await transaction.commit()
            await reader.close()
        assert await _bytes_held(admin) == 0
        await admin.execute(f"SET GLOBAL memory_limit = '{MEMORY_LIMIT // 8}B'")
        await admin.close()
    finally:
        server.stop()
