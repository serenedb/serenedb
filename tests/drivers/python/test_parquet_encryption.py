"""PyArrow reads the Parquet files that SereneDB encrypts."""

from __future__ import annotations

import os
import shutil
import uuid
from collections.abc import Iterator
from pathlib import Path

import psycopg
import pyarrow.parquet as pq
import pyarrow.parquet.encryption as pe
import pytest
from spec_loader import conn_kwargs

KEY = "0123456789abcdef0123456789abcdef"


def _rows(count: int) -> str:
    return f"""
SELECT i::INT AS id,
       CASE WHEN i % 7 <> 0 THEN 'name ' || i % 100 END AS name,
       md5(i::TEXT) AS hash,
       i / 7.0::DOUBLE AS price,
       CASE WHEN i % 5 <> 0 THEN [i, i + 1] END AS pair,
       {{'a': i, 'b': 'x' || i}} AS item
FROM range({count}) r(i)
"""


@pytest.fixture()
def folder(tmp_path: Path) -> Iterator[Path]:
    shared = os.environ.get("SDB_DRV_SHARED_DIR")
    if not shared:
        yield tmp_path
        return
    path = Path(shared) / f"{tmp_path.name}-{uuid.uuid4().hex[:8]}"
    path.mkdir(parents=True)
    yield path
    shutil.rmtree(path, ignore_errors=True)


def _copy(rows: str, path: Path, options: str) -> None:
    with psycopg.connect(**conn_kwargs(), autocommit=True) as conn:
        conn.execute(f"COPY ({rows}) TO '{path}' (FORMAT parquet, {options})")


@pytest.mark.parametrize("key_size", [16, 24, 32])
@pytest.mark.parametrize("options", [
    "ROW_GROUP_SIZE 2048",
    "ROW_GROUP_SIZE 100000, COMPRESSION zstd, PARQUET_VERSION v2",
    "ROW_GROUP_SIZE 100000, COMPRESSION uncompressed, WRITE_BLOOM_FILTER true",
])
def test_pyarrow_reads_an_encrypted_file(folder: Path, options: str, key_size: int) -> None:
    key = KEY[:key_size]
    rows = _rows(250_000)
    plain, encrypted = folder / "plain.parquet", folder / "encrypted.parquet"
    _copy(rows, plain, options)
    _copy(rows, encrypted, f"{options}, ENCRYPTION_CONFIG {{footer_key_value: '{key}'}}")

    properties = pe.create_decryption_properties(key.encode())
    read = pq.read_table(encrypted, decryption_properties=properties)
    assert read.num_rows == 250_000
    assert read.sort_by("id").equals(pq.read_table(plain).sort_by("id"))
    assert pq.ParquetFile(encrypted, decryption_properties=properties).num_row_groups > 1


def test_pyarrow_needs_the_key(folder: Path) -> None:
    path = folder / "encrypted.parquet"
    _copy("SELECT 42 AS answer", path, f"ENCRYPTION_CONFIG {{footer_key_value: '{KEY}'}}")
    assert pq.read_table(path, decryption_properties=pe.create_decryption_properties(KEY.encode())).to_pylist() == [
        {"answer": 42}]
    with pytest.raises(OSError, match="encrypted"):
        pq.read_table(path)
    with pytest.raises(OSError, match="decryption"):
        pq.read_table(path, decryption_properties=pe.create_decryption_properties(KEY[::-1].encode()))


def test_an_empty_result(folder: Path) -> None:
    path = folder / "empty.parquet"
    _copy(_rows(0), path, f"ENCRYPTION_CONFIG {{footer_key_value: '{KEY}'}}")
    read = pq.read_table(path, decryption_properties=pe.create_decryption_properties(KEY.encode()))
    assert read.num_rows == 0
    assert read.column_names == ["id", "name", "hash", "price", "pair", "item"]


def test_a_page_moved_to_another_column_is_refused(folder: Path) -> None:
    whole, moved = folder / "whole.parquet", folder / "moved.parquet"
    encryption = f"{{footer_key_value: '{KEY}'}}"
    _copy("SELECT i::INT AS a, (i + 50)::INT AS b FROM range(50) r(i)", whole,
          f"COMPRESSION uncompressed, WRITE_BLOOM_FILTER false, ENCRYPTION_CONFIG {encryption}")
    data = whole.read_bytes()
    footer = len(data) - 8 - int.from_bytes(data[-8:-4], "little")
    pages, at = [], 4
    while at < footer:
        size = 4 + int.from_bytes(data[at:at + 4], "little")
        pages.append(data[at:at + size])
        at += size
    of_a, of_b = pages[:len(pages) // 2], pages[len(pages) // 2:]
    assert [len(page) for page in of_a] == [len(page) for page in of_b]

    moved.write_bytes(data[:4] + b"".join(of_b + of_a) + data[footer:])

    query = f"SELECT sum(a), sum(b) FROM read_parquet('%s', encryption_config = {encryption})"
    with psycopg.connect(**conn_kwargs(), autocommit=True) as conn:
        assert conn.execute(query % whole).fetchone() == (1225, 3725)
        with pytest.raises(psycopg.Error, match="Computed AES tag differs"):
            conn.execute(query % moved)
