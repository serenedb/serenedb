# Search log: snapshot rows in columnar form

Work in progress, parked. The code on this branch is not built or tested yet.

## Goal

The search log stores table rows as DuckDB-serialized chunks under zstd level 1 in frames (#2263). The columnstore's per-column codecs (#2080) store the same rows smaller and decode them faster, but only in large runs. The goal is log rows in columnar form, with one compression stack instead of two.

The scope is the log snapshot:

- Commit rows come in small runs: a sink thread keeps at most 2,048 rows inline (`server/connector/search_sink_rows.cpp`), and larger writes go to segments. Encoding 2,048-row runs costs 3-5x today's encode CPU for 6-7% fewer bytes (measured, below), so commit rows and patched values keep today's form.
- Snapshot pieces are large, bounded by `segment_memory_max` per table. A piece that a merge wrote in encoded form (merged rows of at least `row_group_size`) is today decoded, serialized and compressed again at every snapshot. Its blocks can be copied instead.

## Plan

1. #2514: the frame layer calls lz4 and zstd through the codec framework's byte codecs.
2. PR 1, this branch: an encoded piece whose stored columns all copy as whole blocks goes into the snapshot as one column-file image. Every other piece keeps today's chunks. Nothing is re-encoded, so no path is expected to get slower; acceptance checks that end to end.
3. PR 2: unencoded pieces re-encoded as runs, after the writer's staging stops copying strings and the result is timed again.

## PR 1

**Which pieces.** An in-memory piece written in encoded form, whose every stored column copies as whole blocks for all its rows: all or nothing per piece. A piece keeps chunks when it is unencoded, when a stored column has updated values, when a column is a list, struct, map, VARIANT or an array with NULLs, when a text block is stored uncompressed, when a block's codec differs from a forced one, or when a nullable column's row group holds several data blocks under one validity block.

**Writing.** `ColumnWriter::CopyRows` copies the blocks into a column file on a private `duckdb::MemoryFileSystem`, one image per piece, with a row group large enough that no block is split. `ColumnWriter::CopiesBlocks` answers beforehand with the conditions `CopyRows` uses. The image goes through the existing staging: zstd level 1 in frames, compressed in parallel, a frame that doesn't shrink stored raw.

**Format.** A rows object has `first` (100), `columns` (101), and `chunks` (102) or `packed_chunks` (103). The new `encoded` (104) holds the row count (100), the footer size (101) and the packed image (102). Field ids are appended, none reused.

**Reading.** The image is decompressed into the buffer that becomes the file (`MemoryFileSystem::AddFile`), without a copy. The record is checked against itself first: the image's column ids are the object's `columns`, and every column holds the row count; otherwise the log is refused as corrupted. A replay without the table skips the record.

**Replay.** Decoded chunks are not kept. The replay state holds the image with an offset and a size per chunk, and `Store::ReplayPiece` scans the image a vector at a time inside the per-piece tasks, feeding each vector to the insert sink at once. The bench showed that chunks kept past the next scan get corrupted, even with an owning scan context. Chunks are exactly `STANDARD_VECTOR_SIZE` rows from the image's first row, so every replay cuts and drops the same chunks.

**Old shapes.** The fault point `search_log_chunks` writes chunks where an image would go, and `search_log_plain` still writes plain chunks, so both old shapes stay tested.

Nothing a user sees changes: no setting, no `docs/` page.

**Tests, written and not run.**

- `ColumnReaderTest.RowsCopyAsBlocksExactlyWhenNoneIsDecoded`: the check agrees with whether `CopyRows` decoded anything, over 16 cases plus a patched and an in-memory source.
- Four `SearchLogEntry` tests: round trips at one vector and one row more, a replay without the table, the refusals, and the pieces that must keep chunks.
- `search_log_encoded_rows_recovery.test`: the same state checkpointed with and without the fault point must give a smaller snapshot; restart; write the rows out; restart again.
- `search_log_encoded_rows_row_group_recovery.test`: the same at `row_group_size = 16000`.
- `search_log_encoded_rows_as_chunks_recovery.test`: restart from the old shape.

**To do.**

- Rebase onto main, build, run the tests above and the existing search-log and piece recovery tests.
- Acceptance against main, end to end: snapshot bytes, and wall and process CPU time of a checkpoint over encoded pieces and of a restart, at default threads and at one. Continue only if the snapshot is smaller and neither is slower.
- ClickBench and searchbench: the conditions of `CopyRows` moved into helpers it shares with `CopiesBlocks`, on the merge path.

**Open decision.** Pieces with updated values keep chunks. Copying their base blocks and logging the piece's patches would keep them as images, but the snapshot would then hold both the old and the new value of each updated cell.

## Evidence

Bench `log_runs`, not on this branch: the first 262,144 rows of hits (105 flat columns) and synthetic shapes, at main e5aaffaa5b. Today means chunks under zstd 1 in 4 MiB frames. CPU is instructions per row counted on the bench's thread, because the machine was loaded. Ratios are against today at the same run size; cells are bytes / encode / decode.

| Rows per run | Block copy | Selecting, cold | Selecting with carried memory |
|---|---|---|---|
| 2,048 | -6.1% / 0.35x / 0.85x | -6.8% / 5.04x / 0.85x | -6.0% / 3.01x / 0.85x |
| 16,384 | -22.9% / 0.22x / 0.58x | -22.7% / 2.30x / 0.58x | -23.0% / 1.34x / 0.58x |
| 32,768 | -26.8% / 0.21x / 0.55x | -25.8% / 1.93x / 0.56x | -27.0% / 1.16x / 0.55x |
| 122,880 | -28.7% / 0.20x / 0.53x | -28.6% / 1.45x / 0.53x | -28.8% / 1.01x / 0.53x |

- Block copy here copies from a file whose row group is the run size; an encoded piece holds whatever its merge wrote.
- Carried memory: each run's column writers continue from the selection state the previous run left. Forcing the flush tier's own pick per column costs the same (within 0.05x) at the same bytes, but a name per column cannot reach struct fields or VARIANT.
- Nested (INTEGER[], VARCHAR[], STRUCT), with memory: -39.9% / 0.75x / 0.64x at 16,384 rows. Decode grows with rows per row group whatever selects: 0.87x at 32,768, 1.66x at 122,880.
- VARIANT of 5 fields: shredded from 30,000 rows per row group, then about 2x encode and 2.5x decode. Kept whole it passes at every size: -20.6% / 1.06x / 0.93x at 122,880.
- FLOAT[128], incompressible: fails at every size. Forced ALPRD costs 3.4x encode; uncompressed costs 1.55x encode for 10% more bytes without the zstd pass.

Wall time of writing one 262,144-row hits piece through the server's executor, on a quiet machine, fastest of 5. Cells are wall / process CPU time against today at the same thread count; re-encoded runs use carried memory.

| Threads | Today | Runs of 16,384 | Runs of 32,768 | Runs of 122,880 | Block copy, wall |
|---|---|---|---|---|---|
| 1 | 159 ms | 1.24x / 1.22x | 1.08x / 1.08x | 0.94x / 0.92x | 0.15-0.16x |
| 4 | 69 ms | 1.04x / 1.64x | 0.92x / 1.49x | 1.23x / 1.07x | 0.13-0.14x |
| 16 | 47 ms | 1.02x / 4.03x | 1.09x / 1.99x | 1.72x / 0.82x | 0.13-0.21x |
| 32 | 49 ms | 1.03x / 3.44x | 1.16x / 1.58x | 1.92x / 0.75x | 0.13-0.23x |

- Block copies cost 0.11-0.35x of today's CPU at every thread count: PR 1.
- Re-encoded runs stop scaling: at 16 threads, 39% of the CPU is byte copying (`duckdb::VectorStringBuffer::CopyInternal` and `memcpy`). The writer shares strings only from vectors certified immutable, and the in-memory reader's scan doesn't certify its strings, so staging copies every string of a re-encoded row.
- Runs of 122,880 rows are wrong for re-encoded rows: 1.5-1.9x wall from 8 threads up.
- Not timed: nested and VARIANT shapes, replay with real threads, several pieces at once.

## PR 2

- First, staging takes the in-memory reader's strings without a copy (a columnstore change), then the runs are timed again.
- Unencoded pieces become runs of 32,768 rows, written in parallel. A table's columns carry their selection memory between runs: parallel runs start from a copy of it, and a table's first run is written first.
- Per shape: float vectors keep chunks; VARIANT is kept whole, which needs a writer option because shredding is a global setting; runs with list or struct columns hold at most 32,768 rows.
- Not decided: the cutoff below which a piece keeps chunks, 16,384 rows at a 1.5x encode bound or 8,192 at 2x.

## Rejected

- A write tier for the log: the merge tier was 2.5% smaller than the zstd-packed flush-tier image at about 3x the encode CPU.
- A fixed codec pair (bitpacking and dict_lz4): 17-18% larger than the flush tier's selection under the same zstd pass.
- Embedding an encoded piece's `.col` as it is: it carries primary-key, index-only and dropped columns, and its patches would need their own log entry.
- Columnar commit rows: see the 2,048-row line above.

## Columnstore findings

- Validity copies are checked per data block, so a nullable column whose row group has several data blocks under one validity block never copies its blocks. It limits merges too.
- List decode grows with rows per row group; the cause is not profiled.
- Writing fixed-size float arrays costs about 70 instructions per float, even uncompressed.
