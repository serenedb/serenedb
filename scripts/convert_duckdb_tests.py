#!/usr/bin/env python3
"""Import DuckDB's SQL tests into the sqllogic suite: convert, run on the references, place, merge later changes.

  convert_duckdb_tests.py import    --duckdb <checkout> --work <dir> --root <serenedb> [--runner R --pg A --duck A]
  convert_duckdb_tests.py update    --duckdb <checkout> --work <dir> --root <serenedb> [--files F... | --range A..B]
  convert_duckdb_tests.py check     --work <dir> --build-dir <serened build>
  convert_duckdb_tests.py relax     --work <dir> --root <serenedb> --build-dir <serened build> [--only <placed glob>]
  convert_duckdb_tests.py report    --work <dir> --root <serenedb>

import is convert, reference (per engine), place and install, which also run on their own.
"""

import argparse
import collections
import concurrent.futures
import difflib
import fnmatch
import functools
import glob
import hashlib
import json
import math
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass, field, replace
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SQLLOGIC = Path("tests/sqllogic")
DEST = {"pg": "any/pg/duckdb", "duck": "any/duck", "sdb": "sdb/duck", "recovery": "recovery/duckdb"}
STAGED_LINKS = {"sdb/duck/any": "../../any/duck/", "duck/any": "../any/duck/"}
RESOURCES = Path("tests/resources")
SOURCE = "duckdb"
DATA = "${TEST_RESOURCES}/" + SOURCE
DATA_ROOTS = ("data/", "test/", "benchmark/", "extension/")
LARGE_FILE = 500 * 1024
SLOWED_ENV = ("TEST_MAX_EXECUTION_TIME",)
ENGINE_LABELS = {"pg": "postgres", "duck": "duckdb", "sdb": "serenedb"}

TEST_SUFFIXES = (".test", ".test_slow")
SINGLE_LINE = {
    "hash-threshold", "halt", "mode", "set", "reset", "loop", "foreach", "concurrentloop",
    "concurrentforeach", "endloop", "require", "require-env", "require-env-not", "test-env",
    "load", "restart", "reconnect", "sleep", "unzip", "tags", "continue", "include",
}
CONDITIONS = {"skipif", "onlyif"}
KINDS = SINGLE_LINE | CONDITIONS | {"statement", "query"}
RUNNABLE = ("statement", "query", "system")

TABLES = "DuckDB tables (storage settings, metadata, WAL, ART, ...)"
REMOVED = {
    "DuckDB database files": (
        "attach/attach_checkpoint_on_detach.test", "attach/attach_duckdb_type.test", "attach/attach_or_replace.test",
        "attach/external_resource_attach_failure.test", "attach/external_resource_option_collision.test",
        "logging/file_system_logging_attach.test", "pragma/profiling/test_attach_and_checkpoint_latency.test",
        "pragma/profiling/test_commit_write_wal_latency_and_count.test",
        "storage/compression/alp/alp_uncompressed_mode_regression.test_slow",
        "storage/compression/alprd/alprd_uncompressed_mode_regression.test_slow",
        "storage/encryption/temp_files/encrypted_tmp_file_setting.test", "storage/read_duckdb/read_duckdb_top_n.test",
        "storage/storage_versions.test", "storage/wal/wal_autocheckpoint_entries.test",
        "storage/wal/wal_replay_unbound_index_shutdown_checkpoint.test",
        "storage/wal/wal_torn_uncommitted_row_group.test", "types/geo/geometry_compatability.test"),
    "DuckDB in-memory databases": ("connect/connect_string_ephemeral.test", "connect/connect_syntax.test"),
    "extension framework": (
        "azure_vfs_ops.test", "curl_client/test_load_other_extensions.test",
        "peg_parser/parser/load_extension.test", "peg_parser/transformer/load_statement.test",
        "peg_parser/transformer/update_extensions.test", "settings/test_external_access_metadata.test",
        "table_function/duckdb_extensions.test"),
    TABLES: (
        "index/art/issues/test_art_issue_25155.test", "index/art/nodes/test_art_prefix_transform_deprecated_gated.test",
        "index/art/scan/test_art_adaptive_scan.test", "index/art/scan/test_art_node256_byte_edges.test",
        "index/art/scan/test_art_rowid_collection.test", "index/art/scan/test_art_scan_thresholds.test",
        "index/art/storage/test_art_node256_leaf_layout.test", "index/art/storage/test_art_wal_checkpoint_minimal.test",
        "index/art/test_index_key_rebind.test",
        "optimizer/struct_segment_pruning.test", "parallelism/interquery/concurrent_append_metadata_queries.test_slow",
        "parallelism/interquery/concurrent_checkpoint_deletes_mix_fk.test_slow", "parallelism/interquery/concurrent_checkpoint_deletes_mix_index.test_slow",
        "parallelism/interquery/concurrent_checkpoint_wal_index.test_slow", "parallelism/interquery/concurrent_checkpoint_wal_optimistic_index.test_slow",
        "pragma/test_metadata_info.test", "storage/adaptive_segment_allocation.test",
        "storage/compression/bitpacking/bitpacking_fetch_group_boundary.test", "storage/compression/bitpacking/bitpacking_mode.test",
        "storage/compression/bitpacking/bitpacking_storage_info.test", "storage/compression/string/lists_vector_type_assertion.test_slow",
        "storage/compression/string/null_large.test_slow", "storage/compression/zstd/zstd_big_badly_compressed_list.test_slow",
        "storage/concurrent_wal/concurrent_checkpoint_pending_commits.test_slow", "storage/concurrent_wal/concurrent_commit_read_own_write.test_slow",
        "storage/concurrent_wal/concurrent_conflicting_updates.test_slow", "storage/concurrent_wal/concurrent_ddl_replay.test_slow",
        "storage/concurrent_wal/concurrent_primary_key_race.test_slow", "storage/concurrent_wal/concurrent_updates_cleanup_order.test_slow",
        "storage/in_memory_autocheckpoint_large_commit.test", "storage/metadata/full_table_metadata_reuse_v7.test",
        "storage/metadata/partial_column_metadata_reuse_small_block.test", "storage/metadata/partial_column_metadata_reuse_v7.test",
        "storage/optimistic_write/optimistic_write_alter_then_append.test", "storage/optimistic_write/optimistic_write_commit_failure.test",
        "storage/optimistic_write/optimistic_write_concurrent_checkpoint_drop.test_slow", "storage/optimistic_write/optimistic_write_cyclic_scan_single_thread.test",
        "storage/optimistic_write/optimistic_write_no_block_reuse.test_slow", "storage/optimistic_write/optimistic_write_unique_index_wal_replay.test",
        "storage/optimistic_write/optimistic_write_unique_index_wal_replay_desync.test", "storage/relocate_metadata.test_slow",
        "storage/row_group_fetch_bulk.test"),
}
REMOVED_RECORDS = {
    ("tpch/dbgen_error.test_slow", "CALL dbgen(sf=1);"): ("`CALL dbgen(sf=1)` spills DuckDB's tables to `temp_directory`",
                                                         TABLES),
}
AREAS = [
    *((rel, "drop", f"feature removed in #2983: {feature}") for feature, rels in REMOVED.items() for rel in rels),
    ("*external_resource*", "drop", "DuckDB's external resources, which serened doesn't have"),
    ("connect/*", "drop",
     "DuckDB's CONNECT statement, which serened doesn't have: `USE` works in an attached database"),
    ("scanner/remote_connect.test", "drop",
     "DuckDB's CONNECT statement, which serened doesn't have: `USE` works in an attached database"),
    ("storage/attach_connect_display.test", "drop",
     "DuckDB's CONNECT_DISPLAY, the prompt of its CONNECT statement, which serened doesn't have"),
    ("catalog/nested_schema/*", "drop",
     "DuckDB's schemas in schemas, which serened doesn't have, as PostgreSQL doesn't"),
    ("catalog/view/nested_view_search_path.test", "drop",
     "DuckDB's schemas in schemas, which serened doesn't have, as PostgreSQL doesn't"),
    *((f"secrets/{name}.test", "drop",
       "DuckDB's storages and files of secrets, which serened doesn't have: its catalog keeps the persistent ones")
      for name in (
        "connection_secret_storage",
        "create_secret_non_writable_persistent_dir",
        "create_secret_persistence_error_handling",
        "create_secret_persistence_no_client_context",
        "create_secret_settings",
        "create_secret_storage_backends",
        "drop_temporary_secret_storage",
        "secret_compatibility_httpfs",
      )),
    ("alter/test_alter_database_rename.test", "drop",
     "DuckDB's aliases of attached databases, which serened doesn't have: `ALTER DATABASE ... RENAME TO` names one"),
    ("storage/attach_secret_storage.test", "drop",
     "DuckDB's storages and files of secrets, which serened doesn't have: its catalog keeps the persistent ones"),
    ("function/timestamp/test_extract_ms.test", "sdb",
     "serened's EXTRACT returns the BIGINT of date_part in a column named date_part (serenedb/serenedb#1966)"),
    ("function/timestamp/test_icu_strftime.test", "sdb",
     "serened's text drops the seconds of a local mean time offset (serenedb/serenedb#1965)"),
    ("function/timestamp/test_icu_strptime.test", "sdb",
     "serened reads the abbreviation IST as Israel's +02:00, as PostgreSQL does"),
    ("storage_version/*", "drop", "DuckDB's storage versions, the format of its database files"),
    ("extensions/*", "drop", "DuckDB's extension loading: serened links its extensions"),
    ("function/generic/least_greatest_collated.test", "sdb",
     "serened's least and greatest keep the first of equal intervals and order TIMETZ values by their UTC time, "
     "as DuckDB's test expects"),
    ("function/generic/least_greatest_dense.test", "sdb",
     "serened's greatest keeps the sign of a FLOAT zero and orders TIMETZ values by their UTC time, "
     "as DuckDB's test expects"),
    ("function/generic/test_approx_database_count.test", "drop",
     "DuckDB's `duckdb_approx_database_count()`, which serened doesn't have: `sdb_databases()` lists the databases"),
    ("function/generic/test_barrier.test", "duck",
     "serened's join filter pushdown removes a row before a cast in the WHERE clause can fail on it, where PostgreSQL "
     "fails"),
    ("function/generic/test_connection_count.test", "drop",
     "DuckDB's `duckdb_connection_count()`, which serened doesn't have: `pg_stat_activity` lists the connections"),
    ("function/generic/test_table_param.test", "sdb", "serened writes a whole DOUBLE without `.0`, as PostgreSQL does"),
    ("function/numeric/test_gcd_lcm.test", "sdb",
     "serened's gcd fails on the smallest BIGINT (serenedb/serenedb#3739)"),
    ("function/numeric/test_round.test", "sdb",
     "serened rounds a DOUBLE by its product with a power of ten (serenedb/serenedb#3247) and an infinity to 0 "
     "at a negative precision (serenedb/serenedb#3738)"),
    ("function/numeric/test_round_constant_precision.test", "sdb",
     "serened rounds an infinity to 0 at a negative precision (serenedb/serenedb#3738)"),
    ("function/numeric/test_round_even.test", "sdb",
     "serened rounds a DOUBLE by its product with a power of ten, where DuckDB 2.0.1 rounds its stored value "
     "(serenedb/serenedb#3247)"),
    ("function/string/regex_replace_constant.test", "sdb",
     "serened's `regexp_replace` reads its replacement as PostgreSQL's does"),
    ("function/string/test_caseconvert_codepoints.test", "sdb",
     "serened's `lower` and `upper` map the letters Unicode 16 added, as DuckDB's test expects"),
    ("function/string/test_format.test", "sdb", "serened's `format` is PostgreSQL's, which leaves `{}` as written"),
    ("function/string/test_format_extensions.test", "sdb",
     "serened's `format` is PostgreSQL's, which leaves `{}` as written"),
    ("function/string/test_hex_integral_pairs.test", "sdb",
     "serened's `to_hex` of an integer is lowercase, as PostgreSQL's is"),
    ("function/string/test_ilike_ascii_column.test", "sdb",
     "serened's ILIKE lowercases a non-ASCII pattern on an ASCII column as on any other, as DuckDB's test expects"),
    ("function/string/test_like_escape_patterns.test", "sdb",
     "serened's LIKE takes a backslash as its escape character when there is no ESCAPE clause, as PostgreSQL's does"),
    ("function/string/test_printf.test", "sdb", "serened writes a BLOB in PostgreSQL's hex format"),
    ("function/string/test_printf_simple.test", "sdb",
     "serened's `format` is PostgreSQL's, which leaves `{}` as written"),
    ("function/string/test_reverse_mixed.test", "sdb",
     "serened's reverse keeps each grapheme cluster whole, as DuckDB's does, where PostgreSQL reverses code points"),
    ("function/string/test_similar_to.test", "pg",
     "serened's SIMILAR TO takes `%` and `_` as wildcards, as PostgreSQL's does"),
    ("function/string/test_split_part.test", "sdb",
     "serened's `split_part` returns the whole string for an empty separator, as PostgreSQL's does"),
    ("function/string/test_string_split.test", "sdb",
     "serened's `string_split` splits as PostgreSQL's `string_to_array` does"),
    ("extension/*", "drop", "DuckDB's extension loading: serened links its extensions"),
    ("sqlite/select*", "drop", "SQLite's select tests: tests/sqllogic/any/pg/sqlite runs SQLite's own"),
    ("sqlite/tags/*", "drop", "the tags of DuckDB's test runner"),
    ("function/blob/test_concat_blob.test", "sdb", "serened casts a BLOB to text in hex, as PostgreSQL casts a bytea"),
    ("function/date/test_extract_edge_cases.test", "sdb",
     "serened names an EXTRACT column date_part, as its docs say, where PostgreSQL names it extract"),
    ("function/index/index_key.test", "drop",
     "DuckDB's index_key function, the key of its ART index, which serened doesn't have"),
    ("function/list/aggregates/histogram.test", "sdb", "serened casts a double to text as PostgreSQL does"),
    ("function/list/array_to_string.test", "sdb",
     "serened's array_to_string returns NULL for a NULL delimiter and takes a delimiter that changes from row to row, "
     "as PostgreSQL's does"),
    ("function/list/list_concat.test", "sdb", "serened's `||` takes a NULL list as an empty list, as PostgreSQL's does"),
    ("function/list/list_contains.test", "sdb",
     "serened's list_contains returns NULL for a NULL needle, as DuckDB's test expects, where DuckDB 2.0.1 returns false"),
    ("function/list/list_position_null_needle.test", "sdb",
     "serened's list_contains returns NULL for a NULL needle, as DuckDB's test expects, where DuckDB 2.0.1 returns false"),
    ("function/time/test_extract.test", "sdb",
     "serened's EXTRACT returns date_part's types in a column named date_part, where PostgreSQL returns a numeric "
     "named extract (serenedb/serenedb#1966)"),
    ("function/tokenize/operator_tokenize.test", "sdb",
     "serened's sql_tokenize classifies some tokens as DuckDB's test expects, where DuckDB 2.0.1 classifies them otherwise"),
    ("function/tokenize/simple_tokenize.test", "sdb",
     "serened's sql_tokenize classifies some tokens as DuckDB's test expects, where DuckDB 2.0.1 classifies them otherwise"),
    ("function/list/lambdas/arrow/*_deprecated.test", "drop",
     "DuckDB's deprecated lambda arrow (`->`): serened's lambdas take the `lambda` keyword only"),
    ("settings/deprecated_settings.test", "drop", "DuckDB's deprecated settings, which serened doesn't have"),
    ("settings/setting_profiling_mode.test", "drop", "DuckDB's deprecated settings, which serened doesn't have"),
    ("copy/parquet/parquet_debug_use_openssl.test", "drop", "DuckDB's deprecated Parquet options, which serened doesn't take"),
    ("copy/parquet/dictionary_compression_ratio_threshold.test", "drop",
     "DuckDB's deprecated Parquet options, which serened doesn't take"),
    ("copy/parquet/required_dictionary_page_boundary.test", "sdb",
     "serened's Parquet reader reads no page index and has no parquet_use_page_index setting"),
    ("table_function/duckdb_dialects.test", "drop",
     "DuckDB's SQL dialects (`duckdb_dialects()`, `current_dialect`), which serened doesn't have"),
    ("window/test_window_filtered_count.test_slow", "sdb",
     "the fork's running count of a filtered frame: DuckDB 2.0.1 counts row by row, past the file's max_execution_time"),
    ("window/test_window_tpcds.test", "sdb",
     "serened's avg returns double precision (serenedb/serenedb#1435) and its DECIMAL without a precision prints "
     "ten fractional digits"),
    ("storage/concurrent_wal/concurrent_checkpoint_abort.test_slow", "drop", "feature removed in #2983: DuckDB database files"),
    ("storage/encryption/temp_files/temp_directory_enable_external_access.test", "drop", "feature removed in #2983: DuckDB database files"),
    ("storage/prefetch/prefetch_run_size_cap.test", "drop", "feature removed in #2983: DuckDB database files"),
    ("trigger/trigger_before_after_mixed.test", "sdb",
     "serened's AFTER statement trigger reads its table as it was before the statement (serenedb/serenedb#2196)"),
    ("trigger/trigger_for_each_row.test", "sdb",
     "serened's AFTER row trigger reads its table as it was before the statement "
     "(serenedb/serenedb#3636)"),
    ("trigger/trigger_multiple_per_event.test", "sdb",
     "serened's triggers on one event read their tables as they were before the statement "
     "(serenedb/serenedb#3636)"),
    *((f"storage/rowid_gaps/{name}.test", "drop",
       "DuckDB's rowids, which keep their gaps across checkpoints and vacuums: serened's rowid is a row's position "
       "in the snapshot a statement reads (docs/reference/sql/select/index.md)")
      for name in (
        "alter_preserves_rowid_gaps",
        "append_after_gap_checkpoint",
        "bulk_append_after_gap_checkpoint",
        "indexed_checkpoint_drop_row_group",
        "indexed_geometry_legacy_no_remap",
        "indexed_geometry_vacuum_remap",
        "indexed_incremental_vacuum_remap",
        "indexed_old_storage_keeps_deleted_row_group",
        "indexed_remap_duplicate_key_across_tasks",
        "indexed_remap_merges_across_gap",
        "indexed_remap_partial_chunk",
        "indexed_remap_same_key_rowid_collision",
        "leading_gap_lookup",
        "old_storage_dense_rewrite",
        "wal_replay_after_gap_checkpoint",
      )),
    ("storage/serenedb_state_in_duckdb_file.test", "drop", "feature removed in #2983: DuckDB database files"),
    ("trigger/trigger_returning.test", "sdb", "serened's default schema is public, as in PostgreSQL"),
    ("trigger/trigger_update_from_multi_match.test", "sdb",
     "serened's `UPDATE ... FROM` updates each row once, as PostgreSQL's does"),
    ("storage/compression/rle/rle_constant.test", "sdb",
     "the file writes its rows out with serened's VACUUM (FLUSH_TABLE) and counts kinds of vectors, since serened's "
     "scan keeps no insertion order (serenedb/serenedb#2105)"),
    ("storage/compression/skip_explicit_compression_analyze.test", "drop",
     "DuckDB's Dictionary codec and the compression analysis it skips, which serened doesn't have"),
    ("storage/compression/storage_version_compatibility.test_slow", "drop",
     "DuckDB's storage versions, the format of its database files"),
    ("storage/types/variant/variant_index.test", "sdb", "serened takes a UNIQUE constraint on a VARIANT column"),
    ("storage/types/variant/variant_storage_version.test", "drop",
     "DuckDB's storage versions, the format of its database files"),
    ("storage/*", "pg duck", "our tables' storage: what a restart replays from our log, what a checkpoint writes"),
    ("attach/*", "pg duck", "our databases in place of attached DuckDB files"),
    ("copy_database/*", "pg duck", "COPY FROM DATABASE between our databases"),
    ("vacuum/*", "pg duck", "VACUUM of our tables"),
    ("parser/function_chaining.test", "sdb",
     "serened's functions are in `pg_catalog`, as PostgreSQL's are, and it has no schema `main`"),
    ("parser/test_columns_unpacked.test", "sdb",
     "serened names a function call's column after the function, as PostgreSQL does"),
    ("parser/test_value_functions.test", "sdb",
     "serened's `user` is the session's role, as PostgreSQL's is"),
    ("parser/unreserved_keyword_casing.test", "sdb",
     "serened folds an unquoted name to lower case, as PostgreSQL does"),
    ("transactions/conflict_drop_then_delete.test", "sdb",
     "serened fails a write to a table that another transaction dropped when the write runs, where DuckDB fails "
     "the COMMIT"),
    ("transactions/test_alter_sequence_ownership_conflict*.test", "sdb",
     "serened's `OWNED BY` names a table's column, as PostgreSQL's does"),
    ("transactions/test_from_update_conflict.test", "sdb",
     "of two transactions that update a row, the first to commit wins in serened, where DuckDB reports a conflict"),
    ("transactions/test_index_pending_update.test", "sdb",
     "serened creates an index beside another transaction's pending update, whose COMMIT then fails"),
    ("transactions/test_transaction_functionality.test", "sdb",
     "serened warns on COMMIT or ROLLBACK outside a transaction and on BEGIN inside one, as PostgreSQL does"),
    ("transactions/transaction_errors.test", "sdb",
     "serened warns on COMMIT or ROLLBACK outside a transaction and on BEGIN inside one, as PostgreSQL does"),
    ("transactions/*", "pg duck", "our transactions"),
    ("index/art/constraints/test_art_simple_update.test", "sdb",
     "serened's rowid is the row's position in storage, which an UPDATE changes"),
    ("index/art/constraints/test_art_tx_delete_with_global_nested.test", "sdb",
     "serened's rowid is the row's position in storage"),
    ("index/art/constraints/test_art_tx_deletes_list.test", "sdb",
     "of two transactions that delete a row, the first to commit wins in serened, and its rowid is the row's "
     "position in storage"),
    ("index/art/constraints/test_art_tx_deletes_varchar.test", "sdb",
     "of two transactions that delete a row, the first to commit wins in serened, and its rowid is the row's "
     "position in storage"),
    ("index/art/constraints/test_art_tx_over_eager.test", "sdb", "serened's transactions default to REPEATABLE READ"),
    ("index/art/constraints/test_art_tx_returning.test", "sdb", "serened checks a primary key when the statement ends"),
    ("index/art/constraints/test_art_tx_update_with_global_nested.test", "sdb",
     "serened's rowid is the row's position in storage"),
    ("index/art/constraints/test_art_tx_updates_list.test", "sdb",
     "of two transactions that change a row, the first to commit wins in serened, and its rowid is the row's "
     "position in storage"),
    ("index/art/constraints/test_art_tx_updates_pk_col.test", "sdb",
     "of two transactions that change a row, the first to commit wins in serened, and its rowid is the row's "
     "position in storage"),
    ("index/art/constraints/test_art_tx_upsert_with_global_nested.test", "sdb",
     "serened's rowid is the row's position in storage"),
    ("index/art/constraints/test_art_tx_upserts_list.test", "sdb",
     "of two transactions that change a row, the first to commit wins in serened, and its rowid is the row's "
     "position in storage"),
    ("index/art/constraints/test_art_tx_upserts_local.test", "sdb",
     "serened refuses a statement that proposes a key twice, as PostgreSQL does, and its rowid is the row's "
     "position in storage"),
    ("index/art/constraints/test_art_upsert_duplicate.test", "sdb",
     "serened refuses a statement that proposes a key twice, as PostgreSQL does"),
    ("index/art/create_drop/test_art_invalid_create_index.test", "sdb",
     "serened indexes a list column element by element"),
    ("index/art/issues/test_art_fuzzer.test", "sdb", "serened refuses an indexed expression that reads no column"),
    ("index/art/scan/test_art_null_bytes.test", "sdb", "serened reads a BLOB literal as PostgreSQL reads a bytea"),
    ("index/art/test_art_tx_update_key.test", "sdb", "serened's rowid is the row's position in storage"),
    ("index/*", "pg duck", "our inverted index in place of DuckDB's ART"),
    ("keywords/keywords_in_expressions.test", "sdb", "serened matches a quoted type name exactly, as PostgreSQL does"),
    ("parallelism/interquery/concurrent_writes_during_constraint_index_creation.test_slow", "sdb",
     "its index is serened's inverted index, and DuckDB 2.0.1 fails its second half now and then"),
    ("parallelism/interquery/scan_default_system_tables.test_slow", "sdb",
     "parallel scans of serened's system views"),
    ("parallelism/interquery/*", "pg duck", "concurrent transactions on our tables"),
    ("geometry/st_affine.test", "sdb", "serened's ST_Affine keeps M and moves Z, as PostGIS's does"),
    ("explain/*", "sdb", "query plans are serened's own"),
    ("filter/test_zonemap.test_slow", "sdb", "its plans show serened's scan filters"),
    ("pragma/profiling/*", "sdb", "profiler output is serened's own"),
    ("detailed_profiler/*", "sdb", "profiler output is serened's own"),
    ("profiling/*", "sdb", "profiler output is serened's own"),
    ("progress_bar/*", "sdb", "the progress bar is serened's own"),
    ("progress/*", "sdb", "query progress is serened's own"),
    ("pg_catalog/*", "pg", "PostgreSQL's catalog"),
    ("copy/csv/test_csv_typed_decode.test", "sdb",
     "serened words a CSV conversion error as DuckDB's own test expects"),
    ("copy/csv/test_dateformat.test", "sdb",
     "serened applies a timestamp format to every timestamp type and takes 'iso' for the ISO format, "
     "as DuckDB's own test expects"),
    ("copy/csv/test_decimal.test", "sdb", "serened's DECIMAL without a width is DECIMAL(38,10)"),
    ("copy/csv/test_escape_long_value.test", "sdb",
     "serened's COPY takes a one-byte delimiter, as PostgreSQL's does (serenedb/serenedb#2959)"),
    ("copy/csv/test_force_not_null_projection.test", "sdb",
     "serened's force_not_null reads an empty value as an empty string, as DuckDB's own test expects"),
    ("copy/csv/test_ncvoter.test", "sdb",
     "serened's COPY in the csv format reads a quoted empty value as an empty string, as PostgreSQL does"),
    ("copy/csv/test_non_unicode_header.test", "sdb",
     "serened words a CSV conversion error as DuckDB's own test expects"),
    ("copy/csv/test_ontime.test", "sdb",
     "serened's COPY in the csv format reads a quoted empty value as an empty string, as PostgreSQL does, "
     "so an empty number fails to load"),
    ("copy/csv/test_skip_comment_after_invalid.test", "sdb",
     "serened reads a line whose comment follows an invalid byte as a comment line, as DuckDB's own test expects"),
    ("copy/csv/test_sniff_type_runs.test", "sdb",
     "serened sniffs numbers with thousands separators as BIGINT, as DuckDB's own test expects"),
    ("copy/csv/timestamp_with_tz.test", "sdb",
     "serened reads a timestamp with AM or PM as PostgreSQL does and as DuckDB's own test expects"),
    ("copy/csv/write_header_default.test", "sdb",
     "serened's COPY TO writes a CSV file without a header unless asked, as PostgreSQL does"),
    ("copy/csv/zstd_fs.test", "sdb",
     "serened's COPY in the csv format reads a quoted empty value as an empty string, as PostgreSQL does"),
    ("copy/csv/test_csv_wrong_file.test_slow", "drop", "feature removed in #2983: DuckDB database files"),
    ("copy/csv/test_empty_quote.test", "sdb", "serened's COPY refuses an empty quote or escape, as PostgreSQL's does"),
    ("returning/returning_update.test", "sdb",
     "serened's `UPDATE ... FROM` updates each row once, as PostgreSQL's does"),
    ("select/test_projection_names.test", "sdb", "serened folds an unquoted name to lower case, as PostgreSQL does"),
    ("aggregate/aggregates/approx_quantile_nonpositive.test", "sdb",
     "serened's `approx_quantile` of values that are all zero or negative stays within them, as DuckDB's test expects"),
    ("aggregate/aggregates/arg_min_max_n.test", "sdb",
     "serened lists the tied values of `arg_max` with n in the order of its `ORDER BY`, as DuckDB's test expects"),
    ("aggregate/aggregates/histogram_tpch.test_slow", "sdb",
     "serened's `range` of dates gives dates, as DuckDB's test expects, and serened writes a whole DOUBLE "
     "without `.0`, as PostgreSQL does"),
    ("copy/csv/auto/test_auto_greek_ncvoter.test", "sdb",
     "serened's COPY reads a quoted empty value as an empty string, as PostgreSQL does"),
    ("copy/csv/auto/test_auto_ontime.test", "sdb",
     "serened's COPY reads a quoted empty value as an empty string, as PostgreSQL does"),
    ("copy/csv/auto/test_header_completion.test", "sdb",
     "serened names a duplicate header that meets another column's name a_2, as DuckDB's test expects"),
    ("copy/csv/auto/test_sniffer_blob.test", "sdb",
     "serened reads a BYTEA string as PostgreSQL does, with one `\\x` before all its hex digits"),
    ("copy/csv/multidelimiter/test_abac.test", "sdb",
     "serened's COPY takes a one-byte delimiter, as PostgreSQL does (serenedb/serenedb#2959)"),
    ("copy/csv/parallel/test_parallel_cast_errors.test", "sdb",
     "serened words a CSV cast error as DuckDB's test expects"),
    ("copy/csv/parallel/test_parallel_row_shapes.test", "sdb",
     "serened applies `force_not_null` to its own column in any column order, as DuckDB's test expects"),
    ("copy/csv/rejects/csv_buffer_size_rejects.test_slow", "sdb",
     "serened words a CSV cast error as DuckDB's test expects"),
    ("copy/csv/rejects/csv_rejects_auto.test", "sdb", "serened words a CSV cast error as DuckDB's test expects"),
    ("copy/csv/rejects/csv_rejects_flush_cast.test", "sdb", "serened words a CSV cast error as DuckDB's test expects"),
    ("copy/csv/rejects/csv_rejects_flush_message.test", "sdb",
     "serened words a CSV cast error and names its column as DuckDB's test expects, and its DECIMAL is DECIMAL(38,10)"),
    ("copy/csv/rejects/csv_rejects_read.test", "sdb", "serened words a CSV cast error as DuckDB's test expects"),
    ("copy/csv/rejects/csv_rejects_two_tables.test", "sdb", "serened words a CSV cast error as DuckDB's test expects"),
    ("copy/csv/rejects/test_mixed.test", "sdb", "serened words a CSV cast error as DuckDB's test expects"),
    ("copy/csv/rejects/test_multiple_errors_same_line.test", "sdb",
     "serened words a CSV cast error as DuckDB's test expects"),
    ("aggregate/aggregates/test_corr.test", "sdb",
     "serened's `corr` is NULL when a variance is zero, as PostgreSQL's is"),
    ("aggregate/aggregates/test_corr_covar_batched.test", "sdb",
     "serened's `corr` is NULL when a variance is zero, as PostgreSQL's is"),
    ("aggregate/aggregates/test_count_all_types.test", "sdb",
     "serened's `rowid` numbers the rows of each storage segment, so the file merges the table into one segment first"),
    ("aggregate/aggregates/test_median.test", "sdb",
     "serened's median of TIME WITH TIME ZONE values interpolates their offsets, as DuckDB's test expects"),
    ("aggregate/aggregates/test_minmax_14145.test", "sdb",
     "serened names a function call's column after the function, as PostgreSQL does"),
    ("aggregate/aggregates/test_regression.test", "sdb",
     "serened's `regr_slope` is NULL when the variance of x is zero, as PostgreSQL's is"),
    ("copy/parquet/kv_metadata.test", "sdb", "serened casts a BLOB to text in hex, as PostgreSQL casts a bytea"),
    ("copy/parquet/metadata_full.test", "sdb", "serened casts a BLOB to text in hex, as PostgreSQL casts a bytea"),
    ("copy/parquet/parquet_13053_duplicate_column_names.test", "sdb",
     "serened gives a repeated column name the lowest number no column has, as its JSON reader does"),
    ("copy/parquet/parquet_file_index_pruned_files.test", "sdb",
     "serened keeps a file's position in the list the scan was bound with when filters prune files, as DuckDB's "
     "own test expects"),
    ("copy/parquet/parquet_filename.test", "sdb", "serened casts a BLOB to text in hex, as PostgreSQL casts a bytea"),
    ("copy/parquet/parquet_metadata_blob.test", "sdb",
     "serened casts text to a BLOB as PostgreSQL casts text to bytea, reading hex digits after a leading `\\x`"),
    ("copy/parquet/parquet_nan_count.test", "sdb",
     "serened writes a whole FLOAT or DOUBLE without `.0`, as PostgreSQL does and DuckDB's own test expects"),
    ("copy/parquet/writer/write_stats_min_max.test_slow", "sdb",
     "serened casts text to a BLOB as PostgreSQL casts text to bytea, reading hex digits after a leading `\\x`"),
    ("optimizer/joins/join_on_doubles.test", "sdb",
     "serened writes a DOUBLE as text as PostgreSQL does, and every NaN as `NaN`"),
    ("optimizer/joins/join_on_floats.test", "sdb",
     "serened writes a FLOAT as text as PostgreSQL does, and every NaN as `NaN`"),
    ("optimizer/joins/joins_with_correlated_subqueries.test", "sdb",
     "serened computes a correlated subquery that COALESCE doesn't need, and its division by zero fails "
     "(serenedb/serenedb#1899)"),
    ("optimizer/joins/updating_the_join_node_hash_map_has_no_errors.test_slow", "sdb",
     "serened has no `scalar_subquery_error_on_multiple_rows`, so a scalar subquery that returns more than one row "
     "always fails, as in PostgreSQL"),
    ("optimizer/projection_placement/lift_through_left_join_filter.test", "sdb",
     "serened writes a whole DOUBLE without `.0`, as PostgreSQL does and DuckDB's own test expects"),
    ("optimizer/projection_placement/lift_through_nested_joins.test", "sdb",
     "serened writes a whole DOUBLE without `.0`, as PostgreSQL does and DuckDB's own test expects"),
    ("copy/copy_blob.test", "sdb",
     "serened's gzip file of a three-byte blob is 29 bytes, as DuckDB's own test expects, "
     "where DuckDB 2.0.1 writes 26"),
    ("copy/copy_cte.test", "sdb",
     "serened returns the rows of a query over a COPY CTE, as DuckDB's own test expects, "
     "where DuckDB 2.0.1 returns none"),
    ("copy/file_size_bytes.test", "sdb",
     "serened's CSV COPY checks FILE_SIZE_BYTES only every 131072 rows "
     "(serenedb/serenedb#3795) and its scan reads a small table on one thread"),
    ("copy/file_size_bytes_large.test_slow", "sdb",
     "serened's CSV COPY checks FILE_SIZE_BYTES only every 131072 rows "
     "(serenedb/serenedb#3795)"),
    ("aggregate/aggregate_state_export/*", "duck", "DuckDB's EXPORT_STATE of aggregates"),
    ("optimizer/nested_null_segment_pruning.test", "sdb",
     "serened's scan reads only the rows its index finds for IS NULL"),
    ("optimizer/regex_optimizer_anchors.test", "sdb",
     "serened's `regexp_replace` reads the backslashes of a replacement as PostgreSQL's does"),
    ("optimizer/secure_view_pushed_filter_statistics.test", "sdb",
     "serened's secure views hide the statistics of the rows they filter, as DuckDB's own test expects"),
    ("optimizer/test_rowid_pruning.test", "sdb",
     "serened's `rowid` numbers the rows of each storage segment, so the file merges each table into one segment first"),
    ("optimizer/pushdown/parquet_or_pushdown.test", "sdb", "its plans show serened's scan filters"),
    ("optimizer/*", "duck", "DuckDB's optimizer: its results, plans are serened's own"),
    ("copy/csv/comment_quoting.test", "sdb",
     "serened's COPY TO writes the CSV of PostgreSQL, which has no comment character to quote"),
    ("copy/csv/csv_line_too_long.test", "sdb",
     "serened's COPY takes COMPRESSION and the options of read_csv, which PostgreSQL's COPY refuses"),
    ("copy/csv/csv_nullstr_list.test", "sdb",
     "serened's COPY TO takes a list for NULL as the list's text (serenedb/serenedb#3778)"),
    ("copy/csv/empty_string_quote.test", "sdb",
     "serened's COPY in the csv format reads a quoted empty value as an empty string, as PostgreSQL does"),
    ("copy/csv/test_blob.test", "sdb",
     "serened reads a BYTEA string as PostgreSQL does, with one `\\x` before all its hex digits"),
    ("copy/csv/test_copy.test", "sdb",
     "serened's COPY reads its options as PostgreSQL's does, a number as text, and words their errors the same way"),
    ("copy/csv/test_copy_null.test", "sdb",
     "serened's COPY reads NULL in the csv format as PostgreSQL does, where a quoted value is never NULL"),
    ("copy/*", "pg duck", "COPY with PostgreSQL's options on PostgreSQL; read_csv and DuckDB's own options on DuckDB"),
    ("json/issues/issue16968.test", "sdb",
     "serened's `json()` returns NULL for a BLOB or BIT argument (serenedb/serenedb#3689)"),
    ("json/issues/issue17135.test", "sdb",
     "serened types a JSON integer in the BIGINT range as BIGINT, as DuckDB's own test expects"),
    ("json/scalar/test_json_create_columns.test", "sdb",
     "serened writes an interval as PostgreSQL does, applies COPY's formats inside a tuple and writes a `\\u` escape "
     "in lower case, as DuckDB's own test expects"),
    ("json/scalar/test_json_document_values.test", "sdb",
     "serened keeps an overlong JSON number as written, as DuckDB's own test expects"),
    ("json/scalar/test_json_dot_syntax.test", "sdb", "serened's dot syntax reads no member of a JSON value"),
    ("json/scalar/test_json_extract.test", "sdb",
     "serened's `->` and `->>` take a member name on a JSON value, and its `json_extract_path` is PostgreSQL's"),
    ("json/scalar/test_json_extract_input_types.test", "sdb",
     "serened's `json_extract` takes a member name on a JSON value and a JSONPath on text"),
    ("json/scalar/test_json_number_text.test", "sdb",
     "serened writes a JSON number read into VARCHAR as its JSON writer does, as DuckDB's own test expects"),
    ("json/scalar/test_json_path.test", "sdb",
     "serened returns the matches of `..` in the order of the document, and its `->` takes a member name on a JSON value"),
    ("json/scalar/test_json_transform.test", "sdb",
     "serened's DECIMAL without a width has ten fractional digits, and it words a failed conversion as its casts do"),
    ("json/scalar/test_json_transform_direct.test", "sdb",
     "serened matches a JSON key to a field name in any case, as DuckDB's own test expects"),
    ("json/scalar/test_json_type.test", "sdb",
     "serened types a JSON integer in the BIGINT range as BIGINT, as DuckDB's own test expects"),
    ("json/scalar/test_json_writer_layout.test", "sdb",
     "serened's JSON writer copies a number as written and a `\\u` escape in lower case, as DuckDB's own test expects"),
    ("json/table/read_json_dates.test", "sdb",
     "serened detects a timestamp with a `%z` offset, and its `json_extract_string` takes a member name on a JSON value"),
    ("json/table/read_json_direct_nested.test", "sdb",
     "serened matches a JSON key to a field name in any case, as DuckDB's own test expects"),
    ("json/table/read_json_json_columns.test", "sdb",
     "serened keeps the numbers of a JSON column as written, as DuckDB's own test expects"),
    ("json/table/read_json_key_case.test", "sdb",
     "serened matches a JSON key to a column name in any case, as DuckDB's own test expects"),
    ("json/table/test_json_table_in_out.test_slow", "sdb",
     "serened types a JSON integer in the BIGINT range as BIGINT, and its `json_extract` takes a member name on a JSON "
     "value"),
    ("json/test_json_geometry_format.test", "sdb",
     "serened writes a GEOMETRY inside a tuple as GeoJSON, as DuckDB's own test expects"),
    ("json/test_json_serialize_plan.test", "sdb",
     "serened's `json_extract` takes a member name on a JSON value, and its `json()` of a JSON value returns NULL "
     "(serenedb/serenedb#3689)"),
    ("json/test_json_sqlite.test", "sdb", "serened's `json_extract` keeps a JSON number as written, as DuckDB's own test expects"),
    ("json/*", "duck", "DuckDB's json extension"),
    ("delete/cleanup_delete_on_conflict.test", "sdb",
     "of two transactions that delete a row, the first to commit wins in serened, where DuckDB reports a conflict"),
    ("delete/full_vector_delete_rollback.test", "sdb",
     "of two transactions that delete a row, the first to commit wins in serened, where DuckDB reports a conflict"),
    ("generated_columns/virtual/cascading_delete.test", "sdb",
     "serened drops a table's last column, as PostgreSQL does"),
    ("generated_columns/virtual/create_table.test", "sdb",
     "serened creates a table whose only column is generated, as PostgreSQL 18 does"),
    ("generated_columns/virtual/group_by.test", "sdb",
     "serened has no `sqlite_master`, and its `sdb_tables()` lists every database of the server, with the schema in each definition"),
    ("arrow/arrow_testing.test", "sdb", "serened numbers a repeated Arrow field name as DuckDB's own test expects"),
    ("show_select/show_settings.test", "pg",
     "serened's `SHOW` reads a setting, as PostgreSQL's does, and serened has no `show_behavior`"),
    ("show_select/test_describe_all.test", "sdb",
     "serened's `DESCRIBE` lists every database of the server, and its tables are in `public`"),
    ("show_select/test_summarize.test", "sdb",
     "serened writes a BLOB in hex and a whole DOUBLE without `.0`, as PostgreSQL does, and its TIMETZ quantiles "
     "are wrong (serenedb/serenedb#3577)"),
    ("parquet/test_filename_column.test", "sdb",
     "serened reads a bare name in a table function's arguments as a column"),
    ("parquet/variant/variant_blob_roundtrip.test", "sdb",
     "serened casts a BLOB to VARCHAR in hex, as PostgreSQL does"),
    ("parquet/*", "duck", "DuckDB's Parquet reader and writer"),
    ("geoparquet/*", "duck", "DuckDB's GeoParquet"),
    ("avro/copy/test_temporal_types.test", "sdb",
     "serened writes a TIMESTAMP_MS to Avro in microseconds, as DuckDB's own test expects"),
    ("avro/copy/written_statistics.test", "sdb",
     "serened writes Avro files of the sizes DuckDB's own test expects, smaller than DuckDB 2.0.1's"),
    ("avro/reader/logical_uuid.test", "sdb",
     "serened reads an Avro uuid on a string as UUID, as DuckDB's own test expects"),
    ("markdown/markdown.test", "sdb", "serened links the markdown extension, so its functions exist before any LOAD"),
    ("markdown/markdown_blocks_metadata.test", "sdb",
     "serened leaves the frontmatter block out for extract_metadata false, as DuckDB's own test expects"),
    ("markdown/markdown_copy_cell_types.test", "sdb",
     "serened writes the table cells of every type as DuckDB's own test expects"),
    ("markdown/markdown_copy_cells.test", "sdb",
     "serened escapes every pipe and line break of a table cell as DuckDB's own test expects"),
    ("markdown/markdown_empty_sections.test", "sdb",
     "serened leaves an empty section out for include_empty_sections false, as DuckDB's own test expects"),
    ("markdown/markdown_large_documents.test", "sdb",
     "serened's sections hold the content DuckDB's own test expects, one character less each than DuckDB 2.0.1's"),
    ("markdown/markdown_section_lines.test", "sdb",
     "serened counts section lines from a file's first line, frontmatter included, as DuckDB's own test expects"),
    ("markdown/markdown_sections_ast.test", "sdb",
     "serened makes a hyphen of a dot in a section id and numbers repeated ids as DuckDB's own test expects"),
    ("markdown/markdown_sections_features.test", "sdb",
     "serened writes punctuation in a heading as a hyphen in its section id, as DuckDB's own test expects"),
    ("markdown/markdown_typed_results.test", "sdb",
     "serened's extractors return NULL for a NULL document and count section lines from the first line, "
     "as DuckDB's own test expects"),
    ("markdown/read_markdown_line_endings.test", "sdb",
     "serened turns each lone CR into a line feed, as DuckDB's own test expects"),
    ("markdown/read_markdown_mapped_file.test", "sdb",
     "serened turns the CRLFs of a large file into line feeds and numbers repeated section ids as DuckDB's own test "
     "expects"),
    ("markdown/wikilinks_tags.test", "sdb",
     "serened finds tags outside fenced code only, as DuckDB's own test expects"),
    ("avro/*", "duck", "read_avro and COPY to Avro"),
    ("arrow/*", "duck", "Arrow"),
    ("markdown/*", "duck", "the markdown extension"),
    ("formats/number_text.test", "sdb",
     "serened prints an infinite DOUBLE, and a boolean in CSV, as PostgreSQL does"),
    ("formats/number_text_batches.test", "sdb",
     "serened's `format()` is PostgreSQL's, which takes `%s` placeholders"),
    ("formats/number_text_wide.test", "sdb",
     "serened prints a zero before the point of a DECIMAL(38,38), as PostgreSQL does"),
    ("formats/value_text.test", "sdb",
     "serened prints decimals and intervals as PostgreSQL does, and its CSV and Markdown differ from its casts "
     "(serenedb/serenedb#2684)"),
    ("formats/value_text_timetz_tzns.test", "sdb",
     "serened's cast to VARCHAR drops the seconds of a historical zone offset, which its CSV keeps "
     "(serenedb/serenedb#1965)"),
    ("formats/*", "duck", "DuckDB's file formats"),
    ("multi_file/*", "duck", "DuckDB's multi-file reader"),
    ("table_function/duckdb_constraints_issue12863.test", "sdb",
     "serened names constraints as PostgreSQL does"),
    ("table_function/generate_series_integer.test", "sdb",
     "serened's `generate_series` of integers returns INTEGER, as PostgreSQL's does"),
    ("table_function/information_schema.test", "sdb",
     "serened's `information_schema` lists constraints and views as PostgreSQL 18's does"),
    ("table_function/information_schema_fkey_constraint_names.test", "sdb",
     "serened names constraints as PostgreSQL does"),
    ("table_function/postgres_setof_compatibility.test", "sdb",
     "serened's `generate_series` of integers returns INTEGER, as PostgreSQL's does"),
    ("table_function/test_repeat_row_function.test", "sdb",
     "a bare name in a table function's arguments is a column in serened, as in PostgreSQL"),
    ("table_function/*", "duck", "DuckDB's table functions"),
    ("secrets/secret_compatibility_http.test", "drop",
     "its expected rows hold Stripe's published test key, which the key scan and GitHub's push protection refuse"),
    ("secrets/*", "duck", "DuckDB's secrets"),
    ("settings/set_schema_temp_main.test", "sdb",
     "serened has no `system` catalog, and it creates a schema in the temporary catalog "
     "(serenedb/serenedb#3647)"),
    ("settings/access_mode.test", "drop",
     "DuckDB's access_mode setting, which serened doesn't have: `ATTACH ... (READ_ONLY)` opens a database read-only"),
    ("settings/user_agent.test", "sdb", "serened's user agent names SereneDB, and it has no `duckdb_api` setting"),
    ("settings/dialect_compatibility_mode.test", "drop",
     "DuckDB's dialect_compatibility_mode setting, which serened doesn't have"),
    ("local/catalog_custom_setup/fixture/case_sensitivity/unquoted_uppercase_identifier_cache.test", "drop",
     "DuckDB's preserve_identifier_case setting, which serened doesn't have: it folds an unquoted name to lower case, "
     "as PostgreSQL does"),
    ("settings/*", "duck", "DuckDB's settings"),
    ("pragma/test_pragma_database_list.test", "drop",
     "DuckDB's PRAGMA database_list and `pragma_database_list`, which serened doesn't have: `sdb_databases()` lists "
     "its databases"),
    ("pragma/test_pragma_version.test", "sdb",
     "serened's `pragma_version()` gives its own release without a leading v and no codename, and it has no "
     "`extension_versions`"),
    ("pragma/test_query_log.test", "sdb",
     "serened logs queries through its server-wide logger in place of DuckDB's removed `log_query_path`"),
    ("pragma/test_show_tables_temp_views.test", "sdb",
     "serened's default schema is `public` and its temporary schema `pg_temp`, and `SET schema` sets the search "
     "path, as in PostgreSQL"),
    ("pragma/test_table_info.test", "drop",
     "DuckDB's PRAGMA table_info and `pragma_table_info`, which serened doesn't have: DESCRIBE describes a table"),
    ("pragma/*", "duck", "DuckDB's PRAGMAs"),
    ("logging/*", "duck", "DuckDB's logging"),
    ("catalog/case_insensitive_alter.test", "sdb",
     "serened folds an unquoted name to lower case and matches a quoted one only in its own case, as PostgreSQL does"),
    ("catalog/case_insensitive_binder.test", "sdb",
     "serened folds an unquoted name to lower case and matches a quoted one only in its own case, as PostgreSQL does"),
    ("catalog/case_insensitive_caps.test", "sdb",
     "serened folds an unquoted name to lower case and matches a quoted one only in its own case, as PostgreSQL does"),
    ("catalog/case_insensitive_using.test", "sdb",
     "serened folds an unquoted name to lower case and matches a quoted one only in its own case, as PostgreSQL does"),
    ("catalog/dependencies/add_column_to_table_referenced_by_view.test", "sdb",
     "serened's view over `SELECT *` also returns the columns its table gets later"),
    ("catalog/dependencies/remove_table_column_referenced_by_index.test", "sdb",
     "serened's DROP COLUMN drops the indexes on the column, as PostgreSQL's does"),
    ("catalog/dependencies/rename_view_referenced_by_table_macro.test", "sdb",
     "serened's macro follows a view it reads to the view's new name"),
    ("catalog/dependencies/test_alter_dependency_ownership.test", "sdb",
     "serened's OWNED BY takes a table's column, as PostgreSQL's does"),
    ("catalog/dependencies/test_alter_owned_by.test", "pg",
     "serened's OWNED BY takes a table's column, as PostgreSQL's does"),
    ("catalog/dependencies/test_alter_owning_table.test", "sdb",
     "serened's OWNED BY takes a table's column, as PostgreSQL's does"),
    ("catalog/dependencies/test_concurrent_alter.test", "sdb",
     "serened's OWNED BY takes a table's column, as PostgreSQL's does"),
    ("catalog/dependencies/test_default_value_dependency.test", "sdb",
     "serened's DROP SEQUENCE CASCADE drops the column defaults that use the sequence and keeps their tables, "
     "as PostgreSQL's does"),
    ("catalog/quoted_search_path.test", "sdb",
     "serened reads a quoted search path as one schema name, as PostgreSQL does"),
    ("catalog/test_set_schema.test", "sdb",
     "serened's default schema is public, and its SET schema leaves only that schema on the search path, "
     "as in PostgreSQL"),
    ("catalog/test_set_search_path.test", "sdb",
     "serened reads a quoted search path as one schema name and searches pg_catalog first, as PostgreSQL does"),
    ("catalog/test_temporary.test", "sdb",
     "serened's temporary tables are in pg_temp, and a schema named temp is an ordinary schema, as in PostgreSQL"),
    ("tpch/*", "duck", "dbgen and DuckDB's TPC-H queries"),
    ("tpcds/*", "duck", "dsdgen and DuckDB's TPC-DS queries"),
    ("catalog/function/test_macro_argument_aliased_type.test", "sdb",
     "serened's array_to_string prints a host address with its netmask (serenedb/serenedb#1720)"),
    ("catalog/function/test_macro_issue_18927.test", "sdb",
     "DuckDB 2.0.1 counts one element where DuckDB's own test and serened count two"),
    ("catalog/function/test_macro_positional_reference.test", "sdb",
     "DuckDB 2.0.1 reads a positional reference in a macro's subquery as the subquery's column, "
     "and serened reads the caller's, as DuckDB's own test expects"),
    ("catalog/function/test_recursive_macro_no_dependency.test", "sdb",
     "serened finds the built-in sum in `pg_catalog` before a macro of that name"),
    ("catalog/function/test_simple_macro.test", "pg",
     "serened adds a macro with another number of parameters as an overload of its name, as PostgreSQL does for functions"),
    ("catalog/function/test_sql_function_literal_arguments.test", "sdb",
     "serened gives a string literal the type of the parameter it is passed to, as PostgreSQL does"),
    ("catalog/function/test_table_macro.test", "sdb",
     "serened refuses a scalar macro with the name and parameters of a table macro, as PostgreSQL refuses such a function"),
    ("catalog/view/deferred_binding.test", "drop",
     "DuckDB's DEFER_BINDING option of CREATE VIEW, which serened doesn't have"),
    ("catalog/view/recursive_view.test", "sdb",
     "serened names a scalar subquery of `SELECT *` `?column?` (serenedb/serenedb#3641)"),
    ("catalog/view/test_view_schema_change.test", "sdb", "serened keeps a table that a view reads, as PostgreSQL does"),
    ("peg_parser/qualified_operator.test", "sdb",
     "serened's operators are in `pg_catalog`, as PostgreSQL's are"),
    ("peg_parser/*", "duck", "DuckDB's PEG parser"),
    ("sql_export/alias.test", "sdb", "serened folds an unquoted name to lower case, as PostgreSQL does"),
    ("sql_export/nested_values.test", "sdb",
     "serened compares rows as PostgreSQL does, so a NULL field makes an equality of rows NULL"),
    ("sql_export/pivot_sql_export.test", "sdb",
     "serened's PIVOT on two columns gives the rows DuckDB's own test expects, where DuckDB 2.0.1 gives others"),
    ("sql_export/recursive_payload_types.test", "sdb",
     "serened's functions are in `pg_catalog`, as PostgreSQL's are, and it has no catalog `system`"),
    ("sql_export/*", "duck", "DuckDB's SQL export of plans"),
    ("alter/add_col/test_add_col_distinct_stats.test", "sdb",
     "serened's tables give stats() no distinct count, so approx_unique is NULL (serenedb/serenedb#1015)"),
    ("alter/add_col/test_add_col_transactions.test", "sdb",
     "serened lets a DELETE through beside another transaction's uncommitted ALTER TABLE, where DuckDB refuses it"),
    ("alter/add_pk/test_add_pk_invalid_type.test", "sdb",
     "serened accepts a list column in a primary key, as PostgreSQL accepts an array"),
    ("alter/add_pk/test_add_pk_rollback.test", "sdb",
     "serened checks a key at the statement that breaks it, as PostgreSQL does, where DuckDB checks it at COMMIT"),
    ("alter/alter_type/alter_type_distinct_stats.test", "sdb",
     "serened's tables give stats() no distinct count, so approx_unique is NULL (serenedb/serenedb#1015)"),
    ("alter/alter_type/test_alter_type_transactions.test", "sdb",
     "serened lets a DELETE through beside another transaction's uncommitted ALTER TABLE, where DuckDB refuses it"),
    ("alter/drop_col/test_drop_col_check.test", "sdb",
     "serened's DROP COLUMN drops the CHECK constraints that use the column, as PostgreSQL's does"),
    ("alter/drop_col/test_drop_col_failure.test", "sdb", "serened drops a table's last column, as PostgreSQL does"),
    ("alter/drop_col/test_drop_col_index.test", "sdb",
     "serened's DROP COLUMN drops the indexes on the column, as PostgreSQL's does"),
    ("alter/drop_col/test_drop_col_transactions.test", "sdb",
     "serened lets a DELETE through beside another transaction's uncommitted ALTER TABLE, where DuckDB refuses it"),
    ("variables/*", "duck", "DuckDB's SQL variables"),
    ("vector_types/*", "duck", "DuckDB's vector types"),
    ("variant/*", "duck", "DuckDB's VARIANT"),
    ("constraints/foreignkey/test_fk_alter.test", "sdb",
     "serened renames a table that a foreign key references, as PostgreSQL does"),
    ("constraints/foreignkey/test_fk_create_type.test", "sdb",
     "serened refuses a foreign key between two aliases of INTEGER (serenedb/serenedb#2210)"),
    ("constraints/foreignkey/test_fk_self_referencing.test", "sdb",
     "serened lets a row reference itself and drops a foreign key with its column, as PostgreSQL does"),
    ("constraints/foreignkey/test_fk_temporary.test", "sdb",
     "serened renames a column that a foreign key references, as PostgreSQL does"),
    ("constraints/foreignkey/test_foreignkey.test", "pg",
     "serened renames a column that a foreign key references, as PostgreSQL does"),
    ("constraints/primarykey/test_pk_concurrency_conflicts.test", "sdb",
     "of two transactions that update a row, the first to commit wins in serened, where DuckDB reports a conflict"),
    ("create/create_as_partition_sorted_options.test", "sdb",
     "serened accepts `PARTITIONED BY` and `SORTED BY` and ignores them (serenedb/serenedb#3581)"),
    ("create/create_table_extra_options.test", "sdb",
     "serened accepts `PARTITIONED BY` and `SORTED BY` and ignores them (serenedb/serenedb#3581)"),
    ("pivot/pivot_bigquery.test", "sdb", "serened folds an unquoted name to lower case, as PostgreSQL does"),
    ("pivot/pivot_databricks.test", "sdb",
     "serened's `CREATE OR REPLACE VIEW` can't rename a view's columns, as PostgreSQL's can't"),
    ("pivot/test_unpivot.test", "sdb", "serened folds an unquoted name to lower case, as PostgreSQL does"),
    ("sample/system_sample_rows_across_files.test", "sdb",
     "serened's `SYSTEM` sample of skewed files returns all the rows asked for, where DuckDB's returns one"),
    ("timezone/test_icu_calendar_systems.test", "sdb",
     "serened's text drops the seconds of a local mean time offset (serenedb/serenedb#1965)"),
    ("timezone/timestamptz_text_zones.test", "sdb",
     "serened's text drops the seconds of a local mean time offset (serenedb/serenedb#1965)"),
    ("timezone/test_icu_datetime_sweep.test", "sdb",
     "serened's AT TIME ZONE reads 17 three-letter names as PostgreSQL's fixed-offset abbreviations, where "
     "DuckDB's ICU reads them as zones"),
    ("timezone/test_icu_timezone_properties.test", "sdb",
     "serened's AT TIME ZONE reads 17 three-letter names as PostgreSQL's fixed-offset abbreviations, where "
     "DuckDB's ICU reads them as zones"),
    ("sample/*", "duck", "DuckDB's sampling"),
    ("join/pushdown/pushdown_generated_columns.test", "sdb",
     "serened lists a USING column first in `SELECT *`, as PostgreSQL does"),
    ("cte/materialized/materialized_cte_limit_early_batch.test", "sdb",
     "DuckDB 2.0.1 returns rows of a later batch"),
    ("cte/test_issue_5673.test", "sdb", "serened's default schema is `public`, as PostgreSQL's is"),
    ("cte/using_key_aggregate_qualification.test", "sdb",
     "serened's functions are in `pg_catalog`, as PostgreSQL's are, and it has no catalog `system`"),
    ("pivot/*", "duck", "PIVOT"),
    ("merge/trigger_merge_into.test", "sdb",
     "serened's statement trigger reads its table as it was before the statement (serenedb/serenedb#2196)"),
    ("subquery/scalar/test_correlated_side_effects.test", "sdb",
     "serened runs a correlated subquery once per outer row, where PostgreSQL runs this one once"),
    ("outofcore/*", "duck", "DuckDB's external operators"),
    ("cast/cast_error_location.test", "sdb",
     "serened sends an error's position apart from its message and reads `'\\x'` as an empty bytea, as PostgreSQL does"),
    ("cast/string_to_list_roundtrip.test", "sdb",
     "serened's `COPY` writes a list in PostgreSQL's array format, and a CSV header only when asked, as PostgreSQL's does"),
    ("cast/test_float_to_varchar_shortest.test", "sdb",
     "serened prints doubles as PostgreSQL does, and its `/` between two integers truncates"),
    ("cast/timestamp_casts.test", "sdb", "serened casts an infinite TIMESTAMPTZ to a NULL TIMETZ, as PostgreSQL does"),
    ("update/test_update_delete_same_tuple.test", "sdb",
     "of two transactions that change the same rows, the first to commit wins in serened, where DuckDB reports a conflict"),
    ("update/test_update_same_value.test", "sdb",
     "of two transactions that change the same rows, the first to commit wins in serened, where DuckDB reports a conflict"),
    ("update/update_from_multi_match.test", "sdb", "serened's `UPDATE ... FROM` updates each row once, as PostgreSQL's does"),
    ("fuzzer/afl/decimal_string_roundtrip.test", "sdb",
     "serened's VARCHAR is text, so a cast to VARCHAR names its column text"),
    ("fuzzer/afl/grouping_empty_table.test", "sdb",
     "serened names a `GROUPING()` column `?column?` (serenedb/serenedb#3677)"),
    ("fuzzer/duckfuzz/enum_const_cast.test", "sdb",
     "serened's `shobj_description` takes an oid and a catalog name, as PostgreSQL's does"),
    ("fuzzer/pedro/alter_dependencies.test", "sdb",
     "serened's `ALTER TABLE` changes a column that no index covers, where DuckDB refuses to alter a table with an index"),
    ("fuzzer/pedro/art_concatenate_prefix.test", "sdb", "serened's index expression must read a column of the table"),
    ("fuzzer/pedro/blob_wrong_optimization.test", "sdb",
     "serened's `CREATE OR REPLACE VIEW` can't drop a view's columns, as PostgreSQL's can't"),
    ("fuzzer/pedro/currval_sequence_dependency.test", "sdb",
     "serened's `DROP SEQUENCE ... CASCADE` drops the CHECK constraint that uses the sequence and keeps the table, "
     "as PostgreSQL's does"),
    ("fuzzer/pedro/rename_column_assertion.test", "sdb",
     "serened's `ALTER TABLE` drops NOT NULL of an indexed column, as PostgreSQL's does"),
    ("fuzzer/pedro/subquery_assertion_error.test", "sdb",
     "serened names a scalar `VALUES` subquery `?column?`, where PostgreSQL names it `column1` "
     "(serenedb/serenedb#3697)"),
    ("fuzzer/pedro/view_not_rebound_error_no_view_dependencies.test", "sdb",
     "serened keeps a view's dependency on its table, as PostgreSQL does"),
    ("fuzzer/sqlsmith/current_schemas_null.test", "sdb", "serened's search path lists `public`, as PostgreSQL's does"),
    ("aoc24/*", "duck", "DuckDB's benchmark queries"),
    ("prepared/prepared_null_binding.test", "sdb",
     "serened's `/` between two integers truncates, as PostgreSQL's does"),
    ("prepared/prepared_stale_statistics.test", "sdb",
     "DuckDB 2.0.1 reuses stale statistics in a prepared plan, and serened answers with the current data"),
    ("prepared/prepare_catalog_table_functions.test", "sdb",
     "serened has no table-sampling function and no `pragma_table_info`"),
    ("issues/general/test_4612.test", "sdb",
     "serened reads a BYTEA string as PostgreSQL does, with one `\\x` before all its hex digits"),
    ("issues/monetdb/analytics12.test", "sdb",
     "serened names a `GROUPING()` column `?column?` (serenedb/serenedb#3677)"),
    ("issues/monetdb/analytics13.test_slow", "sdb",
     "serened names a `GROUPING()` column `?column?` (serenedb/serenedb#3677), and its avg returns double precision "
     "(serenedb/serenedb#1435)"),
    ("issues/monetdb/test_round_bug.test", "sdb",
     "serened's round keeps the value's scale where PostgreSQL pads it (serenedb/serenedb#3694)"),
    ("issues/rigger/test_507.test", "sdb", "serened creates a table without columns, as PostgreSQL does"),
    ("types/test_qualified_type_cast.test", "sdb",
     "serened's types are in `pg_catalog`, as PostgreSQL's are, and it has no schema `main`"),
    ("types/test_quotes.test", "sdb",
     "serened's information_schema gives a column's type as PostgreSQL clients know it, and serened folds an unquoted "
     "type name to lower case, as PostgreSQL does"),
    ("types/time/time_cast_trailing_text.test", "sdb",
     "serened's TIME and TIMESTAMP casts take a word after the time only when it names a time zone, where DuckDB 2.0.1 "
     "rejects some zone names there and takes other words"),
    ("types/time/time_cast_trailing_text_icu.test", "sdb",
     "serened's casts take a word after the time only when it names a time zone, as DuckDB's test expects, where "
     "DuckDB 2.0.1 rejects some zone names there and takes other words"),
    ("types/timestamp/test_infinite_time.test", "sdb",
     "serened's QUANTILE_CONT of timestamps gives what DuckDB's test expects, where DuckDB 2.0.1 gives one microsecond "
     "more"),
    ("types/timestamp/timestamp_precision.test", "sdb",
     "serened rounds a TIMESTAMP(9) to microseconds for EXTRACT, as DuckDB's test expects, where DuckDB 2.0.1 cuts the "
     "nanoseconds off"),
    ("issues/rigger/test_521.test", "sdb",
     "serened's round keeps the value's scale where PostgreSQL pads it (serenedb/serenedb#3694)"),
    ("types/enum/test_3641.test", "sdb",
     "serened converts a text compared with an enum to the enum type, so a text that isn't one of its values compares "
     "as NULL"),
    ("types/enum/test_6356.test", "sdb",
     "serened gives COALESCE of a text and an enum the enum's type (serenedb/serenedb#3761), and its IN "
     "fails on a text that isn't one of the enum's values (serenedb/serenedb#3746)"),
    ("types/enum/test_alter_enum.test", "sdb",
     "serened's typeof names an enum by its type, and a column keeps its enum type from being dropped, as in PostgreSQL"),
    ("types/enum/test_enum_case.test", "sdb", "serened's typeof names an enum by its type, as pg_typeof does in PostgreSQL"),
    ("types/enum/test_enum_comparisons.test", "sdb",
     "serened compares and combines two enum types through the first one's type (serenedb/serenedb#3761)"),
    ("types/enum/test_enum_table.test", "sdb",
     "serened compares an enum with a text in the enum's order, as PostgreSQL does"),
    ("types/enum/test_enum_temp_tbl.test", "sdb", "serened refuses to drop a type that a column uses, as PostgreSQL does"),
    ("types/enum/test_enums_and_built_in_types.test", "sdb",
     "serened creates a type named integer in schema public, as PostgreSQL does"),
    ("types/variant/variant_json_scalars.test", "sdb",
     "serened writes the TIMESTAMPTZ and DECIMAL values of a VARIANT to JSON as to_json does, as DuckDB's test expects"),
    ("issues/rigger/test_567.test", "sdb",
     "serened's reverse keeps each grapheme cluster whole, as DuckDB's does, where PostgreSQL reverses code points"),
    ("issues/rigger/test_609.test", "sdb", "serened's rowid is the row's position in its storage segment"),
    ("types/bit/test_bit_functions.test", "sdb",
     "serened reads '' as an empty BIT, as DuckDB's test expects, where DuckDB 2.0.1 reads it as the bit 0"),
    ("types/bit/test_hex_to_bit.test", "sdb",
     "serened ignores the length of a BIT, as DuckDB does, where PostgreSQL's BIT holds one bit "
     "(serenedb/serenedb#1434)"),
    ("types/blob/test_blob.test", "sdb",
     "serened reads a BYTEA string as PostgreSQL does, with one `\\x` before all its hex digits"),
    ("types/blob/test_blob_cast.test", "sdb",
     "serened reads a BYTEA string and writes a BYTEA as text as PostgreSQL does, in its hex format"),
    ("types/blob/test_blob_function.test", "sdb", "serened writes a BYTEA as text in PostgreSQL's hex format"),
    ("types/blob/test_blob_invalid_utf8.test", "sdb",
     "serened reads a BYTEA string as PostgreSQL does, with one `\\x` before all its hex digits"),
    ("types/blob/test_blob_try_cast.test", "sdb",
     "serened reads a BYTEA string without a leading `\\x` in PostgreSQL's escape format"),
    ("types/decimal/decimal_arithmetic.test", "sdb", "serened's DECIMAL without a width is DECIMAL(38,10)"),
    ("types/decimal/decimal_exponent.test", "sdb", "serened's DECIMAL without a width is DECIMAL(38,10)"),
    ("types/decimal/decimal_text_scales.test", "sdb",
     "serened's VARCHAR is text, so a cast to VARCHAR names its column text"),
    ("types/decimal/test_decimal.test", "pg", "serened's DECIMAL without a width is DECIMAL(38,10)"),
    ("types/decimal/test_decimal_ops.test", "sdb", "serened's DECIMAL without a width is DECIMAL(38,10)"),
    ("types/decimal/test_empty_dec.test", "sdb", "serened's DECIMAL without a width is DECIMAL(38,10)"),
    ("types/decimal/test_empty_decimal.test", "sdb", "serened's DECIMAL without a width is DECIMAL(38,10)"),
    ("types/numeric/combinations/usmallint_combinations.test", "sdb",
     "serened's DECIMAL without a width is DECIMAL(38,10)"),
    ("types/numeric/combinations/utinyint_combinations.test", "sdb",
     "serened's DECIMAL without a width is DECIMAL(38,10)"),
    ("types/numeric/test_empty_numeric.test", "sdb", "serened's DECIMAL without a width is DECIMAL(38,10)"),
    ("issues/rigger/test_625.test", "sdb",
     "serened drops a column beside a UNIQUE constraint on another column, as PostgreSQL does"),
    ("issues/rigger/zonemap_column_out_of_range.test", "sdb",
     "serened's rowid holds the row's storage segment in its upper 32 bits"),
    ("types/struct/struct_case_insensitivity.test", "sdb",
     "serened matches a quoted name only in its own case, as PostgreSQL does"),
    ("*", "pg duck", "SQL semantics: PostgreSQL first, then DuckDB"),
]
KEEP_SETTINGS_AREAS = ("settings/*", "pragma/*")
TEST_CONFIGS = re.compile(
    r"^\s*(?:PRAGMA|SET|RESET)\s+(?:GLOBAL\s+|SESSION\s+)?(external_threads|verify_parallelism|verify_external|verify_serializer|verify_fetch_row|enable_verification|"
    r"disable_verification|disable_verify_external|disable_verify_serializer|disable_verify_parallelism|"
    r"debug_verify_statement|debug_verify_serializer|debug_force_fetch_row|"
    r"debug_force_no_cross_product|debug_verification_mode|debug_checkpoint_abort|debug_checkpoint_sleep_ms|"
    r"debug_skip_checkpoint_on_commit|force_compression|force_bitpacking_mode|disable_checkpoint_on_shutdown|"
    r"enable_checkpoint_on_shutdown|wal_autocheckpoint|checkpoint_threshold|storage_compatibility_version|"
    r"enable_view_dependencies|enable_macro_dependencies|"
    r"variant_minimum_shredding_size|(?:debug_)?force_variant_shredding|(?:debug_)?force_update_to_del_and_insert|"
    r"(?:__|debug_)?delta_only_variant_encoding_enabled|(?:debug_)?enable_caching_operators|"
    r"(?:debug_)?force_mbedtls_unsafe|debug_verify_vector|debug_window_mode|debug_asof_iejoin|"
    r"debug_disable_optimizer|debug_verify_column_bindings|debug_verification_projection|debug_verify_stats|"
    r"debug_physical_table_scan_execution_strategy|debug_verify_progress(?:_ignore)?|debug_order_verification|"
    r"debug_verify_aggregate_state_export|immediate_transaction_mode|"
    r"(?:default|current)_transaction_invalidation_policy)\b[^;]*;?\s*$",
    re.I | re.S)
FAULT_POINTS = {"debug_force_external": "force_external", "debug_force_commit_failure": "catalog_append_fails"}
FAULT_SETTING = re.compile(
    rf"^(\s*)(?:RESET|SET|PRAGMA)\s+(?:(?:GLOBAL|SESSION|LOCAL)\s+)?({'|'.join(FAULT_POINTS)})\b"
    r"(?:\s*(?:=|\bTO\b)\s*'?(?:(true|on|1)|false|off|0)\b'?)?(?=\s*;?\s*$)", re.I)
PRAGMA_ASSIGNMENT = re.compile(r"^(\s*)PRAGMA(?=\s+[\w.\"]+\s*=)", re.I | re.M)
SERENED_DUCKDB = ROOT / "iresearch"
DUCKDB_CORE = None
CORE_DATA = ROOT / "tests" / "resources" / "duckdb"
SETTING = re.compile(r"^\s*(?:SET|RESET|PRAGMA)\s+(?:(GLOBAL|SESSION|LOCAL)\s+)?\"?(\w+)", re.I)
SESSION_STATE = re.compile(r"^\s*(SET|RESET)\s+(?:(?:GLOBAL|SESSION)\s+)?(VARIABLE\s+)?\"?(\w+)", re.I)
EXTENSION_STATEMENT = re.compile(r"^\s*(?:EXPLAIN\s*(?:\([^)]*\))?\s*(?:ANALY[SZ]E\s+)?)?"
                                 r"(LOAD|INSTALL|FORCE\s+INSTALL|UPDATE\s+EXTENSIONS)\b", re.I)
EXTENSION_SETTINGS = frozenset((
    "allow_community_extensions", "allow_extension_repositories", "allow_extensions_metadata_mismatch",
    "allow_unsigned_extensions", "autoinstall_extension_repository", "autoinstall_known_extensions",
    "autoload_known_extensions", "custom_extension_repository", "extension_directories", "extension_directory",
    "extension_repository_directory"))
TABLE_SETTINGS = frozenset((
    "auto_checkpoint_skip_wal_threshold", "checkpoint_threshold", "debug_checkpoint_scan_sleep_ms",
    "debug_checkpoint_sleep_ms", "debug_force_bitpacking_mode", "debug_force_commit_revert_failure",
    "debug_force_fetch_row", "debug_force_wal_fsync_failure", "debug_skip_checkpoint_on_commit", "debug_verify_blocks",
    "debug_wal_fsync_sleep_ms", "enable_fsst_vectors", "enable_optimistic_write", "force_column_metadata_reuse",
    "force_dict_fsst_mode", "geometry_minimum_shredding_size", "index_scan_max_count", "index_scan_percentage",
    "initial_column_segment_size", "max_vacuum_tasks", "vacuum_rebuild_indexes", "write_buffer_row_group_count",
    "write_buffer_row_group_memory_limit", "zstd_min_string_length"))
TABLE_FUNCTIONS = re.compile(r"\b((?:duckdb|sdb)_dependencies|(?:duckdb|sdb)_table_sample|pragma_metadata_info)\b|"
                             r"\b(index_key|seq_scan)\s*\(|^\s*PRAGMA\s+(metadata_info)\b",
                             re.I | re.M)
EXTENSION_FUNCTIONS = re.compile(r"\b(duckdb_extensions|duckdb_extension_repositories|pragma_extension_versions)\s*\(|"
                                 r"^\s*PRAGMA\s+(extension_versions)\b", re.I | re.M)
EXTENSION_OPTION = re.compile(r"\bAddExtensionOption\(\s*\"(\w+)\"")
DUCKDB_FILE = re.compile(
    r"\bread_duckdb\s*\(|\bduckdb_scan\s*\(|"
    r"\bATTACH\b(?!\s+(?:OR\s+REPLACE\s+)?(?:DATABASE\s+)?(?:IF\s+NOT\s+EXISTS\s+)?'[^']*'[^;]*\bTYPE\s+(?!'?DUCKDB\b))"
    r"(?=\s+(?:DATABASE\s+|OR\s+|IF\s+|'|\"|\$|:|\w))",
    re.I)
NAME = r"(?:\"(?:[^\"]|\"\")+\"|[\w${}]+)"
ATTACH_STATEMENT = re.compile(
    r"^\s*ATTACH\s+(?:DATABASE\s+)?(?P<replace>OR\s+REPLACE\s+)?(?:DATABASE\s+)?(?P<exists>IF\s+NOT\s+EXISTS\s+)?"
    rf"'(?P<path>[^']*)'\s*(?:AS\s+(?P<alias>{NAME}))?\s*(?:\((?P<options>[^()]*)\))?\s*;?\s*$", re.I | re.S)
DETACH_STATEMENT = re.compile(
    rf"^\s*DETACH\s+(?:DATABASE\s+)?(?P<exists>IF\s+EXISTS\s+)?(?P<alias>{NAME})\s*;?\s*$", re.I | re.S)
NAME_PATH = re.compile(rf"(?<![\w$.\"}}]){NAME}(?:\.{NAME})+")
LITERAL = re.compile(r"(\"(?:[^\"]|\"\")*\")|'(?:[^']|'')*'|--[^\n]*|/\*.*?\*/|(\$\w*\$).*?\2", re.S)
CREATE_SCHEMA = re.compile(
    rf"\bCREATE\s+(?:OR\s+REPLACE\s+)?SCHEMA\s+(?:IF\s+NOT\s+EXISTS\s+)?({NAME}(?:\.{NAME})*)", re.I)
SCHEMA_PLACE = re.compile(r"\b(?:SCHEMA\s+(?:IF\s+(?:NOT\s+)?EXISTS\s+)?|USE\s+|TABLES\s+(?:FROM|IN)\s+)$", re.I)
TABLE_PLACE = re.compile(r"\b(?:TABLE|VIEW|FROM|JOIN|INTO|UPDATE)\s+(?:IF\s+(?:NOT\s+)?EXISTS\s+)?$", re.I)
WHOLE_ROW = re.compile(r"\bSELECT\s+(?:DISTINCT\s+)?$", re.I)
NAME_IN_TEXT = re.compile(
    r"(\b(?:nextval|currval|setval|query_table|pragma_storage_info)\s*\(\s*')([^']*)'", re.I)
TEMPORARY_NAME = re.compile(r"(?<![\w$.\"])temp\.(?:main\.)?(?=[\w\"])", re.I)
USE_SCHEMA = re.compile(rf"^(\s*)USE\s+({NAME})(\s*;?\s*)$", re.I)
SYSTEM_SCHEMAS = frozenset(("information_schema", "main", "pg_catalog", "pg_temp", "public"))
SET_VARIABLE = re.compile(r"^\s*SET\s+VARIABLE\s+(\w+)\s*=\s*('(?:[^']|'')*')\s*;?\s*$", re.I)
GET_VARIABLE = re.compile(r"\bgetvariable\(\s*'(\w+)'\s*\)", re.I)
DATABASE_OPTIONS = {"block_size": "BLOCK_SIZE", "row_group_size": "ROW_GROUP_SIZE"}
CREATE_INDEX = re.compile(r"\bCREATE\s+(?:UNIQUE\s+)?INDEX\b", re.I)
ART_INDEX = re.compile(r"(\bCREATE\s+(?:UNIQUE\s+)?INDEX\b[^;]*?)\s+USING\s+ART\b", re.I | re.S)
SYSTEM_FUNCTIONS = re.compile(
    r"\b(truncate_|parse_)?duckdb_(available_metrics|catalog_sets|columns|constraints|"
    r"coordinate_systems|databases|deferred_catalog|dependencies|encode_key|eviction_queues|external_file_cache|"
    r"format_sql|functions|indexes|keywords|log_contexts|log_message|"
    r"logs_parsed|logs|md_to_ansi|memory|optimizers|prepared_statements|profiling_settings|schemas|"
    r"secret_type_parameters|secret_types|secrets|sequences|settings|stack_trace|table_sample|tables|"
    r"temporary_files|triggers|types|variables|views)\b")
EXTENSION_OPTIMIZERS = re.compile(r"(disabled_optimizers\s*=?\s*)'extension'", re.I)
STORAGE_MARKERS = re.compile(
    r"\b(?:pragma_)?(?:storage_info|database_size|(?:duckdb|sdb)_(?:blocks|segments|memory|temporary_files)|"
    r"force_checkpoint|"
    r"checkpoint_threshold|wal_autocheckpoint|checkpoint_on_shutdown|debug_checkpoint\w*|"
    r"storage_compatibility_version|force_compression|block_size|estimated_size|ColumnDataCheckpointer)\b|\.wal\b|"
    r"\bFORCE\s+CHECKPOINT\b", re.I)

LINKED_EXTENSIONS = {
    "core_functions", "parquet", "tpch", "tpcds", "json", "httpfs", "avro", "iceberg",
    "postgres_scanner", "autocomplete", "icu", "inet", "azure", "spatial", "markdown",
    "clickhouse_scanner", "arrow",
}
CI_SKIPS = ROOT / "scripts" / "duckdb_ci_skips.json"
CI_FIXTURES = (
    ("S3_", "s3"), ("DUCKDB_S3_", "s3"), ("AWS_", "s3"), ("POSTGRES_TEST_DATABASE_AVAILABLE", "postgres"),
    ("FIXTURE_SERVER_AVAILABLE", "iceberg"), ("DUCKDB_ICEBERG_HAVE_GENERATED_DATA", "iceberg"),
    ("VENDED_CREDENTIAL_REFRESH_PROXY", "iceberg"), ("AZURE_STORAGE_CONNECTION_STRING", "azurite"),
    ("AZ_", "azurite"), ("HTTP_PROXY_", "proxies"), ("PYTHON_HTTP_SERVER_", "http"),
    ("TEST_PERSISTENT_SECRETS_AVAILABLE", "secrets"),
)
CI_ENV = {
    "s3": {"S3_TEST_SERVER_AVAILABLE": "1", "AWS_DEFAULT_REGION": "eu-west-1",
           "AWS_ACCESS_KEY_ID": "${MINIO_ACCESS_KEY}", "AWS_SECRET_ACCESS_KEY": "${MINIO_SECRET_KEY}",
           "DUCKDB_S3_ENDPOINT": "${MINIO_HOST}:${MINIO_PORT}", "DUCKDB_S3_USE_SSL": "false",
           "S3_ATTACH_DB": "s3://test-bucket/presigned/attach.db",
           **{v: "${" + v + "}" for v in ("S3_SMALL_CSV_PRESIGNED_URL", "S3_SMALL_PARQUET_PRESIGNED_URL",
                                          "S3_LARGE_PARQUET_PRESIGNED_URL", "S3_ATTACH_DB_PRESIGNED_URL")}},
    "postgres": {"POSTGRES_TEST_DATABASE_AVAILABLE": "1", "HAS_POSTGIS": "1", "SANITIZER_BUILD": "1"},
    "azurite": {"AZURE_STORAGE_CONNECTION_STRING": "${AZURITE_CONNECTION_STRING}",
                "AZURE_STORAGE_ACCOUNT": "devstoreaccount1", "AZ_STORAGE_ACCOUNT": "devstoreaccount1",
                "AZ_DATA_DIR": "testing-private", "AZ_TEMP_DIR": "writes/${__DATABASE__}"},
    "proxies": {"HTTP_PROXY_RUNNING": "1", "HTTP_PROXY_PUBLIC": "${HTTP_PROXY_PUBLIC}",
                "HTTP_PROXY_PRIVATE": "${HTTP_PROXY_PRIVATE}", "HTTP_PROXY_PRIVATE_USERNAME": "john",
                "HTTP_PROXY_PRIVATE_PASSWORD": "doe"},
    "http": {"PYTHON_HTTP_SERVER_DIR": "${PYTHON_HTTP_SERVER_DIR}",
             "PYTHON_HTTP_SERVER_URL": "${PYTHON_HTTP_SERVER_URL}"},
    "iceberg": {"FIXTURE_SERVER_AVAILABLE": "1", "DUCKDB_ICEBERG_HAVE_GENERATED_DATA": "1",
                "ICEBERG_HTTP_PROXY": "${ICEBERG_HTTP_PROXY}",
                "VENDED_CREDENTIAL_REFRESH_PROXY": "${VENDED_CREDENTIAL_REFRESH_PROXY}"},
    "secrets": {"TEST_PERSISTENT_SECRETS_AVAILABLE": "true"},
}
CI_NEEDS = {"DUCKDB_ICEBERG_HAVE_GENERATED_DATA": "iceberg-spark", "VENDED_CREDENTIAL_REFRESH_PROXY": "mitmproxy",
            "ICEBERG_HTTP_PROXY": "mitmproxy", "TEST_PERSISTENT_SECRETS_AVAILABLE": None}
SERVICE_SUFFIXES = {"s3": "_s3", "postgres": "_pgscan", "azurite": "_azure", "iceberg": "_iceberg"}
SERVICE_NAMES = ("_s3", "_azure", "_iceberg", "_ollama", "_kev", "_pgscan", "_pgscan_tls", "_chscan")
ICEBERG_SETUP = "local/catalog_test_config_setup/"
ICEBERG_CUSTOM = ("local/catalog_custom_setup/", "local/partitioning/foldable_expression_filter.test",
                  "local/partitioning/in_filter.test")
ICEBERG_ALIAS = "my_datalake"
PG_TEMPLATES = {"postgresscanner": "postgresscanner", "postgres": "postgis"}
PG_TEMPLATE_INFO = re.compile(r"'(?:postgres:)?[^']*\bdbname=(?:postgresscanner|postgres)\b[^']*'|"
                              r"postgres(?:ql)?://postgres(?::postgres)?@(?:localhost|127\.0\.0\.1)(?::5432)?/"
                              r"(?:postgresscanner|postgres)\b")
NAME_ARGUMENTS = re.compile(
    r"(?<![\w$.])(?:glob|enable_logging|postgres_query|postgres_execute|"
    r"(?:set_|remove_)?iceberg_(?:column_stats|load_table_response|metadata|"
    r"partition_stats|rewrite_data_files|rollback_to_snapshot|scan|scan_plan|scan_tasks|schema_properties|snapshots|"
    r"table_properties|view_metadata))\s*\(", re.I)
NAME_PART = r'(?:"[^"]*"|(?:\$\{\w+\}|[A-Za-z_])(?:\$\{\w+\}|[\w$])*)'
NAME_ARGUMENT = re.compile(rf"(\s*(?:\w+\s*:?=\s*)?)({NAME_PART}(?:\s*\.\s*{NAME_PART})*)(\s*)")
S3_BUCKETS = re.compile(r"(\bs3a?://test-bucket(?:-2|-public)?/)(?!presigned/)")
READ_FILE = re.compile(r"\b(?:read_(?:csv|csv_auto|parquet|json|json_auto|json_objects|json_objects_auto|ndjson|"
                       r"ndjson_auto|ndjson_objects|arrow|text|blob|avro|markdown)|parquet_scan|sniff_csv)\s*\(|"
                       r"\bFROM\s+'[^']+'|^\s*COPY\s+[^\s(]+\s+FROM\s+'", re.I | re.M)
COPY_TO_FILE = re.compile(r"^\s*COPY\b(?:\s*\(.*\)|\s+[^\s(]+)\s+TO\s+'([^']+)'", re.I | re.S)
COPY_WRITES = re.compile(r"\bCOPY\b(?:\s*\(.*?\)|\s+[^\s(]+)\s+TO\s+'", re.I | re.S)
LIMIT_OFFSET = re.compile(r"\b(?:LIMIT|OFFSET)\b", re.I)
SNIFF_CSV = re.compile(r"\bsniff_csv\s*\(", re.I)
CTE = re.compile(r"(?:^|\()\s*WITH\b", re.I | re.M)
KEEP_ORDER = "SET SESSION preserve_insertion_order = true;"
S3_SETTINGS = (("s3_endpoint", "'${MINIO_HOST}:${MINIO_PORT}'"), ("s3_use_ssl", "false"),
               ("s3_url_style", "'path'"), ("s3_region", "'eu-west-1'"),
               ("s3_access_key_id", "'${MINIO_ACCESS_KEY}'"), ("s3_secret_access_key", "'${MINIO_SECRET_KEY}'"))
FOREIGN_ATTACH = re.compile(r"^\s*ATTACH\b[^;]*\bTYPE\s+'?(?!DUCKDB\b)\w+", re.I | re.S)
POSTGRES_ATTACH = re.compile(rf"^\s*ATTACH\b[^;]*\bAS\s+({NAME})\s*\(([^()]*\bTYPE\s+'?POSTGRES\b[^()]*)\)", re.I | re.S)
SCHEMA_OPTION = re.compile(rf"\bSCHEMA\s+'?({NAME})", re.I)
SESSION_SECRET = re.compile(rf"^\s*CREATE\s+(?:OR\s+REPLACE\s+)?(?:TEMPORARY\s+)?SECRET\s*(?:IF\s+NOT\s+EXISTS\s+)?({NAME})?", re.I)
PERSISTENT_SECRET = re.compile(r"^\s*CREATE\s+(?:OR\s+REPLACE\s+)?PERSISTENT\s+SECRET\b", re.I)
DROP_SECRET = re.compile(rf"^\s*DROP\s+(?:TEMPORARY\s+)?SECRET\s+(?:IF\s+EXISTS\s+)?({NAME})", re.I)
LOGGING_CONTROL = re.compile(r"\b(?:enable_logging|disable_logging|truncate_\w+_logs)\s*\(", re.I)
ENABLE_LOGGING = re.compile(r"\benable_logging\s*\(([^()]*)\)", re.I)
LOG_READS = re.compile(r"\bduckdb_(?:logs|logs_parsed|log_contexts)\b", re.I)
CATALOG_LISTING = re.compile(r"\b(?:(?:duckdb|sdb)_(?:tables|columns|views|indexes|constraints|schemas|databases|"
                             r"sequences|types|functions|dependencies|triggers|approx_database_count)\b|"
                             r"sql_auto_complete\s*\(|"
                             r"pg_(?:database|tablespace|authid|roles|user|shadow|group|auth_members|db_role_setting|"
                             r"shdepend|shdescription|shseclabel|stat_database|replication_origin|subscription)\b)",
                             re.I)
LISTING = "lists every database's catalog"
PATH_CONTEXT = re.compile(r"LINE \d+: .*<slt:ignore>")
RELAXED_ERROR = "# DUCKDB_ERROR: "
ISSUE_SKIP = re.compile(r"mode skip https://\S+\n")
CONNECTION_LOST = re.compile(r"connection closed|server closed the connection|connection refused|terminating connection|"
                             r"broken pipe|timed out|canceling statement due to", re.I)
FLOAT_NOISE_ULPS = 1024
STACK_TRACE = re.compile(r"^(Stack Trace:\n\n)(?:[^\n]+\n)+", re.M)
VECTOR_SIZE = 2048
BLOCK_SIZE = 262144
REQUIRE_ALWAYS = {
    "notmusl", "notmingw", "notwindows", "linux", "64bit", "longdouble", "skip_reload",
    "noforcestorage", "no_force_storage", "nothreadsan", "strinline", "no_alternative_verify",
    "no_latest_storage", "no_vector_verification", "ram", "disk_space",
}
REQUIRE_NEVER = {
    "windows": "runs only on Windows",
    "mingw": "runs only on MinGW",
    "vacuum_rebuild_indexes": "runs only with DuckDB's vacuum_rebuild_indexes test setting",
    "allow_unsigned_extensions": "tests DuckDB's loading of unsigned extensions",
    "debug_fs": "needs DuckDB's debug file system",
}
FOREACH_GROUPS = {
    "<signed>": ["tinyint", "smallint", "integer", "bigint", "hugeint"],
    "<unsigned>": ["utinyint", "usmallint", "uinteger", "ubigint", "uhugeint"],
    "<compression>": ["none", "uncompressed", "rle", "bitpacking", "dictionary", "fsst", "dict_fsst",
                      "alp", "alprd"],
}
FOREACH_GROUPS["<integral>"] = FOREACH_GROUPS["<signed>"] + FOREACH_GROUPS["<unsigned>"]
FOREACH_GROUPS["<numeric>"] = FOREACH_GROUPS["<integral>"] + ["float", "double"]
FOREACH_GROUPS["<alltypes>"] = FOREACH_GROUPS["<numeric>"] + ["bool", "interval", "varchar"]
FOREACH_GROUPS["<all_types_columns>"] = [
    "bool", "tinyint", "smallint", "int", "bigint", "hugeint", "uhugeint", "utinyint", "usmallint",
    "uint", "ubigint", "date", "time", "timestamp", "timestamp_s", "timestamp_ms", "timestamp_ns",
    "time_tz", "timestamp_tz", "float", "double", "dec_4_1", "dec_9_4", "dec_18_6", "dec38_10", "uuid",
    "interval", "varchar", "blob", "bit", "small_enum", "medium_enum", "large_enum", "int_array",
    "double_array", "date_array", "timestamp_array", "timestamptz_array", "varchar_array",
    "nested_int_array", "struct", "struct_of_arrays", "array_of_structs", "map", "union",
    "fixed_int_array", "fixed_varchar_array", "fixed_nested_int_array", "fixed_nested_varchar_array",
    "fixed_struct_array", "struct_of_fixed_array", "fixed_array_of_int_list", "list_of_fixed_int_array",
]
SORT_MODES = {"nosort": "nosort", "none": "nosort", "rowsort": "rowsort", "sort": "rowsort",
              "valuesort": "valuesort"}
SLEEP_UNITS = {"second": "s", "seconds": "s", "sec": "s", "millisecond": "ms", "milliseconds": "ms",
               "milli": "ms", "microsecond": "us", "microseconds": "us", "micro": "us",
               "nanosecond": "ns", "nanoseconds": "ns", "nano": "ns"}
HASH_RESULT = re.compile(r"^(\d+) values hashing to [0-9a-z]{32}$")
ERROR_KIND = re.compile(r"^(?:[A-Z][A-Za-z]*(?: [A-Za-z]+)*? )?Error(?::\s*|$)")
REGEX_KIND = re.compile(r"^(?:\.\*)?(?:[A-Z][A-Za-z]*(?: [A-Za-z]+)*? )?Error(?::|\\:)?(?:\s|\\s)*")
SQLSTATE_FORM = re.compile(r"^\([0-9A-Z]{5}\)$")
REGEX_META = set("\\.+*?()|[]{}^$")
DML_COUNT = re.compile(r"^\s*(?:INSERT|UPDATE|DELETE|COPY|MERGE)\b", re.I)
EXPLAIN = re.compile(r"^\s*EXPLAIN\b", re.I)
ORDER_BY = re.compile(r"\bORDER\s+BY\b", re.I)
SETUP = re.compile(r"^\s*(?:CREATE|INSERT|UPDATE|DELETE|DROP|ALTER|COPY|SET|RESET|PRAGMA|CALL|BEGIN|COMMIT|"
                   r"ROLLBACK|ABORT|START|LOAD|INSTALL|USE|IMPORT|EXPORT|CHECKPOINT|ANALYZE|VACUUM|"
                   r"TRUNCATE|MERGE|UPSERT|COMMENT|GRANT|REVOKE|DETACH|ATTACH|PREPARE)\b", re.I)
SCENARIO = re.compile(r"^\s*(?:CREATE|DROP)\b", re.I)
DOLLAR_VAR = re.compile(r"\$(?!\{)[A-Za-z_]")
DOLLAR_QUOTE = re.compile(r"\$(?:[A-Za-z_]\w*)?\$")
VARIABLE_REF = re.compile(r"(?<!\$)\$\{[A-Za-z_]\w*(?::-[^}]*)?\}")
STATEMENT_WORD = re.compile(r"[^\W\d][\w$]*")
BLOB_BODY = r"(?:[^'\\]|''|\\x[0-9a-fA-F]{2})*"
BLOB_LITERAL = re.compile(r"(?<![\w'])(?:\b(BLOB|BYTEA)\s+)?'(" + BLOB_BODY + r"\\x[0-9a-fA-F]{2}" + BLOB_BODY +
                          r")'(\s*::\s*(?:BLOB|BYTEA|VARBINARY|BINARY)\b)?", re.I)
DUCKDB_SCAN_PLAN = re.compile(r"<REGEX>:.*(?:Index Scan|Sequential Scan|Row Groups Scanned)")
PREPARED_NAME = re.compile(r"\b(PREPARE|EXECUTE|DEALLOCATE(?:\s+PREPARE)?)(\s+)(s\d+)\b", re.I)
NUMBER = re.compile(r"[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?")
INTEGER = re.compile(r"[+-]?\d+")
INTERVAL = re.compile(r"-?\d+ (?:years?|months?|days?)\b.*|-?\d{2}:\d{2}:\d{2}(?:\.\d+)?")


class ParseError(Exception):
    pass


@dataclass
class Record:
    line: int
    kind: str
    params: list
    conditions: list = field(default_factory=list)
    sql: str = ""
    expected: list = None
    comments: list = field(default_factory=list)
    first: int = 0
    last: int = 0


def parse_duckdb(text):
    lines = text.replace("\r", "").split("\n")
    if lines and lines[-1] == "":
        lines.pop()
    records = []
    comments = []
    i = 0
    n = len(lines)

    def empty_or_comment(k):
        return lines[k] == "" or lines[k].startswith("#")

    while True:
        first = None
        while i < n and empty_or_comment(i):
            if lines[i].startswith("#"):
                first = first or i + 1
                comments.append(lines[i])
            elif comments and comments[-1] != "":
                comments.append("")
            i += 1
        if i >= n:
            break
        first = first or i + 1
        conditions = []
        words = lines[i].split()
        while words and words[0] in CONDITIONS:
            conditions.append((words[0], words[1:]))
            i += 1
            if i >= n or not lines[i].split():
                raise ParseError(f"line {i + 1}: a condition is not followed by a record")
            words = lines[i].split()
        if not words:
            raise ParseError(f"line {i + 1}: empty line")
        kind = words[0]
        if kind not in KINDS:
            raise ParseError(f"line {i + 1}: unknown record {kind!r}")
        record = Record(line=i + 1, kind=kind, params=words[1:], conditions=conditions,
                        comments=list(comments), first=first)
        comments = []
        i += 1
        if kind in ("statement", "query"):
            sql = []
            while i < n and not empty_or_comment(i) and lines[i] != "----":
                sql.append(lines[i])
                i += 1
            record.sql = "\n".join(sql)
            if i < n and lines[i] == "----":
                i += 1
                expected = []
                while i < n and lines[i] != "":
                    expected.append(lines[i])
                    i += 1
                record.expected = expected
            if not record.sql:
                raise ParseError(f"line {record.line}: a {kind} without SQL")
        elif i < n and not empty_or_comment(i):
            raise ParseError(f"line {record.line}: {kind} is not followed by an empty line")
        while i < n and not empty_or_comment(i):
            i += 1
        record.last = i
        records.append(record)
    if comments:
        while comments and comments[-1] == "":
            comments.pop()
        records.append(Record(line=n + 1, kind="eof", params=[], comments=comments, first=first, last=n))
    return records


@dataclass
class Out:
    kind: str
    header: str = ""
    sql: str = ""
    results: list = None
    conditions: list = field(default_factory=list)
    connection: str = None
    comments: list = field(default_factory=list)
    src: int = 0
    block: bool = False
    tags: set = field(default_factory=set)
    meta: dict = field(default_factory=dict)
    span: tuple = None


@dataclass
class Converted:
    rel: str
    area: str = ""
    rule: str = ""
    reason: str = ""
    records: list = field(default_factory=list)
    changes: list = field(default_factory=list)
    drop: str = None
    custom: str = None
    features: set = field(default_factory=set)
    data: set = field(default_factory=set)
    persistent: bool = False
    isolated: bool = False
    databases: bool = False
    isolation: str = None
    services: list = field(default_factory=list)
    missing: list = field(default_factory=list)


def area_rule(rel):
    for pattern, rule, reason in AREAS:
        if fnmatch.fnmatch(rel, pattern):
            return pattern, rule, reason
    raise AssertionError(rel)


def inline_safe(regex):
    return ("  " not in regex and regex == regex.strip() and "\n" not in regex and regex
            and not SQLSTATE_FORM.match(regex) and not re.fullmatch(r"retry \S+ backoff \S+", regex))


def strip_error_kind(message):
    m = ERROR_KIND.match(message)
    return message[m.end():] if m else message


def strip_regex_kind(regex):
    m = REGEX_KIND.match(regex)
    if not m or not m.group(0).rstrip(":\\s ").endswith("Error"):
        return regex
    rest = regex[m.end():]
    return rest if rest.startswith(".*") else ".*" + rest


def need_substitution(text):
    if VARIABLE_REF.search(text):
        return True
    if DOLLAR_VAR.search(text) or DOLLAR_QUOTE.search(text):
        return False
    return None


def blob_from_hex(m):
    if not (m.group(1) or m.group(3)):
        return m.group(0)
    body, data, i = m.group(2), bytearray(), 0
    while i < len(body):
        if body.startswith("\\x", i):
            data.append(int(body[i + 2:i + 4], 16))
            i += 4
        elif body.startswith("''", i):
            data += b"'"
            i += 2
        elif body[i].isascii():
            data += body[i].encode()
            i += 1
        else:
            return m.group(0)
    return f"from_hex('{data.hex().upper()}')" + (m.group(3) or "")


def split_statements(sql):
    parts, start, i, n, depth, previous = [], 0, 0, len(sql), 0, ""
    while i < n:
        c = sql[i]
        quote = c == "$" and DOLLAR_QUOTE.match(sql, i)
        if quote and i and (sql[i - 1].isalnum() or sql[i - 1] == "_"):
            quote = None
        if c in "'\"":
            escapes = c == "'" and previous == "E" and sql[i - 1] in "eE"
            j = i + 1
            while j < n and not (sql[j] == c and sql[j + 1:j + 2] != c):
                j += 2 if (escapes and sql[j] == "\\") or (sql[j] == c) else 1
            i, previous = j + 1, ""
        elif sql.startswith("--", i):
            j = sql.find("\n", i)
            i = n if j < 0 else j
        elif sql.startswith("/*", i):
            j = sql.find("*/", i + 2)
            i = n if j < 0 else j + 2
        elif quote:
            j = sql.find(quote.group(0), quote.end())
            i, previous = n if j < 0 else j + len(quote.group(0)), ""
        elif c.isalpha() or c == "_":
            word = STATEMENT_WORD.match(sql, i)
            w = word.group(0).upper()
            if w == "ATOMIC" and previous == "BEGIN" or depth and w == "CASE":
                depth += 1
            elif depth and w == "END":
                depth -= 1
            i, previous = word.end(), w
        else:
            if c == ";" and not depth:
                parts.append(sql[start:i + 1])
                start = i + 1
            if not c.isspace():
                previous = ""
            i += 1
    parts.append(sql[start:])
    return [p.strip() for p in parts if re.sub(r"--[^\n]*|/\*.*?\*/", "", p, flags=re.S).strip(" \t\r\n;")]


def attach_target(sql):
    m = ATTACH_STATEMENT.match(sql)
    if not m:
        return None
    path, alias = m.group("path"), m.group("alias")
    options, ignored, foreign = [], [], []
    for item in filter(None, (o.strip() for o in (m.group("options") or "").split(","))):
        name, _, value = item.partition(" ")
        name, value = name.lower(), value.strip()
        flag = value.strip("'\"").lower()
        if name == "type":
            if flag != "duckdb":
                return None
        elif name in DATABASE_OPTIONS:
            options.append((name, value))
        elif name == "storage_version":
            ignored.append("DuckDB's STORAGE_VERSION")
        elif name != "read_write" and not (name in ("read_only", "readonly") and flag in ("false", "0")):
            foreign.append(name.upper())
    memory = path == "" or path.startswith(":memory:")
    local = path.startswith("${__TEST_DIR__}/") or not ("/" in path or ":" in path)
    alias = alias or (None if memory else Path(path).stem)
    return {"path": path, "alias": alias, "file": not memory, "options": options, "ignored": ignored,
            "exists": bool(m.group("exists")), "replace": bool(m.group("replace")),
            "ours": bool(alias) and not foreign and (memory or local)}


def duck_only(o):
    o.tags.add("duck-only")
    return o


def retargeted(o, sql):
    o.meta.setdefault("duck_sql", o.sql)
    o.sql = sql
    return o


def plain(name):
    return name.strip('"').lower()


def code_only(sql):
    return LITERAL.sub(lambda m: m.group(1) or re.sub(r"[^\n]", " ", m.group(0)), sql)


def created_schemas(sqls):
    return {plain(re.findall(NAME, m.group(1))[-1]) for sql in sqls for m in CREATE_SCHEMA.finditer(sql)}


def tables_without_schema(sqls, places):
    return {plain(parts[1]) for code in map(code_only, sqls) for m in NAME_PATH.finditer(code)
            for parts in [re.findall(NAME, m.group(0))]
            if len(parts) == 2 and plain(parts[0]) in places and TABLE_PLACE.search(code[:m.start()])}


def with_schema(path, places, schemas, tables, names_schema=False):
    parts = re.findall(NAME, path)
    schema = places.get(plain(parts[0])) if len(parts) > 1 else None
    if schema is None:
        return path
    second = plain(parts[1])
    if second == "main" and second not in schemas:
        parts[1] = schema
    elif not names_schema and second not in schemas | SYSTEM_SCHEMAS and (len(parts) == 2 or second in tables):
        parts.insert(1, schema)
    return ".".join(parts)


def name_schemas(sql, places, schemas, tables):
    code, pieces, pos = code_only(sql), [], 0
    places = {alias: schema for alias, schema in places.items()
              if not re.search(rf"\bAS\s+\"?{re.escape(alias)}\"?(?![\w.])", code, re.I)}
    for m in NAME_PATH.finditer(code):
        if WHOLE_ROW.search(code[:m.start()]) and not re.match(r"\s*[(.]", code[m.end():]):
            continue
        pieces += [sql[pos:m.start()],
                   with_schema(m.group(0), places, schemas, tables, bool(SCHEMA_PLACE.search(code[:m.start()])))]
        pos = m.end()
    return NAME_IN_TEXT.sub(lambda m: m.group(1) + with_schema(m.group(2), places, schemas, tables) + "'",
                            "".join(pieces) + sql[pos:])


def name_temporary(sql):
    pieces, pos = [], 0
    for m in TEMPORARY_NAME.finditer(code_only(sql)):
        pieces += [sql[pos:m.start()], "pg_temp."]
        pos = m.end()
    return "".join(pieces) + sql[pos:]


def rename_memory(sql):
    sql = re.sub(r"(?<![\w$.])memory\.main\b", "${__DATABASE__}.public", sql, flags=re.I)
    sql = re.sub(r"\b(COPY\s+FROM\s+DATABASE\s+)memory\b", r"\1${__DATABASE__}", sql, flags=re.I)
    return re.sub(r"^(\s*USE\s+)memory(\s*;?\s*)$", r"\1${__DATABASE__}\2", sql, flags=re.I)


def split_arguments(text):
    parts, depth, quote, start = [], 0, None, 0
    for i, ch in enumerate(text):
        if quote:
            quote = None if ch == quote else quote
        elif ch in "'\"":
            quote = ch
        elif ch in "([{":
            depth += 1
        elif ch in ")]}":
            depth -= 1
        elif ch == "," and not depth:
            parts.append(text[start:i])
            start = i + 1
    return parts + [text[start:]]


def quote_name(argument):
    m = NAME_ARGUMENT.fullmatch(argument)
    if not m or m.group(2).lower() in ("true", "false", "null"):
        return argument
    name = ".".join(p.strip('"') for p in re.findall(NAME_PART, m.group(2)))
    return m.group(1) + "'" + name.replace("'", "''") + "'" + m.group(3)


def name_arguments(sql):
    pieces, pos = [], 0
    for m in NAME_ARGUMENTS.finditer(sql):
        body = call_arguments(sql, m.end())
        if m.start() < pos or not body.endswith(")") or not re.search(r"(?:\b(?:FROM|JOIN|CALL)|[,(])\s*$",
                                                                     sql[:m.start()], re.I):
            continue
        pieces += [sql[pos:m.end()], ",".join(map(quote_name, split_arguments(body[:-1]))), ")"]
        pos = m.end() + len(body)
    return "".join(pieces) + sql[pos:]


def log_in_memory(m):
    if re.search(r"\bstorage\w*\s*:?=", m.group(1), re.I):
        return m.group(0)
    return m.group(0)[:-1] + (", " if m.group(1).strip() else "") + "storage='memory')"


def arm_fault_point(m):
    return f"{m.group(1)}SET sdb_faults = '{'' if m.group(3) else '-'}{FAULT_POINTS[m.group(2).lower()]}'"


@functools.cache
def server_wide(duckdb):
    path = duckdb / "common" / "settings.json"
    if not path.is_file():
        raise SystemExit(f"{path} is missing: serened's DuckDB sources tell which settings are server-wide, "
                         f"pass them as --serened-duckdb")
    names = {"all"}
    for e in load_json(path):
        if "global" in (e.get("scope"), e.get("default_scope")):
            names.update(n.lower() for n in [e["name"], *e.get("aliases", [])])
    for cpp in sorted(duckdb.rglob("*.cpp")):
        text = cpp.read_text(errors="replace")
        for m in EXTENSION_OPTION.finditer(text):
            if "SetScope::GLOBAL" in call_arguments(text, m.end()):
                names.add(m.group(1).lower())
    return frozenset(names)


@functools.cache
def ci_skips(source):
    skips = {}
    for group in load_json(CI_SKIPS, {}).get(source, []):
        for path in group.get("paths", []):
            skips[source_rel(path)] = group.get("reason", "").split(". ")[0]
    return skips


@functools.cache
def iceberg_fixture(duckdb):
    config = load_json(duckdb / "test" / "configs" / "fixture.json", {})
    return {e["env_name"]: e["env_value"] for e in config.get("test_env", [])}, config.get("on_init", "")


def ci_fixture(var):
    return next((fixture for prefix, fixture in CI_FIXTURES if var.startswith(prefix)), None)


def pg_conninfo(text, dbnames):
    def keywords(m):
        info = m.group(2)
        found = re.search(r"\bdbname=(\w+)", info)
        if found and found.group(1) in PG_TEMPLATES:
            dbnames.add(found.group(1))
            info = info[:found.start()] + "dbname=${__DATABASE__}" + info[found.end():]
        info = re.sub(r"\s*\b(?:port=5432|host=(?:localhost|127\.0\.0\.1))\b", "", info).strip()
        return f"'{m.group(1)}host=${{PGHOST}} port=${{PGPORT}} user=${{PGUSER}} {info}'"

    text = re.sub(r"'((?:postgres:)?)([^']*\bdbname=[^']*)'", keywords, text)
    uri = re.compile(r"postgres(?:ql)?://postgres(?::postgres)?@(?:localhost|127\.0\.0\.1)(?::5432)?/(\w+)")
    for m in uri.finditer(text):
        dbnames.add(m.group(1))
    return uri.sub(lambda m: "postgresql://${PGUSER}@${PGHOST}:${PGPORT}/" + (
        "${__DATABASE__}" if m.group(1) in PG_TEMPLATES else m.group(1)), text)


def iceberg_namespaces(sql):
    found = set()
    for m in re.finditer(r'(?<![\w$])' + ICEBERG_ALIAS + r'\s*\.\s*"?([A-Za-z_]\w*)', sql, re.I):
        if re.match(r'[^"\s.,;()]*"?\s*\.', sql[m.end():]) or re.search(
                r"\b(?:SCHEMA|USE)\s+(?:IF\s+(?:NOT\s+)?EXISTS\s+)?$", sql[:m.start()], re.I):
            found.add(m.group(1).lower())
    return found


def rename_namespaces(sql, names):
    def one(m):
        if m.group(3).lower() not in names:
            return m.group(0)
        return m.group(1) + m.group(2) + m.group(3) + "_${__DATABASE__}"

    sql = re.sub(r"(\bDEFAULT_SCHEMA\s+)(')([A-Za-z_]\w*)", one, sql, flags=re.I)
    return re.sub(r'(?<![\w$])(' + ICEBERG_ALIAS + r'\s*\.\s*)("?)([A-Za-z_]\w*)', one, sql, flags=re.I)


@functools.cache
def removed_feature(sql):
    m = EXTENSION_STATEMENT.match(sql)
    if m:
        return f"`{' '.join(m.group(1).split()).upper()}`", "extension framework"
    m = SETTING.match(sql)
    if m and m.group(2).lower() in EXTENSION_SETTINGS:
        return f"`{m.group(2).lower()}`", "extension framework"
    if m and m.group(2).lower() in TABLE_SETTINGS:
        return f"`{m.group(2).lower()}`", TABLES
    m = EXTENSION_FUNCTIONS.search(sql)
    if m:
        return f"`{(m.group(1) or m.group(2)).lower()}`", "extension framework"
    m = TABLE_FUNCTIONS.search(sql)
    if m:
        return f"`{next(g for g in m.groups() if g).lower()}`", TABLES
    return None


@functools.cache
def autoloaded(duckdb):
    path = duckdb / "src" / "include" / "duckdb" / "main" / "extension_entries.hpp"
    m = re.search(r"AUTOLOADABLE_EXTENSIONS\[\]\s*=\s*\{([^}]*)\}", path.read_text()) if path.is_file() else None
    if not m:
        raise SystemExit(f"{path} lists no AUTOLOADABLE_EXTENSIONS: a DuckDB checkout tells which extensions DuckDB, "
                         f"the comparison engine, loads itself; an extension's tests pass it as --duckdb-core")
    return frozenset(re.findall(r'"(\w+)"', m.group(1)))


def call_arguments(text, start):
    depth, i, quote = 1, start, None
    while i < len(text) and depth:
        ch = text[i]
        if quote:
            if ch == "\\":
                i += 1
            elif ch == quote:
                quote = None
        elif ch in "\"'":
            quote = ch
        elif ch in "()":
            depth += 1 if ch == "(" else -1
        i += 1
    return text[start:i]


class Converter:
    def __init__(self, duckdb, rel):
        self.duckdb = duckdb
        self.rel = rel
        self.out = Converted(rel=rel)
        self.out.area, self.out.rule, self.out.reason = area_rule(rel)
        self.keep_settings = any(fnmatch.fnmatch(rel, p) for p in KEEP_SETTINGS_AREAS)
        self.reads_log = False
        self.env = {}
        self.loops = []
        self.data = {}
        self.frames = []
        self.loaded = None
        self.restarted = False
        self.ci_special = None
        if SOURCE == "duckdb_iceberg" and rel.startswith((ICEBERG_SETUP, *ICEBERG_CUSTOM)):
            self.ci_special = "setup" if rel.startswith(ICEBERG_SETUP) else "custom"
        self.ci_env = {}
        self.needs = set()
        self.namespaces = set()
        self.schemas = set()
        self.pg_dbnames = set()

    def change(self, line, message):
        self.out.changes.append((line, message))

    def drop(self, line, reason):
        if not self.out.drop:
            self.out.drop = reason
            self.change(line, "file dropped: " + reason)

    def custom(self, line, reason):
        if not self.out.custom:
            self.out.custom = reason
            self.change(line, "needs custom handling: " + reason)

    def stopped(self):
        return self.out.drop or self.out.custom

    def data_path(self, path):
        if not path.startswith(DATA_ROOTS) or path in DATA_ROOTS:
            return None
        paths = self.expand(path)
        if SOURCE != "duckdb" and not any(glob.glob(str(self.duckdb / p)) for p in paths) and any(
                glob.glob(str(CORE_DATA / p)) for p in paths):
            self.change(0, f"`{path}` is DuckDB's own data, which the extension's tests read in today's CI")
            return "${TEST_RESOURCES}/duckdb/" + path
        self.data.setdefault(DATA + "/" + path, set()).update(paths)
        return DATA + "/" + path

    def keep_read_data(self):
        text = "\n".join(t for o in self.out.records for t in (o.header, o.sql, *(o.results or [])) if t)
        self.out.data = set() if self.out.drop else {p for read, paths in self.data.items()
                                                     if self.out.custom or read in text for p in paths}

    def loop_variables(self, text):
        for names in self.loops:
            for name in names:
                text = re.sub(r"(?<!\$)\{" + re.escape(name) + r"\}", "${" + name + "}", text)
        return text

    def expand(self, path):
        path = self.loop_variables(path)
        m = re.search(r"\$\{(\w+)\}", path)
        if not m:
            return [path]
        values = next((loop[m.group(1)] for loop in reversed(self.loops) if m.group(1) in loop), None)
        if values is None:
            return self.expand(path.replace(m.group(0), "*"))
        return [p for v in values for p in self.expand(path.replace(m.group(0), v))]

    def keywords(self, text, line):
        for name, value in self.env.items():
            text = text.replace("${" + name + "}", value).replace("{" + name + "}", value)
        text = self.loop_variables(text)
        text = re.sub(r"\{(?:TEST_DIR|TEMP_DIR|LOCAL_TEMP_DIR|TEMP_DIR_ABSOLUTE|TEMP_DIR_ROOT)\}|"
                      r"(?<!\$\{)__TEST_DIR__(?!\})", "${__TEST_DIR__}", text)
        text = text.replace("{CATALOG_DIR}", "${__TEST_DIR__}/catalog")
        text = re.sub(r"\{(?:WORKING_DIRECTORY|WORKING_DIR)\}/(?:\.\./duckdb/)?|__WORKING_DIRECTORY__/",
                      "", text)
        text = re.sub(r"\{(?:WORKING_DIRECTORY|WORKING_DIR)\}|__WORKING_DIRECTORY__", DATA, text)
        text = re.sub(r"\{(?:DATA_DIR|LOCAL_DATA_DIR)\}/?", "data/", text)
        if re.search(r"\{(?:BUILD_DIRECTORY|BUILD_DIR)\}|__BUILD_DIRECTORY__", text):
            self.drop(line, "reads DuckDB's build directory")
        text = re.sub(r"\{(?:UUID|TEST_UUID|RUN_ID)\}", "${__RUN_ID__}", text)
        text = re.sub(r"\{(?:TEST_NAME|BASE_TEST_NAME)\}", Path(self.rel).stem, text)
        text = re.sub(r"(?<=['\"])(?:data|test|benchmark|extension)/[^'\"\s]*",
                      lambda m: self.data_path(m.group(0)) or m.group(0), text)
        if re.search(r"(?<![\w$])/tmp(?=$|[/'\"\s,);])", text):
            text = re.sub(r"(?<![\w$])/tmp(?=$|[/'\"\s,);])", "${__TEST_DIR__}", text)
            self.change(line, "a path under /tmp goes under the test directory")
        return text

    def expected_keywords(self, value, data):
        value = re.sub(r"\{(?:TEST_DIR|TEMP_DIR|LOCAL_TEMP_DIR|TEMP_DIR_ABSOLUTE)\}|__TEST_DIR__",
                       "<slt:ignore>", value)
        value = re.sub(r"\{(?:DATA_DIR|LOCAL_DATA_DIR)\}/?", "<slt:ignore>data/", value)
        if data:
            value = re.sub(r"(?<![\w/>])(?=(?:data|test|benchmark|extension)/)", "<slt:ignore>", value)
        return value

    def ci_setup(self, records):
        skip = ci_skips(SOURCE).get(self.rel)
        if skip is not None:
            self.drop(0, f"never ran in CI, which skipped it: {skip}")
            return records
        fixtures = {ci_fixture(r.params[0]) for r in records if r.kind == "require-env" and r.params}
        if self.ci_special:
            fixtures |= {"iceberg", "proxies"}
            self.needs.add("iceberg")
        if SOURCE == "duckdb_postgres" and "postgres" not in fixtures and any(
                r.kind in ("statement", "query") and PG_TEMPLATE_INFO.search(r.sql or "") for r in records):
            self.needs.add("postgres")
            self.change(0, "attaches the postgresscanner database without `require-env`: needs the postgres service")
        for fixture in sorted(filter(None, fixtures)):
            self.ci_env.update(CI_ENV[fixture])
        if self.ci_special == "custom":
            self.ci_env.update(CATALOG_TEST_CONFIG_SETUP="fixture", HTTP_PROXY_PUBLIC="${ICEBERG_HTTP_PROXY}")
        if self.ci_special == "setup":
            env, init = iceberg_fixture(self.duckdb)
            self.ci_env.update(env)
            self.env.update(env)
            self.change(0, "runs on the Iceberg REST catalog of the iceberg service, as with DuckDB's "
                           "test/configs/fixture.json, whose on_init opens the file")
            records = [Record(line=0, kind="statement", params=["ok"], sql=sql)
                       for sql in split_statements(init)] + records
        if self.ci_special:
            for r in records:
                self.namespaces |= iceberg_namespaces(r.sql)
            self.namespaces.add("default")
        return records

    def convert(self, records):
        records = self.ci_setup(records)
        if self.stopped():
            return self.out
        records = [self.rename_prepared(part) for r in records for part in self.one_statement_each(r)]
        statements = [r for r in records if r.kind in RUNNABLE]
        if statements and all(TEST_CONFIGS.match(r.sql) for r in statements):
            self.keep_settings = True
        self.reads_log = any(LOG_READS.search(r.sql) for r in statements)
        self.schemas = created_schemas(r.sql for r in statements)
        stack = [[]]
        heads = []
        pending = []
        start = None
        for r in records:
            start = start or r.first
            for c in r.comments:
                if re.match(r"#\s*(name|group):", c) or (c == "" and (not pending or pending[-1] == "")):
                    continue
                pending.append(c)
            if r.kind == "eof":
                break
            if r.kind == "mode" and r.params and r.params[0] in ("skip", "unskip"):
                if self.conditions(r) is None:
                    continue
                if r.params[0] == "skip":
                    heads.append((r, pending, start))
                    pending, start = [], None
                    stack.append([])
                    self.out.features.add("mode-skip")
                    continue
                if not heads:
                    self.change(r.line, "`mode unskip` outside a skipped region, dropped")
                    continue
                self.close_skip(heads, stack, pending, ["mode unskip"], r.last)
                pending, start = [], None
                continue
            produced = self.record(r)
            if self.stopped():
                self.keep_read_data()
                return self.out
            if not produced:
                continue
            for o in produced:
                o.src = o.src or r.line
                o.span = o.span or (start, r.last)
            produced[0].comments = pending + produced[0].comments
            pending, start = [], None
            stack[-1].extend(produced)
        while heads:
            self.close_skip(heads, stack, pending, None, records[-1].last if records else 0)
            pending, start = [], None
        if pending:
            stack[-1].append(Out(kind="comment", comments=pending, span=(start, records[-1].last)))
        self.out.records = stack[0]
        self.finish()
        return self.out

    def close_skip(self, heads, stack, pending, closing, last):
        head, comments, start = heads.pop()
        inner = self.retarget_records(stack.pop())
        if pending:
            inner.append(Out(kind="comment", comments=pending))
        text, _ = render(inner, top=False)
        o = Out(kind="skip", header="mode " + " ".join(head.params), sql=text.rstrip("\n"), results=closing,
                comments=comments, src=head.line, span=(start or head.first, last))
        o.meta["subst"] = any(need_substitution(i.sql) for i in inner if i.kind in RUNNABLE + ("skip",))
        stack[-1].append(o)

    def finish(self):
        self.retarget_databases()
        self.name_remote_schemas()
        self.name_used_schemas()
        self.out.persistent = self.restarted
        self.remove_duckdb_files()
        self.remove_storage_checks()
        self.redirect_writes()
        self.keep_read_data()
        if not self.stopped() and not any(o.kind in RUNNABLE + ("skip",) for o in self.out.records):
            self.drop(0, "holds no test")
        if self.stopped():
            return
        self.isolate_server_wide()
        self.repeat_attachments()
        self.service_setup()
        self.hash_threshold()
        self.explain_shape()

    def isolate_server_wide(self):
        if self.out.isolated:
            return
        records = [o for o in self.out.records if o.kind in RUNNABLE and not {"service", "duck-only"} & o.tags
                   and not o.header.startswith(("statement error", "query error"))]
        listing = [] if self.out.persistent else [o for o in records if CATALOG_LISTING.search(o.sql)]
        for o in records:
            what = "creates a persistent secret" if PERSISTENT_SECRET.search(o.sql) else \
                "changes the logging" if LOGGING_CONTROL.search(o.sql) else \
                LISTING if "setup" in o.tags and any(o is x for x in listing) else None
            if what:
                self.out.isolated = True
                self.out.isolation = f"{what}, which is server-wide in serened: a server of its own"
                self.change(o.src, f"{self.out.isolation[:-len(': a server of its own')]}: the file runs on a "
                                   f"server of its own")
                return
        for o in listing:
            o.tags.add("listing")
        if listing:
            self.change(listing[0].src, f"{LISTING}, which is server-wide in serened: the sections that list run "
                                        f"on a server of their own")

    def repeat_attachments(self):
        outs, own, given, depth, first = [], {}, {}, 0, None
        conditions = [] if self.needs else ["skipif duckdb"]
        tags = {"setup", "inserted", "sdb-only" if self.needs else "twin"}

        def repeated(conn, known, line):
            missing = {key: sql for key, sql in own.items() if known.get(key) != sql}
            known.update(missing)
            return [Out(kind="statement", header="statement ok", sql=sql, connection=conn, src=line,
                        conditions=list(conditions), tags=set(tags)) for sql in missing.values()]

        for o in self.out.records:
            runs = o.kind in RUNNABLE and not o.tags & {"duck-only"}
            added = repeated(o.connection, given.setdefault(o.connection, {}), o.src) if runs and o.connection else []
            outs += [*added, o]
            if o.header.startswith("concurrent"):
                added = repeated(None, {}, o.src)
                outs += added
            first = first if first is not None or not added else o.src
            depth += ("loop" in o.tags) - ("endloop" in o.tags)
            if "restart" in o.tags:
                own, given = {}, {}
            if o.header != "statement ok" or o.connection or depth or not runs:
                continue
            attach, secret = FOREIGN_ATTACH.match(o.sql), SESSION_SECRET.match(o.sql)
            detach, drop = DETACH_STATEMENT.match(o.sql), DROP_SECRET.match(o.sql)
            if attach:
                alias = re.search(rf"\bAS\s+({NAME})", o.sql, re.I)
                own["place", plain(alias.group(1)) if alias else o.sql] = o.sql
            elif secret:
                own["secret", plain(secret.group(1) or "")] = o.sql
            elif detach:
                own.pop(("place", plain(detach.group("alias"))), None)
            elif drop:
                own.pop(("secret", plain(drop.group(1))), None)
        if first is not None:
            self.change(first, "each connection attaches the databases and makes the secrets itself: in serened they "
                               "belong to their session")
        self.out.records = outs

    def service_setup(self):
        order = [n for n in ("iceberg", "azurite", "postgres", "s3") if n in self.needs]
        self.out.services = order[:1]
        self.out.missing = sorted(self.needs - set(order[:1]) - ({"s3"} if "iceberg" in order else set()))
        first = []
        if "postgres" in self.needs:
            template = PG_TEMPLATES["postgres" if self.pg_dbnames == {"postgres"} else "postgresscanner"]
            admin = "pg_admin_${__DATABASE__}"
            first = [f"ATTACH 'host=${{PGHOST}} port=${{PGPORT}} user=${{PGUSER}} dbname=postgres' AS {admin} "
                     f"(TYPE POSTGRES);",
                     f"CALL postgres_execute('{admin}', 'CREATE DATABASE ${{__DATABASE__}} TEMPLATE {template}', "
                     f"use_transaction = false);",
                     f"DETACH {admin};"]
            self.change(0, f"the file's PostgreSQL database is a copy of the postgres service's {template}, its own")
        session = [f"SET {name} = {value};" for name, value in S3_SETTINGS] if "s3" in self.needs else []
        if session:
            self.change(0, "the S3 settings DuckDB's CI took from its environment are set in each session")
        order = self.order_dependence()
        if order:
            self.change(*order)
        if not first and not session and not order and not self.restarted:
            return

        def statements(sqls, conn=None):
            outs = [Out(kind="statement", header="statement ok", sql=sql, connection=conn,
                        tags={"setup", "service", "inserted"}) for sql in sqls]
            if order:
                outs.append(Out(kind="statement", header="statement ok", sql=KEEP_ORDER, connection=conn,
                                conditions=["skipif postgres"], tags={"setup", "inserted"}))
            return outs

        records, seen, state, depth = self.out.records, set(), {}, 0
        outs = statements(first + session)
        if outs and records:
            own = records[0].comments
            cut = max((i + 1 for i, c in enumerate(own) if c == ""), default=0)
            while cut < len(own) and own[cut].startswith("# description:"):
                cut += 1
            outs[0].comments, records[0].comments = own[:cut], own[cut:]
        for o in records:
            if (session or order) and o.kind in RUNNABLE and o.connection and o.connection not in seen:
                seen.add(o.connection)
                outs += statements(session, o.connection)
            outs.append(o)
            depth += ("loop" in o.tags) - ("endloop" in o.tags)
            state = {k: v for k, v in state.items() if v[1] <= depth}
            m = SESSION_STATE.match(o.sql) if o.header == "statement ok" and not o.connection and not (
                o.tags & {"restart", "duck-only"} or "onlyif duckdb" in o.conditions) else None
            if m:
                key = (bool(m.group(2)), m.group(3).lower())
                state.pop(key, None)
                if m.group(1).upper() == "SET":
                    state[key] = (o, depth)
            if "restart" in o.tags and o.header.startswith("statement ok retry"):
                seen.clear()
                state = {} if "reconnect" in o.tags else state
                kept = [Out(kind="statement", header="statement ok", sql=s.sql, conditions=list(s.conditions),
                            tags={"setup", "sdb-only"}) for s, _ in state.values()]
                if kept:
                    self.change(o.src, "the settings and variables the file set before the restart are set again: "
                                       "DuckDB's runner keeps them across a restart")
                outs += statements(session) + kept
        self.out.records = outs

    def order_dependence(self):
        written = {}
        for o in self.out.records:
            if o.kind not in RUNNABLE:
                continue
            copied = COPY_TO_FILE.search(o.sql)
            if (copied or READ_FILE.search(o.sql)) and LIMIT_OFFSET.search(o.sql) and not ORDER_BY.search(o.sql):
                return o.src, "a LIMIT or OFFSET without ORDER BY reads a file or feeds a COPY: the file keeps " \
                              "insertion order, DuckDB's default, in each session"
            if CTE.search(o.sql) and LIMIT_OFFSET.search(o.sql) and not ORDER_BY.search(o.sql):
                return o.src, "a LIMIT or OFFSET without ORDER BY reads a common table expression: the file keeps " \
                              "insertion order, DuckDB's default, in each session"
            read_back = [p for p, by in written.items() if p in o.sql and READ_FILE.search(o.sql)]
            if read_back and (SNIFF_CSV.search(o.sql) or o.kind == "query" and o.tags & {"hash", "file"} and
                              "rowsort" not in o.header and not ORDER_BY.search(o.sql)):
                return o.src, "a file a COPY wrote is read back in its row order: the file keeps insertion order, " \
                              "DuckDB's default, in each session"
            if copied:
                written[copied.group(1).rsplit("/", 1)[-1]] = o
        for o in self.out.records:
            if o.kind not in RUNNABLE:
                continue
            if o.header.startswith(ERROR_HEADERS):
                continue
            if LIMIT_OFFSET.search(o.sql) and not ORDER_BY.search(o.sql):
                return o.src, "a LIMIT or OFFSET without ORDER BY takes the rows that come first: the file keeps " \
                              "insertion order, DuckDB's default, in each session"
            if COPY_WRITES.search(o.sql):
                return o.src, "a COPY writes its rows in the order they come, and the file's checks of what it " \
                              "wrote can follow it: the file keeps insertion order, DuckDB's default, in each session"
        return None

    def service_sql(self, text):
        if "iceberg" in self.needs:
            text = re.sub(r"\b(?:127\.0\.0\.1|localhost):9000\b", "${MINIO_HOST}:${MINIO_PORT}", text)
            text = re.sub(r"\bhttps?://(?:127\.0\.0\.1|localhost):8181\b", "${ICEBERG_REST_URL}", text)
            text = re.sub(r"\bENDPOINT(\s+'\$\{ICEBERG_REST_URL\})", r"URI\1", text, flags=re.I)
            text = re.sub(r"(\bKEY_ID\s+)'admin'", r"\1'${MINIO_ACCESS_KEY}'", text, flags=re.I)
            text = re.sub(r"(\bSECRET\s+)'password'", r"\1'${MINIO_SECRET_KEY}'", text, flags=re.I)
            text = text.replace("s3://warehouse/", "s3://${MINIO_BUCKET}/warehouse/")
        if self.namespaces:
            text = rename_namespaces(text, self.namespaces)
        if "s3" in self.needs:
            text = S3_BUCKETS.sub(r"\1${__DATABASE__}/", text)
        if "postgres" in self.needs:
            text = pg_conninfo(text, self.pg_dbnames)
        return text

    def rename_prepared(self, r):
        sql = PREPARED_NAME.sub(r"\1\2p\3", r.sql) if r.kind in ("statement", "query") else r.sql
        if sql == r.sql:
            return r
        self.change(r.line, "a prepared statement named s<digits> is p<name>: the driver names its own statements "
                            "s0, s1, ... in the same namespace")
        return replace(r, sql=sql)

    def one_statement_each(self, r):
        parts = split_statements(r.sql) if r.kind in ("statement", "query") else []
        if len(parts) < 2:
            return [r]
        self.change(r.line, "a record of several statements is one record each: the extended protocol takes one "
                            "statement a message")
        rest = r.params[1:]
        conn = rest[:1] if r.kind == "statement" or rest and rest[0] not in SORT_MODES else []
        return [Record(line=r.line, kind="statement", params=["ok", *conn], conditions=list(r.conditions), sql=sql,
                       comments=r.comments if k == 0 else [], first=r.first, last=r.last)
                for k, sql in enumerate(parts[:-1])] + [replace(r, sql=parts[-1], comments=[])]

    def redirect_writes(self):
        target = re.compile(r"(\b(?:TO|EXPORT\s+DATABASE)\s+')" + re.escape(DATA) + r"/(?:[^'/]*/)*([^'/]+')", re.I)
        for o in self.out.records:
            if o.kind in RUNNABLE and target.search(o.sql):
                o.sql = target.sub(r"\1${__TEST_DIR__}/\2", o.sql)
                self.change(o.src, "a write to DuckDB's data goes to the test's directory: the data is shared")

    def explain_shape(self):
        outs, sessions = [], set()
        for o in self.out.records:
            if "restart" in o.tags:
                sessions = set()
            if o.kind == "statement" and re.match(r"\s*SET\s+(?:SESSION\s+)?explain_output_format\b", o.sql, re.I):
                sessions.add(o.connection)
            if "explain" in o.tags and o.connection not in sessions:
                if not sessions:
                    self.change(o.src, "serened's EXPLAIN returns DuckDB's two columns, plan key and plan")
                sessions.add(o.connection)
                outs.append(Out(kind="statement", header="statement ok", sql="SET explain_output_format = 'CLI'",
                                connection=o.connection, comments=o.comments, tags={"setup", "explain", "sdb-only"}))
                o.comments = []
            outs.append(o)
        self.out.records = outs

    def retarget_databases(self):
        self.out.records = self.retarget_records(self.out.records)

    def name_remote_schemas(self):
        records = [o for o in self.out.records if o.kind in RUNNABLE]
        places = {}
        for m in filter(None, (POSTGRES_ATTACH.match(o.sql) for o in records)):
            schema = SCHEMA_OPTION.search(m.group(2))
            places[plain(m.group(1))] = schema.group(1) if schema else "public"
        tables = tables_without_schema((o.sql for o in records), places)
        named = [(o, sql) for o in records for sql in [name_schemas(o.sql, places, self.schemas, tables)]
                 if sql != o.sql]
        if named:
            self.change(named[0][0].src, "a table of an attached database is named with its schema")
        for o, sql in named:
            retargeted(o, sql)

    def name_used_schemas(self):
        databases = {plain(m.group(1)) for o in self.out.records if o.kind in RUNNABLE
                     for m in re.finditer(rf"\b(?:CREATE\s+DATABASE\s+(?:IF\s+NOT\s+EXISTS\s+)?|\)?\s+AS\s+)({NAME})",
                                          o.sql, re.I)}
        for o in self.out.records:
            m = USE_SCHEMA.match(o.sql) if o.kind in RUNNABLE else None
            if m and plain(m.group(2)) in self.schemas - databases:
                o.sql = f"{m.group(1)}SET search_path = {m.group(2)}{m.group(3)}"
                self.change(o.src, "`USE` of a schema sets the search path: serened's USE takes a database")

    def retarget_records(self, outs):
        variables, attaches = {}, {}
        for i, o in enumerate(outs):
            if o.kind != "statement":
                continue
            m = SET_VARIABLE.match(o.sql)
            if m:
                variables[m.group(1).lower()] = m.group(2)
            attaches[i] = attach_target(GET_VARIABLE.sub(lambda v: variables.get(v.group(1).lower(), v.group(0)),
                                                         o.sql))
        written = [i for i, o in enumerate(outs) if o.kind in RUNNABLE and not attaches.get(i)]
        attaches = {i: t for i, t in attaches.items() if t and t["ours"] and not (
            t["file"] and any(j < i and t["path"] in outs[j].sql for j in written))}
        if not attaches:
            return outs
        default = plain("${__DATABASE__}")
        tables = tables_without_schema((rename_memory(o.sql) for o in outs if o.kind in RUNNABLE),
                                       {default, "memory", *(plain(t["alias"]) for t in attaches.values())})
        states, paths, result, depth = {}, {}, [], 0
        for i, o in enumerate(outs):
            depth += ("loop" in o.tags) - ("endloop" in o.tags)
            if "restart" in o.tags:
                for state in states.values():
                    if state["status"] == "attached":
                        state["status"] = "restarted"
            target = attaches.get(i)
            detach = DETACH_STATEMENT.match(o.sql) if o.kind == "statement" and not target else None
            if target:
                key = target["path"] if target["file"] else target["alias"].lower()
                state = states.get(key)
                paths[target["alias"].lower()] = key
                if state and state["status"] == "detached" and state["alias"] == target["alias"] and depth:
                    result.append(duck_only(o))
                    self.change(o.src, "ATTACH of a database DETACH closed, in a loop: our database stays, a "
                                       "restart per iteration would restart the server under the other loops")
                elif state and state["status"] == "detached" and state["alias"] == target["alias"]:
                    result += [duck_only(o)] + self.restart_records(o.src)
                    self.change(o.src, "ATTACH of a database DETACH closed: a restart, after which our database "
                                       "is there again")
                elif state and state["status"] == "restarted" and state["alias"] == target["alias"]:
                    result.append(duck_only(o))
                    self.change(o.src, "ATTACH of a database after a restart: ours stays, nothing to attach")
                else:
                    result += self.create_database(o, target)
                states[key] = {"alias": target["alias"], "status": "attached"}
                continue
            key = paths.get(detach.group("alias").lower()) if detach else None
            if key is not None and states[key]["status"] == "attached":
                alias = states[key]["alias"]
                again = next((j for j in sorted(attaches) if j > i and attaches[j]["file"]
                              and attaches[j]["path"] == key), None)
                if again is None:
                    result.append(retargeted(o, f"DROP DATABASE {'IF EXISTS ' if detach.group('exists') else ''}"
                                                f"{alias};"))
                    self.change(o.src, "DETACH drops our database")
                    states[key]["status"] = "dropped"
                    continue
                used = re.compile(r"(?<![\w$])" + re.escape(alias) + r"(?!\w)", re.I)
                for j in range(i + 1, again):
                    if outs[j].kind in RUNNABLE and used.search(outs[j].sql):
                        outs[j].tags.add("duck-only")
                result.append(duck_only(o))
                self.change(o.src, "DETACH and ATTACH again of a database file: our database stays, the ATTACH "
                                   "restarts serened")
                states[key]["status"] = "detached"
                continue
            if "duck-only" not in o.tags and o.kind in RUNNABLE:
                places = dict.fromkeys([default, *(plain(s["alias"]) for s in states.values())], "public")
                ours = re.sub(r"(?<![\w$.])memory\.(?=[\w\"])", "${__DATABASE__}.", rename_memory(o.sql), flags=re.I)
                renamed = name_schemas(ours, places, self.schemas, tables)
                if renamed != o.sql:
                    o = retargeted(o, renamed)
            result.append(o)
        self.out.isolated = self.out.databases = True
        self.change(outs[min(attaches)].src, "creates databases, which are server-wide: the file runs on a server of "
                                             "its own")
        return result

    def create_database(self, o, target):
        options = "".join(f", {DATABASE_OPTIONS[k]} = {v}" for k, v in target["options"])
        sql = (f"CREATE DATABASE {'IF NOT EXISTS ' if target['exists'] else ''}{target['alias']}"
               f"{' WITH (' + options[2:] + ')' if options else ''};")
        dropped = ", ".join(target["ignored"])
        o.tags.add("database")
        self.change(o.src, "ATTACH creates our database" + (f", without {dropped}" if dropped else ""))
        if not target["replace"]:
            return [retargeted(o, sql)]
        first = Out(kind="statement", header="statement ok", sql=f"DROP DATABASE IF EXISTS {target['alias']};",
                    src=o.src, span=o.span, comments=o.comments, conditions=list(o.conditions),
                    connection=o.connection, tags={"setup", "sdb-only"})
        second = retargeted(o, sql)
        second.comments = []
        return [first, second]

    def restart_records(self, line, *tags):
        self.restarted = True
        outs = [
            Out(kind="statement", header="statement ok", sql="SET sdb_faults = 'shutdown_on_packet';"),
            Out(kind="statement", header="statement error connection closed", sql="SELECT 1;"),
            Out(kind="statement", header="statement ok retry $RETRY_ATTEMPTS backoff $BACKOFF_DURATION",
                sql="SELECT 1;"),
        ]
        for o in outs:
            o.tags |= {"restart", *tags}
            o.src = line
        return outs

    def remove_duckdb_files(self):
        outs = self.out.records
        bad = {i for i, o in enumerate(outs) if o.kind in RUNNABLE and "duck-only" not in o.tags
               and DUCKDB_FILE.search(o.sql)}
        if not bad:
            return
        aliases = set()
        for i in bad:
            sql = outs[i].sql
            aliases |= {m.group(2).lower() for m in re.finditer(r"\bAS\s+(\"?)(\w+)\1", sql, re.I)}
            for m in re.finditer(r"\bATTACH\s+(?:OR\s+REPLACE\s+)?(?:DATABASE\s+)?(?:IF\s+NOT\s+EXISTS\s+)?"
                                 r"'([^']*)'(?!\s+AS\b)", sql, re.I):
                aliases.add(Path(m.group(1)).stem.lower())
        aliases.discard("")
        if aliases:
            used = re.compile(r"\b(?:" + "|".join(map(re.escape, sorted(aliases))) + r")\b", re.I)
            bad |= {i for i, o in enumerate(outs) if o.kind in RUNNABLE and used.search(o.sql)}
        remove = set()
        for indices in sections(outs):
            if bad & set(indices):
                remove |= set(indices)
        kept = [o for i, o in enumerate(outs) if i not in remove]
        if checks(kept, range(len(kept))) == 0:
            self.drop(0, "reads DuckDB database files: attached from DuckDB's data, by an expression or with "
                         "DuckDB's file options (READ_ONLY, encryption, ...), or read_duckdb")
            return
        lines = sorted(outs[i].src for i in remove if outs[i].src)
        self.change(lines[0] if lines else 0, f"{len(remove)} records that read DuckDB database files (ATTACH, "
                                              f"read_duckdb), from source lines {lines[0]}-{lines[-1]}, are left out"
                    if lines else "records that read DuckDB database files are left out")
        self.out.records = [kept[i] for i in balanced(kept, range(len(kept)))]

    def remove_storage_checks(self):
        outs = self.out.records
        bad = [i for i, o in enumerate(outs) if o.kind in RUNNABLE and not o.tags & {"duck-only", "database"}
               and STORAGE_MARKERS.search(o.sql)]
        if not bad:
            return
        for i in bad:
            self.change(outs[i].src, "inspects DuckDB's storage, left out")
        kept = [o for i, o in enumerate(outs) if i not in set(bad)]
        if checks(kept, range(len(kept))) == 0:
            self.drop(0, "about DuckDB's storage")
            return
        self.out.records = kept

    def hash_threshold(self):
        outs = self.out.records
        hashes = [int(HASH_RESULT.match(o.results[0]).group(1)) for o in outs if "hash" in o.tags]
        if hashes:
            counts = [(len(o.results) + 1) * o.meta.get("ncols", 1) for o in outs
                      if o.kind == "query" and "hash" not in o.tags and o.results is not None]
            threshold = max(counts + [1])
            if threshold < min(hashes):
                outs.insert(0, Out(kind="directive", header=f"hash-threshold {threshold}"))
            else:
                for o in [o for o in outs if "hash" in o.tags]:
                    i = outs.index(o)
                    count = int(HASH_RESULT.match(o.results[0]).group(1))
                    outs.insert(i + 1, Out(kind="directive", header="hash-threshold 0"))
                    outs.insert(i, Out(kind="directive", header=f"hash-threshold {max(count - 1, 1)}",
                                       comments=o.comments))
                    o.comments = []

    def conditions(self, r):
        kept = []
        for keyword, params in r.conditions:
            text = " ".join(params)
            if not any(c in text for c in "=<>"):
                system = text.split()[0].lower() if text else ""
                if (system == "duckdb") == (keyword == "skipif"):
                    self.change(r.line, f"`{keyword} {text}`: DuckDB never runs this record, dropped")
                    return None
                self.change(r.line, f"`{keyword} {text}`: always true in DuckDB, dropped")
                continue
            kept.append((keyword, text.lower()))
            self.out.features.add("loop-condition")
        return kept

    def record(self, r):
        kept = self.conditions(r)
        if kept is None:
            return []
        if r.kind == "continue":
            return self.on_continue(r, kept)
        guards = [g for frame in self.frames for g in frame]
        if None in guards and r.kind in ("statement", "query"):
            self.change(r.line, "follows an unconditional `continue`, dropped")
            return []
        produced = getattr(self, "on_" + r.kind.replace("-", "_"))(r)
        removed = (REMOVED_RECORDS.get((self.rel, r.sql)) or removed_feature(r.sql)) \
            if r.kind in ("statement", "query") and produced else None
        if removed:
            self.change(r.line, f"{removed[0]}: feature removed in #2983: {removed[1]}, DuckDB alone runs it")
            for o in produced:
                o.conditions.append("onlyif duckdb")
        elif "temp" not in self.schemas:
            produced = [own for o in produced for own in self.temporary_twins(o, r.line)]
        own = [f"{k} {t}" for k, t in kept]
        for o in produced:
            extra = guards if o.kind in RUNNABLE and r.kind != "include" else []
            o.conditions = own + extra + o.conditions
        return produced

    def temporary_twins(self, o, line):
        named = name_temporary(o.sql) if o.kind in ("statement", "query") else o.sql
        if named == o.sql:
            return [o]
        self.change(line, "a name in DuckDB's `temp` catalog is in serened's `pg_temp`")
        o.tags.add("twin")
        duck = replace(o, conditions=[*o.conditions, "onlyif duckdb"], tags=set(o.tags), meta=dict(o.meta))
        return [duck, replace(o, sql=named, conditions=[*o.conditions, "skipif duckdb"], comments=[])]

    def rewrite(self, text, line):
        hexed = BLOB_LITERAL.sub(blob_from_hex, text)
        if hexed != text:
            self.change(line, "a blob literal with \\x escapes is from_hex(): serened reads a string as PostgreSQL's "
                              "bytea input, where \\x starts one hex string")
        text = hexed
        text = self.service_sql(text)
        default = rename_memory(text)
        if default != text:
            self.change(line, "DuckDB's `memory` catalog is the file's database")
        text = name_arguments(default)
        if text != default:
            self.change(line, "an unbound identifier as a table function's argument is the string DuckDB made of it: "
                              "serened turns that deprecated conversion off")
        logged = ENABLE_LOGGING.sub(log_in_memory, text) if self.reads_log else text
        if logged != text:
            self.change(line, "the log the file reads stays in memory, DuckDB's default storage: serened logs to stdout "
                              "by default")
        if setting := FAULT_SETTING.match(logged):
            self.out.isolated = True
            name = setting.group(2).lower()
            self.change(line, f"`{name}` is serened's fault point `{FAULT_POINTS[name]}`, which is server-wide: "
                              "the file runs on a server of its own")
        text = FAULT_SETTING.sub(arm_fault_point, logged)
        assigned = PRAGMA_ASSIGNMENT.sub(r"\1SET", text)
        if assigned != text:
            self.change(line, "`PRAGMA name = value` is `SET name = value`: serened has only SET")
        text = assigned
        renamed = SYSTEM_FUNCTIONS.sub(r"\1sdb_\2", text)
        if renamed != text:
            self.change(line, "DuckDB's duckdb_* system functions are serened's sdb_*")
        named = EXTENSION_OPTIMIZERS.sub(r"\1'spatial_join'", renamed)
        if named != renamed:
            self.change(line, "the spatial join is serened's spatial_join optimizer rule: it has no 'extension' rules")
        renamed = named
        own = ART_INDEX.sub(r"\1", renamed)
        if own != renamed:
            self.change(line, "an ART index is created as serened's own index")
        if CREATE_INDEX.search(own) and "index" not in self.out.features:
            self.out.features.add("index")
            self.change(line, "CREATE INDEX builds serened's inverted index, not DuckDB's ART")
        return own

    def sql_record(self, r, kind, header, sql, results=None, block=False, conn=None, text=None):
        text = self.rewrite(self.keywords(sql, r.line) if text is None else text, r.line)
        o = Out(kind=kind, header=header, sql=text, results=results, block=block, connection=conn)
        if text != sql and DATA in text:
            o.tags.add("data")
        return o

    def on_statement(self, r):
        if not r.params:
            raise ParseError(f"line {r.line}: statement without a parameter")
        mode, conn = r.params[0], (r.params[1] if len(r.params) > 1 else None)
        if conn:
            self.out.features.add("connections")
        kept = self.keep_settings or mode != "ok" or not TEST_CONFIGS.match(r.sql)
        for m in filter(None, map(SETTING.match, self.expand(r.sql))):
            scope = (m.group(1) or "").upper()
            if mode != "error" and kept and not self.out.isolated and (
                    scope == "GLOBAL" or not scope and m.group(2).lower() in server_wide(SERENED_DUCKDB)):
                self.out.isolated = True
                self.change(r.line, f"`{m.group(2).lower()}` is a server-wide setting in serened: the file runs on "
                                    f"a server of its own")
        if mode == "ok":
            m = TEST_CONFIGS.match(r.sql)
            if m and not self.keep_settings:
                self.change(r.line, f"`{m.group(1).lower()}`: a DuckDB test configuration, dropped")
                return []
            o = self.sql_record(r, "statement", "statement ok", r.sql, conn=conn)
            o.tags.add("setup")
            return [o]
        if mode in ("error", "maybe"):
            header, block = self.error_expectation(r, r.expected or [], "statement " + mode)
            if mode == "maybe":
                self.out.features.add("maybe")
                if header == "statement maybe" and not block:
                    header = "statement maybe .*"
            return [self.sql_record(r, "statement", header, r.sql, block, bool(block), conn)]
        if mode == "debug":
            self.change(r.line, "`statement debug` accepts any outcome")
            return [self.sql_record(r, "statement", "statement maybe .*", r.sql, conn=conn)]
        raise ParseError(f"line {r.line}: statement {mode}")

    def error_expectation(self, r, lines, head):
        text = "\n".join(lines).replace("Forced commit failure", "could not append the transaction")
        if not text:
            return head, None
        if text.startswith("<!REGEX>:"):
            self.out.features.add("error-regex")
            return head, text.split("\n")
        if text.startswith("<REGEX>:"):
            self.out.features.add("error-regex")
            regex = strip_regex_kind(text[len("<REGEX>:"):])
            if regex.strip(".*") == "":
                self.change(r.line, "the expected error names only its kind, which serened's errors do not "
                                    "carry: any error")
                return head, None
            if regex != text[len("<REGEX>:"):]:
                self.change(r.line, "the expected error's kind is left out: serened's errors do not carry it")
            return head, ("<REGEX>:" + regex).split("\n")
        message = strip_error_kind(text)
        message = re.sub(r"\{(?:TEST_DIR|TEMP_DIR|LOCAL_TEMP_DIR|DATA_DIR)\}|__TEST_DIR__", "<slt:ignore>",
                         message)
        if not message.strip():
            self.change(r.line, "the expected error names only its kind, which serened's errors do not carry: "
                                "any error")
            return head, None
        if strip_error_kind(text) != text:
            self.change(r.line, "the expected error's kind is left out: serened's errors do not carry it")
        if "<slt:ignore>" not in message and inline_safe(message) and not any(c in REGEX_META for c in message):
            return f"{head} {message}", None
        return head, ("<slt:ignore>" + message + "<slt:ignore>").split("\n")

    def on_query(self, r):
        if not r.params:
            raise ParseError(f"line {r.line}: query without types")
        ncols = len(r.params[0])
        rest = r.params[1:]
        sort, conn, label = None, None, None
        if rest:
            if rest[0] in SORT_MODES:
                sort = SORT_MODES[rest[0]]
            else:
                conn = rest[0]
                self.out.features.add("connections")
        if len(rest) > 1:
            label = rest[1]
            self.out.features.add("label")
        expected = r.expected or []
        tags = set()
        text = self.keywords(r.sql, r.line)
        data = text != r.sql and DATA in text
        if len(expected) == 1 and HASH_RESULT.match(expected[0]):
            tags.add("hash")
            values = list(expected)
        elif len(expected) == 1 and expected[0].startswith("<FILE>:"):
            tags.add("file")
            self.out.features.add("file-result")
            path = self.keywords(expected[0][len("<FILE>:"):], r.line)
            values = ["<FILE>:" + (self.data_path(path) or path)]
        elif label and expected:
            self.change(r.line, "a labelled query's rows, which DuckDB never checks, are left out")
            values = []
        else:
            if any("<REGEX>:" in v for v in expected):
                tags.add("regex")
                self.out.features.add("result-regex")
            values = [self.expected_keywords(v, data) for v in regroup(expected, ncols)]
            values = ["\t".join(escape_value(v) for v in row.split("\t")) for row in values]
        if EXPLAIN.match(r.sql):
            if any(DUCKDB_SCAN_PLAN.search(v) for v in expected):
                self.change(r.line, "a plan checked for DuckDB's ART index scans or row-group counts is left out: "
                                    "our tables have no ART index and lay out their segments differently")
                return []
            tags.add("explain")
            self.out.features.add("explain")
        if sort in (None, "nosort") and not tags & {"hash", "file", "regex", "explain"} and \
                not ORDER_BY.search(r.sql) and (label or len(values) > 1):
            sort = "rowsort"
            self.change(r.line, "rows without ORDER BY compare sorted: serened keeps no insertion order")
        if sort == "rowsort" and not tags & {"hash", "file", "regex"}:
            ordered = ["\t".join(row) for row in sorted(v.split("\t") for v in values)]
            if ordered != values:
                self.change(r.line, "the expected rows are sorted as the runner sorts the rows it gets")
                values = ordered
        if DML_COUNT.match(r.sql) and ncols == 1 and len(values) == 1 and values[0].isdigit() and \
                "RETURNING" not in r.sql.upper() and not label and not sort:
            self.change(r.line, "a DML query's count is checked as `statement count`")
            o = self.sql_record(r, "statement", f"statement count {values[0]}", r.sql, conn=conn, text=text)
            o.tags |= {"count", "setup"}
            return [o]
        words = ["query"]
        if sort and (sort != "nosort" or label):
            words.append(sort)
        elif label:
            words.append("nosort")
        if label:
            words.append(label)
        o = self.sql_record(r, "query", " ".join(words), r.sql, values, conn=conn, text=text)
        o.tags |= tags
        o.meta = {"ncols": ncols, "sort": sort or "nosort", "label": label, "source": expected,
                  "data": data}
        return [o]

    def on_require(self, r):
        name = r.params[0].lower() if r.params else ""
        if name.endswith(";") and name.rstrip(";") in LINKED_EXTENSIONS:
            self.change(r.line, f"`require {name}`: the `;` is a typo, which made DuckDB skip the file")
            name = name.rstrip(";")
        arg = r.params[1] if len(r.params) > 1 else ""
        if name in REQUIRE_NEVER:
            self.drop(r.line, f"`require {name}`: {REQUIRE_NEVER[name]}")
            return []
        if name in REQUIRE_ALWAYS:
            self.change(r.line, f"`require {' '.join(r.params)}`: a DuckDB test configuration, dropped")
            return []
        if name == "vector_size":
            if int(arg) > VECTOR_SIZE:
                self.drop(r.line, f"`require vector_size {arg}`: needs vectors larger than {VECTOR_SIZE}")
                return []
            self.change(r.line, f"`require vector_size {arg}`: holds for {VECTOR_SIZE}, dropped")
            return []
        if name == "exact_vector_size":
            if int(arg) != VECTOR_SIZE:
                self.drop(r.line, f"`require exact_vector_size {arg}`: a DuckDB build configuration")
                return []
            self.change(r.line, f"`require exact_vector_size {arg}`: holds, dropped")
            return []
        if name == "block_size":
            if int(arg) != BLOCK_SIZE:
                self.drop(r.line, f"`require block_size {arg}`: a DuckDB storage configuration")
                return []
            self.change(r.line, f"`require block_size {arg}`: DuckDB's default, dropped")
            return []
        if name == "no_extension_autoloading":
            if " ".join(r.params[1:]).strip('"').startswith("EXPECTED"):
                self.drop(r.line, "tests DuckDB's extension autoloading")
                return []
            self.change(r.line, "`require no_extension_autoloading`: serened links its extensions, dropped")
            return []
        if name in LINKED_EXTENSIONS:
            if name in autoloaded(DUCKDB_CORE):
                self.change(r.line, f"`require {name}`: serened links {name}, dropped")
                return []
            self.change(r.line, f"`require {name}`: serened links {name}, DuckDB loads it")
            return [Out(kind="statement", header="statement ok", sql=f"LOAD {name}", conditions=["onlyif duckdb"],
                        tags={"setup"})]
        self.drop(r.line, f"`require {name}`: serened does not link {name}")
        return []

    def on_require_env(self, r):
        name, want = r.params[0], (r.params[1] if len(r.params) > 1 else None)
        have = self.ci_env.get(name)
        if (have is not None and want in (None, have)) != (r.kind == "require-env"):
            self.drop(r.line, f"never ran in CI: `{r.kind} {' '.join(r.params)}`, and today's CI " +
                      (f"sets no {name}" if have is None else f"sets {name} to {have}"))
            return []
        if r.kind == "require-env":
            self.env[name] = have
            need = CI_NEEDS.get(name, "mitmproxy" if self.ci_special == "custom" and name.startswith("HTTP_PROXY_")
                                else ci_fixture(name))
            if need:
                self.needs.add(need)
        self.change(r.line, f"`{r.kind} {name}`: holds as in today's CI, dropped")
        return []

    on_require_env_not = on_require_env

    def on_test_env(self, r):
        name, default = r.params[0], " ".join(r.params[1:])
        self.env[name] = self.keywords(default, r.line)
        if name in SLOWED_ENV:
            self.env[name] += " * ${SDB_SLOWDOWN}"
            self.change(r.line, f"`test-env {name}`: its default times the config's slowdown")
            return []
        self.change(r.line, f"`test-env {name}`: substituted with its default")
        return []

    def on_set(self, r):
        what = r.params[0] if r.params else ""
        if what == "seed":
            self.change(r.line, "`set seed` runs setseed()")
            o = Out(kind="statement", header="statement ok", sql=f"SELECT setseed({r.params[1]});")
            o.tags.add("setup")
            return [o]
        if what == "variable":
            if r.params[2].startswith("<variable:"):
                self.custom(r.line, "`set variable` from a SQL variable")
                return []
            self.env[r.params[1]] = self.keywords(r.params[2], r.line)
            self.change(r.line, f"`set variable {r.params[1]}`: substituted with its value")
            return []
        self.change(r.line, f"`set {what}`: a setting of DuckDB's runner, dropped")
        return []

    def on_reset(self, r):
        self.out.features.add("label")
        return [Out(kind="directive", header="reset label " + " ".join(r.params[1:]))]

    def on_mode(self, r):
        self.change(r.line, f"`mode {' '.join(r.params)}`: a debugging mode of DuckDB's runner, dropped")
        return []

    def foreach_values(self, r):
        expanded = []
        for token in r.params[1:]:
            group = FOREACH_GROUPS.get(token.lower())
            if group:
                self.change(r.line, f"`{token}` expands to DuckDB's list")
                expanded += group
            elif token.lower().startswith("<variable:"):
                self.custom(r.line, f"`foreach` over the SQL variable {token}")
                return None
            elif token.startswith("!") and token[1:] in expanded:
                expanded.remove(token[1:])
                self.change(r.line, f"`{token}` leaves {token[1:]} out of the list")
            else:
                expanded.append(self.keywords(token, r.line))
        return expanded

    def on_loop(self, r):
        self.out.features.add(r.kind)
        params = list(r.params)
        if r.kind.endswith("foreach"):
            expanded = self.foreach_values(r)
            if expanded is None:
                return []
            params = params[:1] + expanded
        names = params[0].split(",")
        if r.kind.endswith("foreach"):
            rows = [v.split(",") for v in params[1:]]
            self.loops.append({n: [row[k] for row in rows if k < len(row)] for k, n in enumerate(names)})
        elif len(params) >= 3 and all(INTEGER.fullmatch(p) for p in params[1:3]):
            self.loops.append({names[0]: [str(v) for v in range(int(params[1]), int(params[2]))]})
        else:
            self.loops.append(dict.fromkeys(names))
        self.frames.append([])
        return [Out(kind="directive", header=" ".join([r.kind] + params), tags={"loop"})]

    on_foreach = on_concurrentloop = on_concurrentforeach = on_loop

    def on_endloop(self, r):
        if self.loops:
            self.loops.pop()
            self.frames.pop()
        return [Out(kind="directive", header="endloop", tags={"endloop"})]

    def on_continue(self, r, kept):
        if not self.frames:
            raise ParseError(f"line {r.line}: continue outside a loop")
        if not kept:
            guard = None
        elif len(kept) == 1 and "&&" not in kept[0][1]:
            guard = ("skipif " if kept[0][0] == "onlyif" else "onlyif ") + kept[0][1]
        else:
            self.custom(r.line, "`continue` under conditions the runner cannot negate")
            return []
        self.change(r.line, "`continue`: the rest of the loop body runs under the negated condition")
        self.frames[-1].append(guard)
        return []

    def on_halt(self, r):
        return [Out(kind="directive", header="halt")]

    def on_hash_threshold(self, r):
        self.change(r.line, "`hash-threshold`: dropped, the runner hashes exactly the results the file gives as hashes")
        return []

    def on_sleep(self, r):
        unit = SLEEP_UNITS.get(r.params[1], r.params[1])
        return [Out(kind="directive", header=f"sleep {r.params[0]}{unit}")]

    def on_tags(self, r):
        self.change(r.line, "`tags`: DuckDB's test selection, dropped")
        return []

    def on_reconnect(self, r):
        self.change(r.line, "`reconnect` restarts serened: every session is new afterwards, and our tables stay")
        return self.restart_records(0, "reconnect")

    def on_unzip(self, r):
        source = self.keywords(r.params[0], r.line)
        source = self.data_path(source) or source
        name = r.params[0].rsplit("/", 1)[-1][:-3]
        target = "${__TEST_DIR__}/" + name
        if len(r.params) > 1 and r.params[1] != "NULL":
            target = self.keywords(r.params[1], r.line)
        self.change(r.line, "`unzip` runs gzip")
        o = Out(kind="system", header="system ok", sql=f"gzip -dc {source} > {target}")
        o.tags.add("setup")
        return [o]

    def on_load(self, r):
        path = r.params[0] if r.params else ""
        mode = r.params[1].lower() if len(r.params) > 1 else "readwrite"
        mapped = self.keywords(path, r.line)
        if path and path != ":memory:" and (mode == "readonly" or not mapped.startswith("${__TEST_DIR__}")):
            self.drop(r.line, "opens a DuckDB database file")
            return []
        self.loaded = mapped if path and path != ":memory:" else None
        self.change(r.line, "`load`: serened keeps the test's database itself, dropped")
        return []

    def on_restart(self, r):
        if self.loaded is None:
            self.change(r.line, "`restart` of an in-memory database, dropped")
            return []
        self.change(r.line, "`restart` restarts serened: each connection opens a new session on its next record")
        return self.restart_records(0)

    def on_include(self, r):
        path = self.duckdb / r.params[0]
        try:
            included = parse_duckdb(path.read_text())
        except (OSError, ParseError) as e:
            self.drop(r.line, f"includes {r.params[0]}, which does not load: {e}")
            return []
        self.change(r.line, f"`include {r.params[0]}` is inlined")
        produced = []
        for inner in included:
            if inner.kind == "eof":
                continue
            got = self.record(inner)
            if self.stopped():
                return []
            for o in got:
                o.src = r.line
            produced += got
        return produced


def regroup(lines, ncols):
    if ncols <= 1 or not lines or all("\t" in line for line in lines) or len(lines) % ncols:
        return list(lines)
    return ["\t".join(lines[i:i + ncols]) for i in range(0, len(lines), ncols)]


def escape_value(value):
    if value.startswith("<REGEX>:") or value.startswith("<!REGEX>:"):
        return value
    return value.replace("\\", "\\\\")


def unescape_value(value):
    out = []
    i = 0
    while i < len(value):
        c = value[i]
        if c == "\\" and i + 1 < len(value):
            out.append({"\\": "\\", "n": "\n", "t": "\t", "r": "\r"}.get(value[i + 1], "\\" + value[i + 1]))
            i += 2
            continue
        out.append(c)
        i += 1
    return "".join(out)


def substitution_mode(outs, duck=False):
    needs = [n for o in outs if not skipped_by(o, duck) for n in [record_substitution(o, duck)] if n is not None]
    if True not in needs:
        return None
    return "toggle" if False in needs else "global"


def skipped_by(o, duck):
    return ("sdb-only" if duck else "duck-only") in o.tags


def record_sql(o, duck):
    return o.meta.get("duck_sql", o.sql) if duck else o.sql


def record_substitution(o, duck=False):
    if o.kind == "skip":
        return True if o.meta.get("subst") else None
    if o.kind not in RUNNABLE:
        return None
    if o.kind == "system" or "$RETRY_ATTEMPTS" in o.header:
        return True
    need = need_substitution(record_sql(o, duck))
    if o.results and o.results[0].startswith("<FILE>:") and "${" in o.results[0]:
        return True
    return need


def render(outs, names=True, exclude=frozenset(), top=True, duck=False, duck_values=False):
    lines, emitted = [], []
    mode = substitution_mode(outs, duck) if top else None
    if top and not names:
        lines += ["show-column-names false"] + (["control comparemode duckdb"] if duck_values else []) + [""]
        emitted.append(-1)
    if mode == "global":
        lines += ["control substitution on", ""]
        emitted.append(-1)
    active = mode == "global"
    for idx, o in enumerate(outs):
        if o.tags & exclude or skipped_by(o, duck):
            continue
        lines += o.comments
        if o.kind == "comment":
            lines.append("")
            continue
        need = record_substitution(o, duck)
        if mode == "toggle" and need is not None and need != active:
            lines += [f"control substitution {'on' if need else 'off'}", ""]
            emitted.append(-1)
            active = need
        lines += o.conditions
        if o.connection:
            lines.append(f"connection {o.connection}")
        lines.append(o.header)
        if o.kind in RUNNABLE:
            lines.append(record_sql(o, duck))
            if o.results is not None:
                lines.append("----")
                lines += o.results
        elif o.kind == "skip":
            if o.sql:
                lines.append(o.sql)
            lines += [""] + (o.results or [])
        lines.append("")
        if o.block:
            lines.append("")
        emitted.append(idx)
    while lines and lines[-1] == "":
        lines.pop()
    return "\n".join(lines) + "\n", emitted


@dataclass
class Slt:
    kind: str
    header: str = ""
    pre: list = field(default_factory=list)
    sql: str = ""
    results: list = None
    start: int = 0
    end: int = 0


ERROR_HEADERS = ("statement error", "statement maybe", "query error", "system error")


def parse_slt(text):
    lines = text.split("\n")
    if lines and lines[-1] == "":
        lines.pop()
    records = []
    i, n = 0, len(lines)
    while i < n:
        if not lines[i].strip() or lines[i].startswith("#"):
            i += 1
            continue
        rec = Slt(kind="directive", start=i + 1)
        while i < n and lines[i].split(" ", 1)[0] in ("skipif", "onlyif", "connection"):
            rec.pre.append(lines[i])
            i += 1
        rec.header = lines[i] if i < n else ""
        word = rec.header.split(" ", 1)[0]
        i += 1
        if word in RUNNABLE:
            rec.kind = word
            sql = []
            while i < n and lines[i] != "" and lines[i] != "----":
                sql.append(lines[i])
                i += 1
            rec.sql = "\n".join(sql)
            if i < n and lines[i] == "----":
                i += 1
                rec.results = []
                if rec.header.startswith(ERROR_HEADERS):
                    while i < n and not (lines[i] == "" and (i + 1 >= n or lines[i + 1] == "")):
                        rec.results.append(lines[i])
                        i += 1
                else:
                    while i < n and lines[i] != "":
                        rec.results.append(lines[i])
                        i += 1
        elif rec.header.split()[:2] == ["mode", "skip"]:
            rec.kind = "skip"
            depth, inner = 1, []
            while i < n:
                words = lines[i].split()[:2]
                if words == ["mode", "skip"]:
                    depth += 1
                elif words == ["mode", "unskip"]:
                    depth -= 1
                    if depth == 0:
                        break
                inner.append(lines[i])
                i += 1
            rec.sql = "\n".join(inner).strip("\n")
            if i < n:
                rec.results = [lines[i]]
                i += 1
        rec.end = i
        records.append(rec)
    return records


def outcome_class(rec):
    h = rec.header
    if h.startswith("statement maybe"):
        return "maybe"
    if h.startswith(ERROR_HEADERS):
        return "error"
    if rec.kind == "query":
        return "rows"
    return "ok"


def record_outcomes(in_text, out_text, failed_lines):
    ins = parse_slt(in_text)
    outs = parse_slt(out_text) if out_text is not None else None
    if outs is None or len(outs) != len(ins):
        return [("unknown" if r.kind in RUNNABLE else "n/a") for r in ins], ins, None
    result = []
    for a, b in zip(ins, outs):
        if a.kind not in RUNNABLE:
            result.append("n/a")
        elif any(a.start <= line <= a.end for line in failed_lines):
            result.append("fail")
        elif (a.header, a.pre, a.sql, a.results) == (b.header, b.pre, b.sql, b.results):
            result.append("same")
        elif outcome_class(a) == "maybe" or outcome_class(a) == outcome_class(b):
            result.append("fail" if lost_error(a, b) else "values")
        else:
            result.append("fail")
    return result, ins, outs


def error_text(rec):
    return " ".join([rec.header] + (rec.results or []))


def lost_error(want, got):
    if outcome_class(want) != "error" or outcome_class(got) != "error":
        return False
    kind = error_kind(error_text(got))
    return kind in MISSING_KINDS and error_kind(error_text(want)) != kind


def failed_record_lines(log, path):
    name = str(path)
    lines = set()
    for m in re.finditer(r"^\s*at (.+?):(\d+)\s*$", log, re.M):
        if m.group(1) == name or name.endswith(m.group(1)) or m.group(1).endswith(name):
            lines.add(int(m.group(2)))
    return lines


def expected_error(rec):
    words = rec.header.split(None, 2)
    if rec.kind not in RUNNABLE or words[:2] not in (["statement", "error"], ["query", "error"]):
        return None
    return (words[2].strip() if len(words) > 2 else "") or "\n".join(rec.results or []).strip("\n") or None


def error_mismatches(in_text, out_text, failed_lines=frozenset()):
    ins, outs = parse_slt(in_text), parse_slt(out_text)
    if len(ins) != len(outs):
        return set()
    found = set()
    for a, b in zip(ins, outs):
        if any(a.start <= line <= a.end for line in failed_lines):
            break
        if a.kind not in RUNNABLE or (a.header, a.pre, a.sql, a.results) == (b.header, b.pre, b.sql, b.results):
            continue
        error = expected_error(a)
        if not error or outcome_class(b) != "error" or (a.pre, a.sql) != (b.pre, b.sql) or \
                CONNECTION_LOST.search(error_text(b)):
            break
        found.add((a.sql, error))
    return found


def relax_errors(text, relaxed, duck):
    lines = text.split("\n")
    applied = set()
    for rec in reversed(parse_slt(text)):
        key = (rec.sql, expected_error(rec))
        if key not in relaxed or (duck and "onlyif duckdb" in rec.pre):
            continue
        applied.add(key)
        marker = RELAXED_ERROR + key[1].replace("\n", "\\n")
        bare = rec.pre + [" ".join(rec.header.split()[:2])] + rec.sql.split("\n")
        if duck and "skipif duckdb" not in rec.pre:
            own = ["onlyif duckdb"] + lines[rec.start - 1:rec.end] + ([""] if rec.results is not None else [])
            lines[rec.start - 1:rec.end] = own + ["", marker, "skipif duckdb"] + bare
        else:
            lines[rec.start - 1:rec.end] = [marker] + bare
    return "\n".join(lines), applied


def split_skip(text):
    m = ISSUE_SKIP.match(text)
    return (m.group(0), text[m.end():]) if m else ("", text)


def relaxed_set(entry):
    return {(r["sql"], r["error"]) for r in entry.get("relaxed", [])}


def relax_files(manifest, root, ran):
    files = 0
    for rel, entry in sorted(manifest["files"].items()):
        parts = [p for p in entry.get("parts", []) if p["dest"] != "pg"]
        found = relaxed_set(entry)
        for part in parts:
            if part["path"] in ran:
                out_text, failed_lines = ran[part["path"]]
                found |= error_mismatches(split_skip(read_text(root / SQLLOGIC / part["path"]))[1], out_text,
                                          failed_lines)
        new = found - relaxed_set(entry)
        if not new:
            continue
        applied = relaxed_set(entry)
        for part in parts:
            file = root / SQLLOGIC / part["path"]
            skip, body = split_skip(read_text(file))
            text, done = relax_errors(body, new, part["dest"] == "duck")
            write_text(file, skip + text)
            applied |= done
        entry["relaxed"] = [{"sql": s, "error": e} for s, e in sorted(applied)]
        files += 1
    return files


def to_number(text):
    t = text.strip().lower()
    if t in ("inf", "+inf", "infinity", "+infinity"):
        return math.inf
    if t in ("-inf", "-infinity"):
        return -math.inf
    if t in ("nan", "-nan", "+nan"):
        return math.nan
    if NUMBER.fullmatch(t):
        return float(t)
    return None


def same_atom(duck, ours):
    if duck == ours:
        return True
    if ours in ("t", "f"):
        return {"true": "t", "false": "f", "1": "t", "0": "f"}.get(duck.lower()) == ours
    a, b = to_number(duck), to_number(ours)
    if a is not None and b is not None:
        if INTEGER.fullmatch(duck.strip()) and INTEGER.fullmatch(ours.strip()):
            return int(duck) == int(ours)
        if math.isnan(a) or math.isnan(b):
            return math.isnan(a) and math.isnan(b)
        if math.isinf(a) or math.isinf(b):
            return a == b
        return abs(b - a) <= abs(a) * 0.01 + 1e-8
    if INTERVAL.fullmatch(duck) and re.sub(r"\bmonth(s?)\b", lambda m: "mon" + m.group(1), duck) == ours:
        return True
    if ours.startswith("\\x") and re.fullmatch(r"\\x[0-9a-f]*", ours):
        blob = duck_blob_hex(duck)
        return blob is not None and blob == ours[2:]
    return False


def duck_blob_hex(text):
    out = bytearray()
    i = 0
    while i < len(text):
        if text.startswith("\\x", i) and re.fullmatch(r"[0-9A-Fa-f]{2}", text[i + 2:i + 4]):
            out.append(int(text[i + 2:i + 4], 16))
            i += 4
            continue
        out += text[i].encode()
        i += 1
    return out.hex()


def parse_duck_nested(text):
    pos = 0

    def atom(stops):
        nonlocal pos
        if text.startswith("'", pos):
            end = pos + 1
            chars = []
            while end < len(text):
                if text[end] == "'" and text.startswith("''", end):
                    chars.append("'")
                    end += 2
                    continue
                if text[end] == "'":
                    break
                chars.append(text[end])
                end += 1
            pos = end + 1
            return ("atom", "".join(chars))
        start = pos
        while pos < len(text) and not (text[pos] in stops and (text[pos] != "," or text.startswith(", ", pos))):
            pos += 1
        value = text[start:pos]
        if "," in value:
            raise ValueError
        return ("null",) if value == "NULL" else ("atom", value)

    def value(stops):
        nonlocal pos
        if text.startswith("[", pos):
            pos += 1
            items = []
            while not text.startswith("]", pos):
                items.append(value(",]"))
                if text.startswith(", ", pos):
                    pos += 2
                elif not text.startswith("]", pos):
                    raise ValueError
            pos += 1
            return ("list", items)
        if text.startswith("{", pos):
            pos += 1
            struct = text.startswith("'", pos) or text.startswith("}", pos)
            items = []
            while not text.startswith("}", pos):
                if struct:
                    key = atom(":")
                    if not text.startswith(": ", pos):
                        raise ValueError
                    pos += 2
                else:
                    key = value("=")
                    if not text.startswith("=", pos):
                        raise ValueError
                    pos += 1
                items.append((key, value(",}")))
                if text.startswith(", ", pos):
                    pos += 2
                elif not text.startswith("}", pos):
                    raise ValueError
            pos += 1
            return ("struct" if struct else "map", items)
        return atom(stops)

    try:
        node = value("")
    except (ValueError, IndexError):
        return None
    return node if pos == len(text) and node[0] in ("list", "struct", "map") else None


def split_pg(text, open_, close):
    if len(text) < 2 or text[0] != open_ or text[-1] != close:
        return None
    body = text[1:-1]
    if body == "":
        return [] if open_ == "{" else [None]
    items, cur, quoted, depth, i, was_quoted = [], [], False, 0, 0, False
    while i < len(body):
        c = body[i]
        if quoted:
            if c == "\\" and i + 1 < len(body):
                cur.append(body[i + 1])
                i += 2
                continue
            if c == '"' and body.startswith('""', i) and open_ == "(":
                cur.append('"')
                i += 2
                continue
            if c == '"':
                quoted = False
            else:
                cur.append(c)
        elif c == '"':
            quoted = was_quoted = True
        elif c in "{(":
            depth += 1
            cur.append(c)
        elif c in "})":
            depth -= 1
            cur.append(c)
        elif c == "," and depth == 0:
            items.append((("".join(cur)), was_quoted))
            cur, was_quoted = [], False
        else:
            cur.append(c)
        i += 1
    items.append(("".join(cur), was_quoted))
    if open_ == "{":
        return [None if (v == "NULL" and not q) else v for v, q in items]
    return [None if (v == "" and not q) else v for v, q in items]


def same_node(node, ours):
    if node[0] == "null":
        return ours is None
    if ours is None:
        return False
    if node[0] == "atom":
        return same_atom(node[1], ours)
    if node[0] == "list":
        items = split_pg(ours, "{", "}")
        return items is not None and len(items) == len(node[1]) and all(
            same_node(n, x) for n, x in zip(node[1], items))
    if node[0] == "struct":
        fields = split_pg(ours, "(", ")")
        return fields is not None and len(fields) == len(node[1]) and all(
            same_node(v, x) for (_, v), x in zip(node[1], fields))
    items = split_pg(ours, "{", "}")
    if items is None or len(items) != len(node[1]):
        return False
    for (k, v), item in zip(node[1], items):
        pair = split_pg(item, "(", ")") if item else None
        if not pair or len(pair) != 2 or not same_node(k, pair[0]) or not same_node(v, pair[1]):
            return False
    return True


def same_value(duck, ours):
    plain = unescape_value(ours)
    if duck == plain or duck == ours:
        return True
    if duck.startswith(("<REGEX>:", "<!REGEX>:")):
        negative = duck.startswith("<!")
        try:
            matched = re.fullmatch(duck.split(":", 1)[1], plain, re.S) is not None
        except re.error:
            return False
        return matched != negative
    if "<slt:ignore>" in duck:
        parts = [re.escape(p) for p in duck.split("<slt:ignore>")]
        return re.fullmatch(".*".join(parts), plain, re.S) is not None
    if duck == "NULL" or plain == "NULL":
        return False
    node = parse_duck_nested(duck)
    if node:
        return same_node(node, plain)
    return same_atom(duck, plain)


def pg_quote(text, kind):
    if text is None:
        return "NULL" if kind == "array" else ""
    special = '{},"\\' if kind == "array" else '(),"\\'
    if text == "" or any(c in special or c.isspace() for c in text) or (kind == "array" and text.upper() == "NULL"):
        if kind == "array":
            return '"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"'
        return '"' + text.replace("\\", "\\\\").replace('"', '""') + '"'
    return text


def node_to_ours(node):
    if node[0] == "null":
        return None
    if node[0] == "atom":
        return atom_to_ours(node[1])
    if node[0] == "list":
        return "{" + ",".join(node_to_ours(n) if n[0] in ("list", "map") else pg_quote(node_to_ours(n), "array")
                              for n in node[1]) + "}"
    if node[0] == "struct":
        return "(" + ",".join(pg_quote(node_to_ours(v), "record") for _, v in node[1]) + ")"
    pairs = ["(" + pg_quote(node_to_ours(k), "record") + "," + pg_quote(node_to_ours(v), "record") + ")"
             for k, v in node[1]]
    return "{" + ",".join(pg_quote(p, "array") for p in pairs) + "}"


def atom_to_ours(value):
    low = value.lower()
    if low in ("true", "false"):
        return low[0]
    if low in ("inf", "+inf", "infinity"):
        return "Infinity"
    if low in ("-inf", "-infinity"):
        return "-Infinity"
    if low == "nan":
        return "NaN"
    if INTERVAL.fullmatch(value):
        return re.sub(r"\bmonth(s?)\b", lambda m: "mon" + m.group(1), value)
    return value


def value_to_ours(value):
    if value in ("NULL", "(empty)") or value.startswith(("<REGEX>:", "<!REGEX>:")) or "<slt:ignore>" in value:
        return value
    node = parse_duck_nested(value)
    text = node_to_ours(node) if node else atom_to_ours(value)
    return "NULL" if text is None else escape_value(text)


def source_to_ours(value):
    if value.startswith(("<REGEX>:", "<!REGEX>:")):
        return value
    return value_to_ours(unescape_value(value))


def test_files(duckdb):
    root = duckdb / "test"
    return sorted(p for p in root.rglob("*") if p.is_file() and p.suffix in TEST_SUFFIXES)


def source_rel(name):
    return name.removeprefix("test/").removeprefix("sql/")


def source_bytes(duckdb, rel):
    path = duckdb / "test" / "sql" / rel
    return (path if path.exists() else duckdb / "test" / rel).read_bytes()


def blob_id(data):
    return hashlib.sha1(b"blob %d\0" % len(data) + data).hexdigest()


def convert_file(duckdb, rel, data=None):
    conv = Converter(duckdb, rel)
    if conv.out.rule == "drop":
        conv.drop(0, conv.out.reason)
        return conv.out
    try:
        text = (source_bytes(duckdb, rel) if data is None else data).decode()
    except UnicodeDecodeError:
        conv.custom(0, "holds bytes that are not UTF-8, which the runner does not read")
        return conv.out
    try:
        conv.convert(parse_duckdb(text))
    except (ParseError, IndexError, ValueError) as e:
        conv.custom(0, f"does not convert: {e}")
    return conv.out


def write_text(path, text):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, errors="surrogateescape")


def read_text(path):
    return path.read_text(errors="surrogateescape")


def load_json(path, default=None):
    return json.loads(path.read_text()) if path.exists() else default


def save_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=1, sort_keys=True) + "\n")


def meta(work):
    return load_json(work / "meta.json")


def save_meta(work, duckdb):
    save_json(work / "meta.json", {"duckdb": str(duckdb), "commit": upstream_commit(duckdb),
                                   "serened_duckdb": str(SERENED_DUCKDB), "duckdb_core": str(DUCKDB_CORE),
                                   "source": SOURCE})


def use_source(name):
    global SOURCE, DATA, DEST
    SOURCE, DATA = name, "${TEST_RESOURCES}/" + name
    if name != "duckdb":
        DEST = {"pg": f"any/pg/{name}", "duck": f"any/duck/{name}", "sdb": f"sdb/duck/{name}",
                "recovery": f"recovery/{name}"}


def resources_of(args, root):
    resources = args.resources.resolve() if args.resources else root / RESOURCES
    if (resources / ".git").exists() and subprocess.run(
            ["git", "-C", str(resources), "config", "core.sparseCheckout"], capture_output=True,
            text=True).stdout.strip() == "true":
        sys.exit(f"{resources} has only the directories test.py needed: run git -C {resources} sparse-checkout disable")
    return resources


def manifest_path(args, root):
    return resources_of(args, root) / f"{SOURCE}_import.json"


def converted_all(work):
    duckdb = Path(meta(work)["duckdb"])
    return duckdb, load_json(work / "converted.json")


def git_out(repo, *args):
    done = subprocess.run(["git", "-C", str(repo), *args], capture_output=True)
    return done.stdout.decode().strip() if done.returncode == 0 else None


def upstream_commit(duckdb):
    top = git_out(duckdb, "rev-parse", "--show-toplevel")
    return git_out(duckdb, "rev-parse", "HEAD") if top and Path(top).resolve() == duckdb.resolve() else None


def all_rels(duckdb):
    rels = [source_rel(p.relative_to(duckdb).as_posix()) for p in test_files(duckdb)]
    clashes = sorted(r for r, n in collections.Counter(rels).items() if n > 1)
    if clashes:
        raise SystemExit("test/sql and test/ both hold " + ", ".join(clashes))
    return rels


def convert(work, duckdb, rels=None):
    converted = load_json(work / "converted.json", {}) if rels is not None else {}
    if rels is None:
        rels = all_rels(duckdb)
        if (work / "converted").exists():
            shutil.rmtree(work / "converted")
    for rel in rels:
        data = source_bytes(duckdb, rel)
        conv = convert_file(duckdb, rel, data)
        converted[rel] = {"rule": conv.rule, "area": conv.area, "reason": conv.reason, "changes": conv.changes,
                          "features": sorted(conv.features), "data": sorted(conv.data),
                          "persistent": conv.persistent, "isolated": conv.isolated, "databases": conv.databases,
                          "isolation": conv.isolation, "services": conv.services, "missing": conv.missing,
                          "drop": conv.drop,
                          "custom": conv.custom,
                          "explain": any("explain" in o.tags for o in conv.records), "blob": blob_id(data)}
        if not conv.drop and not conv.custom:
            write_text(work / "converted" / rel, render(conv.records)[0])
    save_meta(work, duckdb)
    save_json(work / "converted.json", converted)
    counts = collections.Counter("drop" if converted[r]["drop"] else "custom" if converted[r]["custom"]
                                 else converted[r]["rule"] for r in rels)
    print(f"{len(rels)} files: " + ", ".join(f"{v} {k}" for k, v in counts.most_common()))


def convert_cmd(args):
    duckdb = args.duckdb.resolve()
    convert(args.work.resolve(), duckdb, [r for r in all_rels(duckdb) if selected(args, r)] if args.only else None)


def engine_args(args, engine):
    text = {"pg": args.pg, "duck": args.duck}.get(engine) or ""
    return shlex.split(text)


def link_to(path, target):
    if path.is_symlink() and path.readlink() != target:
        path.unlink()
    if path.exists():
        return False
    path.parent.mkdir(parents=True, exist_ok=True)
    path.symlink_to(target)
    return True


def runner_env(args, work):
    env = dict(os.environ)
    resources = work / "resources"
    link_to(resources / SOURCE, Path(meta(work)["duckdb"]))
    env["TEST_RESOURCES"] = str(resources)
    return env


def run_one(cmd, env, log, timeout, check=None):
    start = time.monotonic()
    log.parent.mkdir(parents=True, exist_ok=True)
    check_log(log).unlink(missing_ok=True)
    status = {}
    for key, command, path in (("rc", cmd, log), ("check_rc", check, check_log(log))):
        if not command or status.get("rc") == "timeout":
            continue
        with open(path, "w") as fh:
            try:
                status[key] = subprocess.run(command, stdout=fh, stderr=subprocess.STDOUT, env=env, timeout=timeout,
                                             cwd=ROOT / SQLLOGIC).returncode
            except subprocess.TimeoutExpired:
                status[key] = "timeout"
    return {**status, "seconds": round(time.monotonic() - start, 2)}


def check_log(log):
    return log.with_name(log.name + ".extended")


def check_failures(log, path, in_text, out_text):
    extended = check_log(log)
    if not extended.is_file():
        return set()
    lines = failed_record_lines(read_text(extended), path)
    if not lines:
        return set()
    ins, outs = parse_slt(in_text), parse_slt(out_text)
    if len(ins) != len(outs):
        return {r.start for r in ins if r.kind in RUNNABLE}
    return {a.start for a, b in zip(ins, outs) if any(b.start <= line <= b.end for line in lines)}


def extended_args(args):
    words = shlex.split(args.pg)
    at = words.index("--engine") if "--engine" in words else len(words)
    return words[:at] + ["--engine", "postgres-extended"] + words[at + 2:]


def run_engine(args, work, engine, jobs_in):
    env = runner_env(args, work)
    names = "true" if engine == "pg" else "false"
    common = [str(args.runner), "--jobs", "1", "--shutdown-timeout", "30", "--show-column-names", names, "--color",
              "never"]
    base = common[:3] + ["--override"] + common[3:] + engine_args(args, engine)
    check = common + extended_args(args) if engine == "pg" else None
    status = {}
    with concurrent.futures.ThreadPoolExecutor(args.jobs) as pool:
        futures = {}
        for key, path, log in jobs_in:
            futures[pool.submit(run_one, base[:1] + [str(path)] + base[1:], env, log, args.timeout,
                                check and check[:1] + [str(path)] + check[1:])] = key
        for done, future in enumerate(concurrent.futures.as_completed(futures), 1):
            status[futures[future]] = future.result()
            if done % 500 == 0:
                print(f"{engine}: {done}/{len(futures)}", flush=True)
    return status


def reference_input(work, duckdb, rel, engine):
    conv = convert_file(duckdb, rel)
    text, emitted = reference_text(conv.records, engine)
    return conv, text, emitted


def reference_text(outs, engine):
    return render(outs, names=engine == "pg", exclude={"restart"}, duck=engine == "duck")


def selected(args, rel):
    if args.rels is not None:
        return rel in args.rels
    return not args.only or any(fnmatch.fnmatch(rel, p) for p in args.only)


def reference(args):
    work = args.work.resolve()
    duckdb, manifest = converted_all(work)
    engine = args.engine
    root = work / "ref" / engine
    partial = args.only or args.changed or args.rels is not None
    if root.exists() and not partial:
        shutil.rmtree(root)
    status = load_json(root / "status.json", {}) if partial else {}
    jobs = []
    for rel, entry in sorted(manifest.items()):
        if entry["drop"] or entry["custom"] or not selected(args, rel):
            continue
        if not runs_on(entry, engine):
            continue
        _, text, _ = reference_input(work, duckdb, rel, engine)
        if args.changed and rel in status and (root / "in" / rel).exists() and read_text(root / "in" / rel) == text:
            continue
        write_text(root / "in" / rel, text)
        write_text(root / "out" / rel, text)
        jobs.append((rel, root / "out" / rel, root / "log" / (rel + ".log")))
    ran = run_engine(args, work, engine, jobs)
    status.update(ran)
    save_json(root / "status.json", status)
    rcs = collections.Counter(str(s["rc"]) for s in ran.values())
    print(f"{engine}: {len(ran)} files run, rc " + ", ".join(f"{k}: {v}" for k, v in rcs.most_common()))


def runs_on(entry, engine):
    if entry.get("services") or entry.get("missing"):
        return False
    return engine == "duck" or not (entry["persistent"] or entry["isolated"]) and "pg" in entry["rule"].split()


def dest_rel(rel, entry, rels):
    path = Path(rel)
    stem = path.stem
    named = next((s for s in sorted(SERVICE_NAMES, key=len, reverse=True) if stem.endswith(s)), None)
    if named:
        stem = named[1:] + "_" + stem[:-len(named)]
    if not entry.get("services"):
        return str(path.with_name(stem + path.suffix))
    if path.suffix == ".test_slow" and str(path.with_suffix(".test")) in rels:
        stem += "_slow"
    return str(path.with_name(stem + SERVICE_SUFFIXES[entry["services"][0]] + ".test_slow"))


def load_reference(work, engine, rel):
    root = work / "ref" / engine
    status = load_json(root / "status.json", {}).get(rel)
    return load_run(root, rel, status) if status else None


def load_run(root, rel, status):
    in_text = read_text(root / "in" / rel)
    out_text = read_text(root / "out" / rel)
    log = read_text(root / "log" / (rel + ".log"))
    complete = status["rc"] == 0 or (status["rc"] != "timeout" and "left as they are" in log)
    failed = failed_record_lines(log, root / "out" / rel) | check_failures(root / "log" / (rel + ".log"),
                                                                          root / "out" / rel, in_text, out_text)
    outcomes, ins, outs = record_outcomes(in_text, out_text if complete else None, failed)
    return {"status": status, "outcomes": outcomes, "ins": ins, "outs": outs, "in_text": in_text,
            "out_text": out_text, "complete": complete}


def run_text(args, work, engine, root, rel, text):
    write_text(root / "in" / rel, text)
    write_text(root / "out" / rel, text)
    status = run_engine(args, work, engine, [(rel, root / "out" / rel, root / "log" / (rel + ".log"))])
    return load_run(root, rel, status[rel])


def by_record(ref, emitted):
    if ref is None:
        return {}
    mapping = {}
    for i, idx in enumerate(emitted):
        if idx >= 0 and i < len(ref["outcomes"]):
            mapping[idx] = (ref["outcomes"][i], ref["outs"][i] if ref["outs"] else None)
    return mapping


def supported(mapping, indices):
    return all(mapping.get(i, ("unknown",))[0] in ("same", "values", "n/a") for i in indices)


def sections(outs):
    result, current, depth, checked = [], [], 0, False
    for i, o in enumerate(outs):
        boundary = depth == 0 and current and not all("inserted" in outs[k].tags for k in current) and (
            (o.comments and any(c.strip() for c in o.comments))
            or (checked and o.kind == "statement" and "setup" in o.tags and SCENARIO.match(o.sql)))
        if boundary:
            result.append(current)
            current, checked = [], False
        current.append(i)
        if "loop" in o.tags:
            depth += 1
        elif "endloop" in o.tags:
            depth -= 1
        elif o.kind == "query" or (o.kind == "statement" and "setup" not in o.tags):
            checked = True
    if current:
        result.append(current)
    return result


def checks(outs, indices):
    return sum(1 for i in indices if outs[i].kind == "query" or
               (outs[i].kind == "statement" and "setup" not in outs[i].tags))


def sdb_values(outs, duck_map):
    result = []
    for i, o in enumerate(outs):
        if o.kind != "query" or o.results is None or o.tags & {"hash", "file", "regex"} or not o.meta.get("source"):
            result.append(o)
            continue
        source = [v for row in regroup(o.meta["source"], o.meta["ncols"]) for v in row.split("\t")]
        duck = duck_map.get(i)
        rows = None
        if duck and duck[1] is not None and duck[1].kind == "query" and duck[1].results is not None and \
                not duck[1].header.startswith("query error"):
            values = [v for row in duck[1].results for v in row.split("\t")]
            if len(values) == len(source) and all(same_value(s, d) for s, d in zip(source, values)):
                rows = duck[1].results
        if rows is None:
            rows = ["\t".join(source_to_ours(v) for v in row.split("\t")) for row in o.results]
        result.append(Out(**{**o.__dict__, "results": rows, "tags": set(o.tags), "meta": dict(o.meta)}))
    return result


def differences(outs, mapping, names):
    found = []
    for i, o in enumerate(outs):
        got = mapping.get(i)
        if not got or got[0] != "values" or got[1] is None or "file" in o.tags:
            continue
        ref = got[1]
        entry = {"line": o.src, "sql": o.sql.split("\n")[0][:120]}
        if o.kind == "query" and ref.kind == "query" and not ref.header.startswith("query error"):
            if o.results and "hash" in o.tags:
                entry.update(kind="hash", source=o.results[:1], reference=(ref.results or [])[:1])
                found.append(entry)
                continue
            rows = ref.results[1:] if names and ref.results else (ref.results or [])
            source = [v for row in regroup(o.meta.get("source") or [], o.meta.get("ncols", 1))
                      for v in row.split("\t")]
            values = [v for row in rows for v in row.split("\t")]
            if len(source) == len(values) and all(same_value(s, v) for s, v in zip(source, values)):
                continue
            if o.meta.get("sort") != "nosort" and len(source) == len(values) and \
                    same_multiset(source, values):
                continue
            entry.update(kind="values", source=(o.meta.get("source") or [])[:6], reference=rows[:6])
        elif o.kind == "statement" and o.header.startswith("statement count"):
            entry.update(kind="count", source=[o.header], reference=[ref.header])
        else:
            entry.update(kind="error", source=[o.header] + (o.results or [])[:3],
                         reference=[ref.header] + (ref.results or [])[:3])
        found.append(entry)
    return found


def same_multiset(source, values):
    left = list(values)
    for s in source:
        for j, v in enumerate(left):
            if same_value(s, v):
                del left[j]
                break
        else:
            return False
    return True


def finalize_reference(in_text, text, work):
    text = tolerate_float_noise(in_text, text)
    resources = str(work / "resources" / SOURCE)
    real = str(Path(meta(work)["duckdb"]))
    for prefix in (resources + "/", real + "/"):
        text = text.replace(prefix, "<slt:ignore>")
    text = STACK_TRACE.sub(r"\1<slt:ignore>\n", text)
    home = [str(Path.home())] if len(Path.home().parts) > 2 else []
    roots = sorted({*home, str(work.resolve()), real, tempfile.gettempdir()}, key=len, reverse=True)
    text = re.sub("(?:" + "|".join(map(re.escape, roots)) + r")(?:/[^\s'\"]*|\.\.\.)?", "<slt:ignore>", text)
    return shorten_errors(cut_path_contexts(cut_machine_paths(text, [resources, *roots])))


GENERIC_PATH_PARTS = frozenset(("home", "tmp", "usr", "opt", "var", "src", "data", "test", "tests", "sql", "core",
                                "resources", "duckdb"))
PATH_RUN = re.compile(r"[^\s'\"<>]+")
PATH_PART = re.compile(r"[^/,]+")


def machine_stretch(tokens, parts):
    best = None
    for i in range(len(tokens)):
        for j in range(len(parts)):
            k = 0
            while i + k < len(tokens) and j + k < len(parts):
                token, part = tokens[i + k][2], parts[j + k]
                cut_left = i + k == 0 and part.endswith(token)
                cut_right = i + k == len(tokens) - 1 and part.startswith(token)
                if token != part and not cut_left and not cut_right:
                    break
                k += 1
            if k >= 2 and any(p not in GENERIC_PATH_PARTS for p in parts[j:j + k]) and \
                    (best is None or k > best[1] - best[0]):
                best = (i, i + k)
    return best


def cut_machine_paths(text, roots):
    rooted = [[p for p in Path(r).parts if p != "/"] for r in roots]

    def cut(m):
        run = m.group(0)
        tokens = [(t.start(), t.end(), t.group(0)) for t in PATH_PART.finditer(run)]
        spans = [s for s in (machine_stretch(tokens, parts) for parts in rooted) if s]
        if not spans:
            return run
        first, last = max(spans, key=lambda s: s[1] - s[0])
        start = tokens[first - 1][1] if first else 0
        end = tokens[last][0] if last < len(tokens) else len(run)
        return run[:start] + "<slt:ignore>" + run[end:]

    previous = None
    while previous != text:
        previous, text = text, PATH_RUN.sub(cut, text)
    return re.sub(r"(?:<slt:ignore>)+", "<slt:ignore>", text)


def cut_path_contexts(text):
    lines = text.split("\n")
    for rec in reversed(parse_slt(text)):
        if not rec.results or not rec.header.startswith(ERROR_HEADERS):
            continue
        first = rec.end - len(rec.results)
        at = next((k for k, line in enumerate(rec.results) if PATH_CONTEXT.match(line)), None)
        if at is not None:
            lines[first + at:rec.end] = ["<slt:ignore>"]
    return "\n".join(lines)


def float_noise(want, got):
    if want is None or got is None or len(want) != len(got):
        return False
    noise = False
    for a, b in zip(want, got):
        xs, ys = a.split("\t"), b.split("\t")
        if len(xs) != len(ys):
            return False
        for x, y in zip(xs, ys):
            if x == y:
                continue
            fx, fy = to_number(x), to_number(y)
            if fx is None or fy is None or not (math.isfinite(fx) and math.isfinite(fy)) or \
                    abs(fx - fy) > FLOAT_NOISE_ULPS * math.ulp(max(abs(fx), abs(fy))):
                return False
            noise = noise or fx != fy
    return noise


def tolerate_float_noise(in_text, out_text):
    ins, outs = parse_slt(in_text), parse_slt(out_text)
    if len(ins) != len(outs):
        return out_text
    lines = out_text.split("\n")
    for want, got in reversed(list(zip(ins, outs))):
        if want.kind == "query" and got.kind == "query" and float_noise(want.results, got.results):
            lines[got.end:got.end] = ["", "control comparemode exact"]
            lines[got.start - 1:got.start - 1] = ["control comparemode duckdb", ""]
    return "\n".join(lines).replace("control comparemode exact\n\ncontrol comparemode duckdb\n\n", "")


LONG_ERROR_LINE = 1000


def shorten_errors(text):
    lines = text.split("\n")
    start = 0
    for i, line in enumerate(lines + [""]):
        if line.strip():
            continue
        record = lines[start:i]
        header = next((h for h in record if not h.startswith(("#", "skipif", "onlyif"))), "")
        if header.startswith(("statement error", "query error")) and "----" in record:
            for j in range(start + record.index("----") + 1, i):
                if len(lines[j]) > LONG_ERROR_LINE:
                    lines[j] = lines[j][:200] + "<slt:ignore>" + lines[j][-50:]
        start = i + 1
    return "\n".join(lines)


def place(args):
    work = args.work.resolve()
    duckdb, manifest = converted_all(work)
    placed_root = work / "placed"
    partial = args.only or args.rels is not None
    placement = load_json(work / "placement.json", {}) if partial else {}
    if not partial and placed_root.exists():
        shutil.rmtree(placed_root)
    verify = []
    pending = {}
    stale = []
    for rel, entry in sorted(manifest.items()):
        if not selected(args, rel):
            continue
        for part in placement.pop(rel, {}).get("parts", []):
            (placed_root / part["path"]).unlink(missing_ok=True)
        if entry["drop"] or entry["custom"]:
            continue
        conv = convert_file(duckdb, rel)
        outs = conv.records
        out_rel = dest_rel(rel, entry, manifest)
        refs = {}
        for engine in ("pg", "duck"):
            ref = load_reference(work, engine, rel) if runs_on(entry, engine) else None
            if ref is not None:
                _, text, emitted = reference_input(work, duckdb, rel, engine)
                if text != ref["in_text"]:
                    stale.append(f"{engine}:{rel}")
                    continue
                refs[engine] = (ref, by_record(ref, emitted))
        allowed = [d for d in entry["rule"].split() if d in ("pg", "duck")]
        explain = {i for i, o in enumerate(outs) if "explain" in o.tags}
        listing = {i for i, o in enumerate(outs) if "listing" in o.tags}
        runnable = [i for i, o in enumerate(outs) if o.kind in RUNNABLE]
        duck_map = refs.get("duck", (None, {}))[1]
        result = {"parts": [], "differences": {}}
        if entry["persistent"] or entry["isolated"]:
            result["parts"].append(write_part(work, "recovery", out_rel, sdb_values(outs, duck_map)))
            result["why"] = "persistence across a restart" if entry["persistent"] else \
                entry["isolation"] if entry.get("isolation") else \
                "creates databases, which are server-wide: a server of its own" if entry.get("databases") else \
                "changes a server-wide setting: a server of its own"
            placement[rel] = result
            continue
        whole = next((d for d in allowed if d in refs and refs[d][0]["complete"] and not explain | listing
                      and supported(refs[d][1], runnable)), None)
        if whole:
            text = finalize_reference(refs[whole][0]["in_text"], refs[whole][0]["out_text"], work)
            path = placed_root / DEST[whole] / out_rel
            write_text(path, text)
            result["parts"].append({"dest": whole, "path": str(path.relative_to(placed_root))})
            result["why"] = f"the whole file runs on {'PostgreSQL 18' if whole == 'pg' else 'DuckDB 2.0.1'}"
            result["differences"][whole] = differences(outs, refs[whole][1], whole == "pg")
            placement[rel] = result
            continue
        split = plan_split(outs, allowed, refs, explain, listing)
        if split:
            pending[rel] = (outs, split, refs, result, out_rel)
            for dest, indices in split.items():
                if dest in ("pg", "duck"):
                    text, emitted = render(described(outs, indices, [outs[i] for i in indices]), names=dest == "pg")
                    path = work / "parts" / dest / "out" / rel
                    write_text(work / "parts" / dest / "in" / rel, text)
                    write_text(path, text)
                    verify.append((dest, rel, path, emitted, indices))
            continue
        result["parts"].append(write_part(work, "recovery" if listing else "sdb", out_rel, sdb_values(outs, duck_map)))
        result["why"] = f"{LISTING}, which is server-wide in serened: a server of its own" if listing else \
            why_sdb(entry, refs, allowed, explain)
        placement[rel] = result
    verified = {}
    for dest in ("pg", "duck"):
        jobs = [(rel, path, work / "parts" / dest / "log" / (rel + ".log")) for d, rel, path, _, _ in verify
                if d == dest]
        if jobs:
            status = run_engine(args, work, dest, jobs)
            for d, rel, path, emitted, indices in verify:
                if d != dest:
                    continue
                log = read_text(work / "parts" / dest / "log" / (rel + ".log"))
                in_text = read_text(work / "parts" / dest / "in" / rel)
                out_text = read_text(path)
                ok = status[rel]["rc"] == 0
                failed = failed_record_lines(log, path) | check_failures(
                    work / "parts" / dest / "log" / (rel + ".log"), path, in_text, out_text)
                outcomes, _, _ = record_outcomes(in_text, out_text if ok else None, failed)
                verified[(dest, rel)] = ok and all(o in ("same", "values", "n/a") for o in outcomes)
    for rel, (outs, split, refs, result, out_rel) in pending.items():
        duck_map = refs.get("duck", (None, {}))[1]
        if all(verified.get((d, rel), True) for d in split):
            for dest, indices in split.items():
                if dest in ("pg", "duck"):
                    text = finalize_reference(read_text(work / "parts" / dest / "in" / rel),
                                              read_text(work / "parts" / dest / "out" / rel), work)
                    path = placed_root / DEST[dest] / out_rel
                    write_text(path, text)
                    result["parts"].append({"dest": dest, "path": str(path.relative_to(placed_root)),
                                            "lines": line_ranges(outs, indices)})
                    subset = {k: v for k, v in refs[dest][1].items() if k in set(indices)}
                    result["differences"][dest] = differences(outs, subset, dest == "pg")
                else:
                    part = sdb_values([outs[i] for i in indices],
                                      {indices.index(k): v for k, v in duck_map.items() if k in indices})
                    written = write_part(work, dest, out_rel, described(outs, indices, part))
                    written["lines"] = line_ranges(outs, indices)
                    result["parts"].append(written)
            result["why"] = "split: " + ", ".join(f"{d} {len(i)} records" for d, i in split.items())
        else:
            failed = [d for d in split if not verified.get((d, rel), True)]
            dest = "recovery" if "recovery" in split else "sdb"
            result["parts"].append(write_part(work, dest, out_rel, sdb_values(outs, duck_map)))
            result["why"] = f"a split part fails on its reference ({', '.join(failed)}): whole file in {dest}"
        placement[rel] = result
    save_json(work / "placement.json", placement)
    counts = collections.Counter("+".join(sorted(p["dest"] for p in r["parts"])) for r in placement.values())
    print(f"{len(placement)} files placed: " + ", ".join(f"{v} {k}" for k, v in counts.most_common()))
    if stale:
        print(f"{len(stale)} reference runs are stale, rerun them: " + " ".join(stale[:20]))


def described(outs, indices, part):
    desc = [c for c in outs[0].comments if c.startswith("# description:")] if 0 not in indices else []
    return ([Out(kind="comment", comments=desc)] if desc else []) + part


def line_ranges(outs, indices):
    chosen = set(indices)
    ranges, joined = [], False
    for i, o in enumerate(outs):
        if o.span is None:
            continue
        if i not in chosen:
            joined = False
        elif joined:
            ranges[-1][1] = max(ranges[-1][1], o.span[1])
        else:
            ranges.append(list(o.span))
            joined = True
    return [f"{a}-{b}" for a, b in ranges]


def in_ranges(outs, ranges):
    bounds = [tuple(int(x) for x in r.split("-")) for r in ranges]
    return [i for i, o in enumerate(outs) if o.span is None or any(a <= o.span[0] <= b for a, b in bounds)]


def why_sdb(entry, refs, allowed, explain):
    if entry.get("services") or entry.get("missing"):
        return "needs " + ", ".join(entry.get("services", []) + entry.get("missing", [])) + \
            ", which the references lack: serened's test"
    if not allowed:
        return f"{entry['reason']}: our own test"
    if explain:
        return "checks query plans"
    reasons = []
    for d in allowed:
        if d not in refs:
            reasons.append(f"no {d} run")
        elif not refs[d][0]["complete"]:
            reasons.append(f"{d} run incomplete ({refs[d][0]['status']['rc']})")
        else:
            failing = sum(1 for o in refs[d][0]["outcomes"] if o in ("fail", "unknown"))
            reasons.append(f"{failing} records fail on {d}")
    return "; ".join(reasons) + "; no good split"


def plan_split(outs, allowed, refs, explain, listing=frozenset()):
    parts = sections(outs)
    if len(parts) < 2:
        return None
    assign = []
    for indices in parts:
        runnable = [i for i in indices if outs[i].kind in RUNNABLE]
        dest = "recovery" if listing & set(indices) else "sdb"
        if dest == "sdb" and not explain & set(indices):
            for d in allowed:
                if d in refs and refs[d][0]["complete"] and supported(refs[d][1], runnable):
                    dest = d
                    break
        assign.append(dest)
    if len(set(assign)) < 2:
        return None
    split = collections.OrderedDict()
    for dest in dict.fromkeys(assign):
        own, chosen = [], []
        for indices, d in zip(parts, assign):
            if d == dest:
                own += indices
                chosen += indices
                continue
            for i in indices:
                setup = "setup" in outs[i].tags or outs[i].kind == "directive"
                if setup and (dest in ("sdb", "recovery") or outs[i].kind == "directive" or
                              supported(refs[dest][1], [i])):
                    chosen.append(i)
        if checks(outs, own) == 0:
            return None
        last = max(i for i in own if checks(outs, [i]))
        own = set(own)
        split[dest] = balanced(outs, sorted({i for i in chosen if i in own or i < last}))
    return split


def balanced(outs, indices):
    depth = 0
    kept = []
    for i in indices:
        if "loop" in outs[i].tags:
            depth += 1
        if "endloop" in outs[i].tags:
            if depth == 0:
                continue
            depth -= 1
        kept.append(i)
    while depth:
        last = max(i for i in kept if "loop" in outs[i].tags)
        kept.remove(last)
        depth -= 1
    return kept


def own_text(outs):
    kept, comments = [], []
    for o in outs:
        if "twin" not in o.tags:
            kept.append(o)
        elif "onlyif duckdb" in o.conditions:
            comments = o.comments
        else:
            kept.append(replace(o, conditions=[c for c in o.conditions if c != "skipif duckdb"],
                                comments=comments + o.comments))
            comments = []
    return render(kept, names=False, duck_values=True)[0]


def write_part(work, dest, rel, outs):
    path = work / "placed" / DEST[dest] / rel
    write_text(path, own_text(outs))
    return {"dest": dest, "path": str(path.relative_to(work / "placed"))}


def placed_files(args, work):
    placed = work / "placed"
    return [p for p in sorted(placed.rglob("*")) if p.is_file() and
            (not args.only or any(fnmatch.fnmatch(str(p.relative_to(placed)), g) for g in args.only))]


def stage(args, work, root, created):
    placed = work / "placed"
    targets = [(path, root / SQLLOGIC / path.relative_to(placed)) for path in placed_files(args, work)]
    existing = [f"{target} exists" for _, target in targets if target.exists()]
    if existing:
        raise SystemExit("\n".join(existing))
    for path, target in targets:
        write_text(target, read_text(path))
        created.append(target)
    for link, dest in STAGED_LINKS.items():
        path = root / SQLLOGIC / link
        if not path.exists() and not path.is_symlink():
            path.parent.mkdir(parents=True, exist_ok=True)
            path.symlink_to(dest)
            created.append(path)
    data = root / RESOURCES / SOURCE
    if link_to(data, Path(meta(work)["duckdb"])):
        created.append(data)


def unstage(root, created):
    for path in reversed(created):
        if path.is_symlink() or path.is_file():
            path.unlink()
    for path in sorted({p.parent for p in created}, key=lambda p: -len(p.parts)):
        while path != root and path.is_dir() and not any(path.iterdir()):
            path.rmdir()
            path = path.parent


def unit_of(rel_placed):
    dest = next(k for k, v in DEST.items() if rel_placed.startswith(v + "/"))
    if dest == "recovery":
        return f"recovery:{rel_placed}"
    if dest == "pg":
        return f"sqllogic:pg-wire-simple:sdb/pg/any/{rel_placed[len('any/pg/'):]}"
    if dest == "duck":
        return f"sqllogic:pg-wire-simple:sdb/duck/any/{rel_placed[len('any/duck/'):]}"
    return f"sqllogic:pg-wire-simple:{rel_placed}"


def check(args):
    work = args.work.resolve()
    root = ROOT
    out = work / "check" / "out"
    if out.exists():
        shutil.rmtree(out)
    created = []
    try:
        stage(args, work, root, created)
        cmd = [sys.executable, "-I", str(root / "scripts" / "ci" / "test.py"), "--build-dir", str(args.build_dir),
               "--suite", "sqllogic", "--suite", "recovery", "--override", "--out", str(out)]
        for dest in DEST.values():
            cmd += ["--test", unit_of(dest + "/*")]
        if args.jobs:
            cmd += ["--jobs", str(args.jobs)]
        out.mkdir(parents=True)
        with open(work / "check" / "test.log", "w") as log:
            subprocess.run(cmd, cwd=root, stdout=log, stderr=subprocess.STDOUT)
        results = {}
        for line in (out / "results.jsonl").read_text().splitlines():
            r = json.loads(line)
            results[r["unit"]] = r
        placed = {str(p.relative_to(work / "placed")) for p in (work / "placed").rglob("*") if p.is_file()}
        earlier = load_json(work / "check" / "results.json", {}) if args.only else {}
        checked = {k: v for k, v in earlier.items() if k in placed}
        for path in placed_files(args, work):
            rel_placed = str(path.relative_to(work / "placed"))
            unit = results.get(unit_of(rel_placed))
            staged = root / SQLLOGIC / rel_placed
            in_text = read_text(path)
            out_text = read_text(staged)
            write_text(work / "check" / "files" / rel_placed, out_text)
            status = unit["status"] if unit else "missing"
            log = unit_log(unit)
            outcomes, ins, outs = record_outcomes(in_text, out_text if status in ("passed", "failed") else None,
                                                  failed_record_lines(log, staged))
            names = not in_text.startswith("show-column-names false")
            failures = [failure_entry(o, r, outs[i] if outs else None, names)
                        for i, (o, r) in enumerate(zip(outcomes, ins)) if o in ("values", "fail", "unknown")]
            checked[rel_placed] = {"status": status, "detail": (unit or {}).get("detail", ""),
                                   "failures": failures}
        save_json(work / "check" / "results.json", checked)
    finally:
        unstage(root, created)
    statuses = collections.Counter("pass" if not c["failures"] and c["status"] == "passed" else "fail"
                                   for c in checked.values())
    print(f"serened: {len(checked)} files, " + ", ".join(f"{v} {k}" for k, v in statuses.items()))


def unit_log(unit):
    if not unit or not unit.get("dir"):
        return ""
    texts = []
    for path in Path(unit["dir"]).rglob("*.log"):
        try:
            texts.append(path.read_text(errors="replace"))
        except OSError:
            pass
    return "\n".join(texts)


def printed_differently(rec, got, names):
    want = rec.results[1:] if names else rec.results
    have = got.results[1:] if names else got.results
    if not want or len(want) != len(have):
        return False
    cells = [(w.split("\t"), h.split("\t")) for w, h in zip(want, have)]
    if any(len(w) != len(h) for w, h in cells):
        return False
    pairs = [(duck, ours) for w, h in cells for duck, ours in zip(w, h) if duck != ours]
    return bool(pairs) and all(same_value(duck, ours) for duck, ours in pairs)


def failure_entry(outcome, rec, got, names):
    entry = {"line": rec.start, "sql": rec.sql.split("\n")[0][:120], "outcome": outcome}
    if outcome == "unknown":
        entry["class"] = "not run"
        return entry
    before, after = outcome_class(rec), outcome_class(got) if got else "?"
    if outcome == "fail" and got is not None and (rec.header, rec.sql, rec.results) == (got.header, got.sql,
                                                                                          got.results):
        entry["class"] = "syntax error"
    elif before == "rows" and after == "error":
        entry["class"] = "error instead of rows: " + error_kind((got.results or [""])[0])
    elif before == "ok" and after == "error":
        entry["class"] = "statement fails: " + error_kind((got.results or [got.header])[0])
    elif before == "error" and after in ("ok", "rows"):
        entry["class"] = "no error"
    elif before == "error":
        entry["class"] = "other error message"
    elif before == "rows" and names and got is not None and rec.results and got.results and \
            rec.results[1:] == got.results[1:] and rec.results[:1] != got.results[:1]:
        entry["class"] = "column names"
    elif before == "rows" and got is not None and got.results is not None and rec.results and \
            printed_differently(rec, got, names):
        entry["class"] = "same values, printed differently"
    elif before == "rows":
        entry["class"] = "values"
    elif rec.header.startswith("statement count"):
        entry["class"] = "row count"
    else:
        entry["class"] = "other"
    if got is not None and got.results is not None:
        entry["got"] = got.results[:4]
    return entry


MISSING_KINDS = {"syntax", "missing function", "missing table function", "missing type", "missing relation",
                 "lock wait", "missing extension"}


def error_kind(message):
    m = message.lower()
    for key, words in (("lock wait", ("lock timeout",)),
                       ("missing extension", ('extension "', "not found")),
                       ("missing function", ("function", "does not exist")),
                       ("missing function", ("scalar function", "does not exist")),
                       ("missing table function", ("table function", "does not exist")),
                       ("missing type", ("type", "does not exist")),
                       ("not implemented", ("not implemented",)),
                       ("not supported", ("not supported",)),
                       ("syntax", ("syntax error",)),
                       ("missing relation", ("does not exist",)),
                       ("conversion", ("could not convert",)),
                       ("conversion", ("invalid input syntax",)),
                       ("out of range", ("out of range",)),
                       ("connection", ("connection",))):
        if all(w in m for w in words):
            return key
    return "other"


def data_sizes(duckdb, paths):
    files = {}
    for path in paths:
        if glob.has_magic(path):
            matched = [Path(p) for p in glob.glob(str(duckdb / path), recursive=True)]
            # a file whose name only looks like a glob, read by name when the glob matches nothing
            matched += [duckdb / path] if (duckdb / path).is_file() else []
        else:
            matched = [duckdb / path]
        for p in matched:
            if p.is_dir() and not p.is_symlink():
                for f in p.rglob("*"):
                    if f.is_file() or f.is_symlink():
                        files[str(f.relative_to(duckdb))] = f.lstat().st_size
            elif p.is_file() or p.is_symlink():
                files[str(p.relative_to(duckdb))] = p.lstat().st_size
    return files


def edit_kind(message):
    return re.sub(r"\d+", "N", re.sub(r"`[^`]*`", "`...`", message))


def report(args):
    work = args.work.resolve()
    root = args.root.resolve()
    manifest = load_json(manifest_path(args, root))
    duckdb = Path(meta(work)["duckdb"])
    checked = load_json(work / "check" / "results.json", {})
    files = manifest["files"]
    dest_files = collections.Counter()
    dest_pass = collections.Counter()
    classes = collections.Counter()
    class_files = collections.defaultdict(set)
    edits = collections.Counter()
    diffs = collections.Counter()
    data_used = set()
    for rel, entry in files.items():
        for kind in {edit_kind(re.sub(r"^line \d+: ", "", e)) for e in entry["edits"]}:
            edits[kind] += 1
        if "dropped" in entry or "custom" in entry:
            dest_files["dropped" if "dropped" in entry else "custom"] += 1
            continue
        data_used.update(entry.get("data", []))
        dests = "+".join(sorted(p["dest"] for p in entry["parts"]))
        dest_files[dests if len(entry["parts"]) == 1 else "split " + dests] += 1
        for dest, found in entry.get("differences", {}).items():
            for d in found:
                diffs[(dest, d["kind"])] += 1
        for part in entry["parts"]:
            c = checked.get(part["path"])
            if c is None:
                continue
            dest_pass[(part["dest"], c["status"] == "passed" and not c["failures"])] += 1
            for f in c["failures"]:
                classes[f["class"]] += 1
                class_files[f["class"]].add(part["path"])
            if c["status"] not in ("passed", "failed"):
                classes["unit " + c["status"]] += 1
                class_files["unit " + c["status"]].add(part["path"])
    lines = ["# DuckDB's SQL tests in the sqllogic suite", "",
             f"Upstream commit {manifest.get('upstream') or 'unknown'}, {len(files)} files; references "
             f"PostgreSQL 18 and DuckDB {manifest.get('duckdb')}.", "",
             "## Destinations", "", "| destination | files |", "|---|---|"]
    lines += [f"| {k} | {v} |" for k, v in sorted(dest_files.items(), key=lambda kv: (-kv[1], kv[0]))]
    areas = collections.Counter(e["area"] for e in files.values())
    lines += ["", "## Areas", "", "| area | where it may go | why | files |", "|---|---|---|---|"]
    lines += [f"| `{pattern}` | {rule} | {reason} | {areas[pattern]} |" for pattern, rule, reason in AREAS]
    drops = collections.Counter(edit_kind(e["dropped"]) for e in files.values() if "dropped" in e)
    lines += ["", "## Dropped", "", "| reason | files |", "|---|---|"]
    lines += [f"| {k} | {v} |" for k, v in sorted(drops.items(), key=lambda kv: (-kv[1], kv[0]))]
    customs = [(rel, e["custom"]) for rel, e in sorted(files.items()) if "custom" in e]
    lines += ["", "## Custom handling", ""] + [f"- {rel}: {why}" for rel, why in customs]
    lines += ["", "## Edits", "", "| edit | files |", "|---|---|"]
    lines += [f"| {k} | {v} |" for k, v in sorted(edits.items(), key=lambda kv: (-kv[1], kv[0]))]
    lines += ["", "## Differences from the source's expectations", "", "| reference | kind | records |",
              "|---|---|---|"]
    lines += [f"| {d} | {k} | {v} |" for (d, k), v in sorted(diffs.items(), key=lambda kv: (-kv[1], kv[0]))]
    if checked:
        lines += ["", "## serened (pg-wire-simple)", "", "| destination | pass | fail |", "|---|---|---|"]
        for dest in DEST:
            lines.append(f"| {dest} | {dest_pass[(dest, True)]} | {dest_pass[(dest, False)]} |")
        lines += ["", "| failure class | records | files |", "|---|---|---|"]
        lines += [f"| {k} | {v} | {len(class_files[k])} |"
                  for k, v in sorted(classes.items(), key=lambda kv: (-kv[1], kv[0]))]
    sizes = data_sizes(duckdb, data_used)
    large = {k: v for k, v in sizes.items() if v > LARGE_FILE}
    lines += ["", "## Data files", "",
              f"{len(sizes)} files, {sum(sizes.values()) / 1e6:.1f} MB, used by the placed tests; "
              f"{len(large)} of them over {LARGE_FILE // 1024} KB ({sum(large.values()) / 1e6:.1f} MB).", ""]
    lines += [f"- {k}: {v / 1e6:.1f} MB" for k, v in sorted(large.items(), key=lambda kv: (-kv[1], kv[0]))[:30]]
    missing = sorted(p for p in data_used if not glob.has_magic(p) and not (duckdb / p).exists())
    if missing:
        lines += ["", f"Missing from the DuckDB checkout ({len(missing)}):", ""] + [f"- {p}" for p in missing]
    lines += ["", "## Files", ""]
    for rel, entry in sorted(files.items()):
        lines += [f"### {rel}", ""]
        if "dropped" in entry:
            lines.append(f"Dropped: {entry['dropped']}.")
        elif "custom" in entry:
            lines.append(f"Custom handling: {entry['custom']}.")
        else:
            for part in entry["parts"]:
                c = checked.get(part["path"])
                verdict = "" if c is None else (" passes on serened" if c["status"] == "passed" and not c["failures"]
                                                else f" fails on serened ({len(c['failures'])} records, unit "
                                                     f"{c['status']})")
                where = f", source lines {', '.join(part['lines'])}" if "lines" in part else ""
                lines.append(f"- {part['dest']}: tests/sqllogic/{part['path']}{where}{verdict}")
            lines.append(f"- why: {entry['why']}; area `{entry['area']}`")
            for part in entry["parts"]:
                for f in (checked.get(part["path"]) or {}).get("failures", [])[:20]:
                    lines.append(f"  - serened, {part['dest']} line {f['line']}: {f['class']}: `{f['sql']}`")
            for dest, found in entry.get("differences", {}).items():
                for d in found:
                    lines.append(f"- {dest} differs at source line {d['line']} ({d['kind']}): `{d['sql']}`: "
                                 f"{' | '.join(d['source'][:3])} -> {' | '.join(d['reference'][:3])}")
        lines += [f"- {e}" for e in entry["edits"]]
        lines.append("")
    write_text(work / "report.md", "\n".join(lines) + "\n")
    print(f"report: {work / 'report.md'}")


def edit_lines(changes):
    return [f"line {line}: {message}" if line else message for line, message in changes
            if not message.startswith(("file dropped: ", "needs custom handling: "))]


def manifest_entry(conv, placed):
    entry = {"blob": conv["blob"], "area": conv["area"], "edits": edit_lines(conv["changes"])}
    if conv["data"]:
        entry["data"] = conv["data"]
    if conv["drop"]:
        entry["dropped"] = conv["drop"]
    elif conv["custom"]:
        entry["custom"] = conv["custom"]
    else:
        entry["parts"] = [{k: p[k] for k in ("dest", "path", "lines") if k in p} for p in placed["parts"]]
        entry["why"] = placed["why"]
        found = {d: v for d, v in placed["differences"].items() if v}
        if found:
            entry["differences"] = found
    return entry


def install_files(args, work, root, manifest, rels):
    duckdb, converted = converted_all(work)
    placement = load_json(work / "placement.json", {})
    used = set()
    for rel in rels:
        entry = manifest_entry(converted[rel], placement.get(rel))
        relaxed, applied = relaxed_set(manifest["files"].get(rel, {})), set()
        for part in entry.get("parts", []):
            text = read_text(work / "placed" / part["path"])
            if relaxed and part["dest"] != "pg":
                text, done = relax_errors(text, relaxed, part["dest"] == "duck")
                applied |= done
            write_text(root / SQLLOGIC / part["path"], text)
        if applied:
            entry["relaxed"] = [{"sql": s, "error": e} for s, e in sorted(applied)]
        used.update(entry.get("data", []))
        manifest["files"][rel] = entry
    data = resources_of(args, root) / SOURCE
    if args.link_data:
        link_to(data, duckdb)
    else:
        for name in sorted(data_sizes(duckdb, used | {"LICENSE"}) if used else ()):
            src, dst = duckdb / name, data / name
            dst.parent.mkdir(parents=True, exist_ok=True)
            if src.is_symlink() or dst.is_symlink():
                dst.unlink(missing_ok=True)
            # DuckDB's tests read some of its links as links, the glob crawl's among them
            if src.is_symlink():
                dst.symlink_to(src.readlink())
            else:
                shutil.copyfile(src, dst)
    for link, dest in STAGED_LINKS.items():
        path = root / SQLLOGIC / link
        if not path.exists() and not path.is_symlink():
            path.parent.mkdir(parents=True, exist_ok=True)
            path.symlink_to(dest)


def install(args):
    work = args.work.resolve()
    root = args.root.resolve()
    _, converted = converted_all(work)
    path = manifest_path(args, root)
    manifest = load_json(path, {"files": {}})
    install_files(args, work, root, manifest, sorted(r for r in converted if selected(args, r)))
    manifest["upstream"] = meta(work)["commit"]
    manifest["duckdb"] = args.duckdb_release
    save_json(path, manifest)
    print(f"{path}: {len(manifest['files'])} files")


def relax(args):
    work, root = args.work.resolve(), args.root.resolve()
    path = manifest_path(args, root)
    manifest = load_json(path)
    targets = sorted(p["path"] for e in manifest["files"].values() for p in e.get("parts", []) if p["dest"] != "pg"
                     and (not args.only or any(fnmatch.fnmatch(p["path"], g) for g in args.only)))
    saved = {p: read_text(root / SQLLOGIC / p) for p in targets}
    out = work / "relax" / "out"
    if out.exists():
        shutil.rmtree(out)
    out.mkdir(parents=True)
    cmd = [sys.executable, "-I", str(root / "scripts" / "ci" / "test.py"), "--build-dir", str(args.build_dir),
           "--suite", "sqllogic", "--suite", "recovery", "--override", "--out", str(out)]
    for p in targets:
        cmd += ["--test", unit_of(p)]
    if args.jobs:
        cmd += ["--jobs", str(args.jobs)]
    try:
        for p, text in saved.items():
            write_text(root / SQLLOGIC / p, split_skip(text)[1])
        with open(work / "relax" / "test.log", "w") as log:
            subprocess.run(cmd, cwd=root, stdout=log, stderr=subprocess.STDOUT)
        units = {}
        for line in read_text(out / "results.jsonl").splitlines():
            r = json.loads(line)
            units.setdefault(r["unit"], r)
        ran = {}
        for p in targets:
            unit = units.get(unit_of(p))
            if unit and unit["status"] in ("passed", "failed"):
                ran[p] = (read_text(root / SQLLOGIC / p),
                          failed_record_lines(unit_log(unit), unit_of(p).rsplit(":", 1)[1]))
                write_text(work / "relax" / "files" / p, ran[p][0])
    finally:
        for p, text in saved.items():
            write_text(root / SQLLOGIC / p, text)
    files = relax_files(manifest, root, ran)
    save_json(path, manifest)
    print(f"{path}: {files} files relaxed, {sum(len(e.get('relaxed', [])) for e in manifest['files'].values())} "
          f"records in all")


def run_import(args, work, duckdb, rels):
    convert(work, duckdb, rels)
    args.rels = set(rels) if rels is not None else None
    for engine in ("pg", "duck"):
        if engine_args(args, engine):
            args.engine, args.changed = engine, False
            reference(args)
    place(args)


def import_cmd(args):
    work, duckdb = args.work.resolve(), args.duckdb.resolve()
    rels = [r for r in all_rels(duckdb) if selected(args, r)] if args.only else None
    run_import(args, work, duckdb, rels)
    install(args)


def git_blob(duckdb, blob):
    done = subprocess.run(["git", "-C", str(duckdb), "cat-file", "blob", blob], capture_output=True)
    return done.stdout if done.returncode == 0 else None


def chosen_files(args, duckdb, known):
    if args.files:
        return {source_rel(f) for f in args.files}
    if args.range:
        start, _, end = args.range.partition("..")
        names = git_out(duckdb, "diff", "--name-only", start, end or "HEAD", "--", "test")
        if names is None:
            raise SystemExit(f"git diff {args.range} fails in {duckdb}")
        return {source_rel(n) for n in names.splitlines() if n.endswith(TEST_SUFFIXES)}
    return known


def update(args):
    work, duckdb, root = args.work.resolve(), args.duckdb.resolve(), args.root.resolve()
    path = manifest_path(args, root)
    manifest = load_json(path)
    if manifest is None:
        raise SystemExit(f"{path} does not exist: import first")
    save_meta(work, duckdb)
    files = manifest["files"]
    present = set(all_rels(duckdb))
    chosen = chosen_files(args, duckdb, present | set(files))
    new = sorted(r for r in chosen if r in present and r not in files)
    deleted = sorted(r for r in chosen if r not in present and r in files)
    changed = sorted(r for r in chosen if r in present and r in files and
                     blob_id(source_bytes(duckdb, r)) != files[r]["blob"])
    summary = {"new": new, "deleted": deleted, "merged": [], "conflicts": {}, "kept dropped": [], "failing": {}}
    if new:
        run_import(args, work, duckdb, new)
        install_files(args, work, root, manifest, new)
    for rel in changed:
        entry = files[rel]
        data = source_bytes(duckdb, rel)
        if "parts" not in entry:
            entry["blob"] = blob_id(data)
            summary["kept dropped"].append(rel)
            continue
        old = git_blob(duckdb, entry["blob"])
        if old is None:
            summary["conflicts"][rel] = "the version last imported is not in the checkout's history"
            continue
        merge(args, work, duckdb, root, rel, entry, old, data, summary)
    manifest["upstream"] = upstream_commit(duckdb) or manifest.get("upstream")
    manifest["duckdb"] = args.duckdb_release
    save_json(path, manifest)
    save_json(work / "update.json", summary)
    print(f"{len(new)} new, {len(summary['merged'])} merged, {len(summary['conflicts'])} with conflicts, "
          f"{len(deleted)} deleted upstream, {len(summary['kept dropped'])} changed but kept dropped; "
          f"{work / 'update.json'}")


def merge(args, work, duckdb, root, rel, entry, old_data, new_data, summary):
    old = convert_file(duckdb, rel, old_data)
    new = convert_file(duckdb, rel, new_data)
    for side, conv in (("old", old), ("new", new)):
        if conv.drop or conv.custom:
            summary["conflicts"][rel] = f"the {side} version is {'dropped' if conv.drop else 'custom'} now: " \
                                        f"{conv.drop or conv.custom}"
            return
    parts = entry["parts"]
    if len(parts) == 1:
        old_sets, new_sets = [list(range(len(old.records)))], [list(range(len(new.records)))]
    else:
        old_sets = [in_ranges(old.records, p["lines"]) for p in parts]
        new_sets = follow(old.records, new.records, old_data.decode(), new_data.decode(), old_sets)
    for part, old_set, new_set in zip(parts, old_sets, new_sets):
        base = part_text(args, work, rel, "base", part["dest"], old.records, old_set, summary)
        theirs = part_text(args, work, rel, "theirs", part["dest"], new.records, new_set, summary)
        conflicts = merge_file(root / SQLLOGIC / part["path"], base, theirs, work / "merge" / "files" / part["path"])
        if conflicts:
            summary["conflicts"][part["path"]] = f"{conflicts} conflicts"
        if "lines" in part:
            part["lines"] = line_ranges(new.records, new_set)
    entry["blob"] = blob_id(new_data)
    entry["edits"] = edit_lines(new.changes)
    summary["merged"].append(rel)


def follow(old_outs, new_outs, old_text, new_text, old_sets):
    back = {}
    matcher = difflib.SequenceMatcher(None, old_text.split("\n"), new_text.split("\n"), autojunk=False)
    for tag, i1, i2, j1, _ in matcher.get_opcodes():
        if tag == "equal":
            back.update({j1 + k + 1: i1 + k + 1 for k in range(i2 - i1)})
    owners = collections.defaultdict(set)
    for p, indices in enumerate(old_sets):
        for i in indices:
            if old_outs[i].span:
                for line in range(old_outs[i].span[0], old_outs[i].span[1] + 1):
                    owners[line].add(p)
    new_sets = [[] for _ in old_sets]
    previous = {0}
    for j, o in enumerate(new_outs):
        if o.span is None:
            parts = range(len(new_sets))
        else:
            parts = set()
            for line in range(o.span[0], o.span[1] + 1):
                parts |= owners.get(back.get(line), set())
            if not parts:
                parts = previous
            elif len(parts) == 1:
                previous = parts
        for p in parts:
            new_sets[p].append(j)
    return new_sets


def part_text(args, work, rel, side, dest, outs, indices, summary):
    part = described(outs, indices, [outs[i] for i in indices])
    base = work / "merge" / side
    if dest in ("pg", "duck"):
        if not engine_args(args, dest):
            raise SystemExit(f"{rel}: its {dest} part needs --{dest} and --runner")
        text, _ = render(part, names=dest == "pg")
        run = run_text(args, work, dest, base / dest, rel, text)
        failing = sum(1 for o in run["outcomes"] if o in ("fail", "unknown"))
        if failing and side == "theirs":
            summary["failing"][f"{dest}:{rel}"] = failing
        return finalize_reference(run["in_text"], run["out_text"], work)
    duck_map = {}
    if engine_args(args, "duck"):
        text, emitted = reference_text(outs, "duck")
        duck_map = by_record(run_text(args, work, "duck", base / "duck-all", rel, text), emitted)
    values = sdb_values([outs[i] for i in indices], {indices.index(k): v for k, v in duck_map.items() if k in indices})
    return own_text(described(outs, indices, values))


def merge_file(ours, base_text, theirs_text, scratch):
    if not ours.exists():
        write_text(ours, theirs_text)
        return 0
    write_text(scratch / "base", base_text)
    write_text(scratch / "theirs", theirs_text)
    done = subprocess.run(["git", "-c", "merge.conflictStyle=merge", "merge-file", "-L", "ours", "-L", "base",
                           "-L", "theirs", str(ours), str(scratch / "base"), str(scratch / "theirs")],
                          capture_output=True)
    if done.returncode < 0 or done.returncode > 127:
        raise SystemExit(f"git merge-file fails on {ours}: {done.stderr.decode()}")
    return done.returncode


def engine_options(p, runner_required):
    p.add_argument("--runner", type=Path, required=runner_required)
    p.add_argument("--pg", default="", help="runner arguments for PostgreSQL 18")
    p.add_argument("--duck", default="", help="runner arguments for DuckDB")
    p.add_argument("--jobs", type=int, default=8)
    p.add_argument("--timeout", type=float, default=300)


def main(argv):
    global SERENED_DUCKDB, DUCKDB_CORE
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    commands = {"convert": convert_cmd, "reference": reference, "place": place, "install": install,
                "import": import_cmd, "update": update, "check": check, "relax": relax, "report": report}
    for name in commands:
        p = sub.add_parser(name)
        p.set_defaults(rels=None, only=[])
        p.add_argument("--work", type=Path, required=True)
        if name in ("convert", "import", "update"):
            p.add_argument("--duckdb", type=Path, required=True)
            p.add_argument("--serened-duckdb", type=Path, default=SERENED_DUCKDB,
                           help="serened's DuckDB sources, whose settings say which settings are server-wide")
            p.add_argument("--duckdb-core", type=Path,
                           help="the DuckDB checkout whose src/include/duckdb/main/extension_entries.hpp lists the "
                                "extensions DuckDB, the comparison engine, autoloads (default: --duckdb; an "
                                "extension's checkout passes DuckDB's)")
            p.add_argument("--source", default=SOURCE,
                           help="the name of the checkout's tests (an extension's repository, duckdb_spatial), "
                                "under which they and their data go")
        if name in ("reference", "place", "import", "update"):
            engine_options(p, name == "reference")
        if name in ("install", "import", "update", "relax", "report"):
            p.add_argument("--root", type=Path, required=True)
            p.add_argument("--resources", type=Path,
                           help="the checkout of serenedb-resources that holds the data files and the import's "
                                "record (default: <root>/tests/resources)")
        if name in ("install", "import", "update"):
            p.add_argument("--duckdb-release", default="2.0.1")
            p.add_argument("--link-data", action="store_true", help="link the data files instead of copying them")
        if name in ("convert", "reference", "place", "install", "import", "check", "relax"):
            p.add_argument("--only", action="append", default=[],
                           help="paths (globs) to take: source paths, or placed paths for check and relax")
        if name == "reference":
            p.add_argument("--engine", choices=("pg", "duck"), required=True)
            p.add_argument("--changed", action="store_true", help="run only the files whose input changed")
        if name == "update":
            p.add_argument("--files", nargs="+", default=[], help="source paths to take")
            p.add_argument("--range", help="the upstream commit range whose changed files to take")
        if name in ("check", "relax"):
            p.add_argument("--build-dir", type=Path, required=True)
            p.add_argument("--jobs", type=int, default=0)
    args = parser.parse_args(argv)
    if "serened_duckdb" in args:
        SERENED_DUCKDB = args.serened_duckdb.resolve()
        DUCKDB_CORE = (args.duckdb_core or args.duckdb).resolve()
        use_source(args.source)
    elif (args.work / "meta.json").is_file():
        SERENED_DUCKDB = Path(meta(args.work)["serened_duckdb"])
        DUCKDB_CORE = Path(meta(args.work).get("duckdb_core") or meta(args.work)["duckdb"])
        use_source(meta(args.work).get("source", SOURCE))
    commands[args.command](args)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
