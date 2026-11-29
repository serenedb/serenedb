target_sources(
    sereneserver
    PRIVATE
        constraint_keys.cpp
        primary_key.cpp
        row_position_deduplicator.cpp
        explain_output.cpp
        vector_explain.cpp
        offsets_collector.cpp
        search_sink_rows.cpp
        search_sink_writer.cpp
        search_table_backfill.cpp
        duckdb_storage_extension.cpp
        index_expression.cpp
        inverted_index_bind.cpp
        search_filter_builder.cpp
        geo_filter_builder.cpp
        inet_filter_builder.cpp
        inet_terms.cpp
        search_filter_printer.cpp
        duckdb_subscription.cpp
        scan/col_filter_share.cpp
        scan/col_filter_verify.cpp
        scan/deferred_check.cpp
        scan/geo_check.cpp
        scan/phrase_check.cpp
        scan/wildcard_check.cpp
        scan/scan_ahead.cpp
        scan/scan_ann.cpp
        scan/scan_barrier.cpp
        scan/scan_bind.cpp
        scan/scan_claim.cpp
        scan/scan_colscan.cpp
        scan/scan_count.cpp
        scan/scan_explain.cpp
        scan/scan_function.cpp
        scan/scan_lookup.cpp
        scan/scan_plan.cpp
        scan/scan_prepare.cpp
        scan/scan_profile.cpp
        scan/scan_pushdown.cpp
        scan/scan_stats.cpp
        scan/scan_stream.cpp
        scan/scan_topk.cpp
        scan/scan_tsdict.cpp
        full_scanner.cpp
        index_source_factory.cpp
        index_source_view.cpp
        iresearch_replacement_scan.cpp
        index_source_native.cpp
        index_source_external_lookup.cpp
        view_fast_path.cpp
        view_index_bind.cpp
        duckdb_copy_filesystem.cpp
        duckdb_physical_search_delete.cpp
        duckdb_physical_search_insert.cpp
        duckdb_physical_search_update.cpp
        duckdb_pg_binary_copy.cpp
        duckdb_pg_text_copy.cpp
        copy_from_batches.cpp
        copy_batch_parse.cpp
        duckdb_physical_create_index.cpp
        duckdb_index_utils.cpp
        duckdb_reindex_function.cpp
        reindex_removes.cpp
        file_manifest.cpp
        duckdb_vacuum_function.cpp
        duckdb_physical_search_truncate.cpp
        highlight/highlight_options.cpp
        highlight/memory_index.cpp
)

target_link_libraries(sereneserver PRIVATE simdjson absl::demangle_internal)

# view_fast_path.cpp reads iceberg-bound snapshot ids; iceberg's REST
# headers include yyjson unprefixed.
target_include_directories(
    sereneserver
    PRIVATE "${CMAKE_SOURCE_DIR}/third_party/duckdb_iceberg/src/include"
)
target_include_directories(
    sereneserver
    SYSTEM
    PRIVATE "${CMAKE_SOURCE_DIR}/third_party/duckdb/third_party/yyjson/include"
)

add_subdirectory(functions)
add_subdirectory(optimizer)
