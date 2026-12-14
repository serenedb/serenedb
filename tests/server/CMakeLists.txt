add_library(
    serenedb-tests
    OBJECT
    tests_main.cpp
    assertions_tests.cpp
    backup/backup_label_test.cpp
    backup/pg_control_test.cpp
    backup/restore_test.cpp
    client_context_await_test.cpp
    database_detach_test.cpp
    database_directory_test.cpp
    drain_gate_test.cpp
    adbc_driver_test.cpp
    driver_loader_test.cpp
    docs_search_test.cpp
    docs_shell_backend_test.cpp
    fd_table_test.cpp
    duckdb_roundtrip_test.cpp
    duckdb_threads_test.cpp
    frame_stream_test.cpp
    json_serde_test.cpp
    json_serde_types_test.cpp
    lifecycle_test.cpp
    meta_transaction_snapshot_test.cpp
    metrics_test.cpp
    network_acceptor_test.cpp
    network_duck_pump_test.cpp
    network_h1_codec_test.cpp
    network_header_test.cpp
    network_http_compression_test.cpp
    network_http_test.cpp
    network_listen_spec_test.cpp
    network_pg_bind_decoder_test.cpp
    network_pg_frames_test.cpp
    network_pg_hba_test.cpp
    network_pg_implicit_txn_test.cpp
    network_pg_oauth_test.cpp
    network_pg_protocol_state_test.cpp
    network_pg_scram_test.cpp
    network_pg_simple_query_test.cpp
    network_pg_startup_test.cpp
    network_proxy_protocol_test.cpp
    network_router_test.cpp
    pointer_union_test.cpp
    query_prepared_cache_test.cpp
    scorer_bounds_test.cpp
    search_compaction_claims_test.cpp
    search_engine_test.cpp
    search_log_entry_test.cpp
    search_store_version_test.cpp
    search_table_changes_test.cpp
    serializer_binary_test.cpp
    serializer_test.cpp
    sql_functions_test.cpp
    stack_trace_test.cpp
    striped_counters_test.cpp
    catalog/log_test.cpp
    catalog/pins_test.cpp
    catalog/entry/tokenizer_test.cpp
    catalog/entry/inverted_index_config_test.cpp
    connector/ai_functions_test.cpp
    connector/col_filter_share_test.cpp
    connector/copy_in_batches_test.cpp
    pg_datetime_text_test.cpp
    connector/duckdb_search_filter_builder_test.cpp
    connector/duckdb_search_sink_writer_test.cpp
    connector/inet_terms_test.cpp
    connector/pg_filter_pushdown_test.cpp
    connector/pg_progress_registry_test.cpp
    connector/pg_serialize_array_test.cpp
    connector/pg_serialize_chunk_test.cpp
    connector/pg_serialize_record_test.cpp
    connector/pgoutput_test.cpp
    connector/reindex_removes_test.cpp
    connector/row_position_deduplicator_test.cpp
    connector/row_position_test.cpp
    connector/scan_profile_test.cpp
    connector/search_filter_printer_test.cpp
    connector/subscription_lsn_test.cpp
    connector/ts_query_codec_test.cpp
    connector/vector_explain_test.cpp
)

target_link_libraries(
    serenedb-tests
    PUBLIC
        sereneserver
        serene_listeners
        gtest
        serene_docs_corpus
        serene_docs_shell
        iresearch-test-object-store
        iresearch-test-writer
        serenedb-gtest-command
)

if(SDB_EMBEDDED_DOCS)
    target_link_libraries(serenedb-tests PUBLIC serene_docs_index)
endif()

foreach(abi 1 2)
    add_library(sdb-test-driver-v${abi} SHARED driver_fixture/test_driver.cpp)
    target_compile_definitions(
        sdb-test-driver-v${abi}
        PRIVATE SDB_TEST_DRIVER_ABI=${abi}
    )
    set_target_properties(
        sdb-test-driver-v${abi}
        PROPERTIES
            OUTPUT_NAME sdb_test_driver_v${abi}
            POSITION_INDEPENDENT_CODE ON
            LIBRARY_OUTPUT_DIRECTORY "${CMAKE_RUNTIME_OUTPUT_DIRECTORY}"
    )
    add_dependencies(serenedb-tests sdb-test-driver-v${abi})
endforeach()

add_library(sdb-test-adbc-driver SHARED driver_fixture/test_adbc_driver.cpp)
target_include_directories(
    sdb-test-adbc-driver
    SYSTEM
    PRIVATE ${CMAKE_SOURCE_DIR}/third_party/adbc
)
set_target_properties(
    sdb-test-adbc-driver
    PROPERTIES
        OUTPUT_NAME adbc_driver_sdbtest
        POSITION_INDEPENDENT_CODE ON
        LIBRARY_OUTPUT_DIRECTORY "${CMAKE_RUNTIME_OUTPUT_DIRECTORY}"
)
add_dependencies(serenedb-tests sdb-test-adbc-driver)
