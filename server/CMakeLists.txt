add_subdirectory(utils)

add_library(sereneserver STATIC)

target_link_libraries(
    sereneserver
    PUBLIC
        boost_boost
        iresearch
        s2 # needed for some includes in geo analyzers
        serene
        llhttp
        duckdb_static
        ZLIB::ZLIB
        zstd::zstd
        lz4_static
        brotlienc
        brotlidec
        snappy
)

target_include_directories(
    sereneserver
    PUBLIC
        ${CMAKE_SOURCE_DIR}/server
        ${CMAKE_SOURCE_DIR}/third_party/postgres-cmake/server
)

add_subdirectory(app)
add_subdirectory(backup)
add_subdirectory(catalog)
add_subdirectory(connector)
add_subdirectory(docs)
add_subdirectory(jobs)
add_subdirectory(network)
add_subdirectory(otel)
add_subdirectory(pg)
add_subdirectory(query)
add_subdirectory(replication)
add_subdirectory(storage)
add_subdirectory(search)

add_executable(
    serenedb
    app/main.cpp
    app/command.cpp
    app/server.cpp
    execution/async_result.cpp
    execution/index_scan/hit_batcher.cpp
    execution/index_scan/table_filter_iterator.cpp
    execution/pipeline/base_event.cpp
    execution/pipeline/broadcast_exchange.cpp
    execution/pipeline/complete_event.cpp
    execution/pipeline/event.cpp
    execution/pipeline/executor.cpp
    execution/pipeline/executor_task.cpp
    execution/pipeline/finish_event.cpp
    execution/pipeline/initialize_event.cpp
    execution/pipeline/meta_pipeline.cpp
    execution/pipeline/pipeline.cpp
    execution/pipeline/pipeline_event.cpp
    execution/pipeline/pipeline_executor.cpp
    execution/pipeline/prepare_finish_event.cpp
    execution/pipeline/progress_verifier.cpp
    execution/pipeline/runtime_filter_schedule.cpp
    execution/pipeline/schedule.cpp
    execution/thread_context.cpp
    formats/arrow/ipc/metadata.cpp
    formats/copy/file_writer.cpp
    formats/copy/from.cpp
    formats/copy/options.cpp
    formats/copy/rows_writer.cpp
    formats/csv/encoder.cpp
    formats/csv/fields.cpp
    formats/csv/grammar.cpp
    formats/csv/scan.cpp
    formats/csv/sniffer/scanner.cpp
    formats/encoding/encode.cpp
    formats/field_ids.cpp
    formats/multi_file/lookup_tasks.cpp
    formats/multi_file/scan_read_ahead.cpp
    formats/pushed_filters.cpp
    formats/raw_predicates.cpp
    formats/rows/input.cpp
    formats/rows/lexer.cpp
    formats/rows/lexer_avx512.cpp
    formats/rows/range_lines.cpp
    formats/rows/ranges.cpp
    formats/rows/remote.cpp
    formats/rows/writer.cpp
    formats/shapefile.cpp
    formats/values/codecs.cpp
    formats/values/nested_text.cpp
    formats/values/parsers.cpp
    formats/values/text.cpp
    remote/register.cpp
    remote/scan.cpp
    remote/source.cpp
    remote/write.cpp
    remote/write_files.cpp
)
target_compile_definitions(
    serenedb
    PRIVATE
        SDB_REMAP_EXECUTABLE=$<IF:$<BOOL:${SDB_REMAP_EXECUTABLE}>,true,false>
)
target_link_libraries(
    serenedb
    PRIVATE serene_docs_shell serene_docs_builder serene_listeners
)
if(SDB_EMBEDDED_DOCS)
    target_link_libraries(serenedb PRIVATE serene_docs_index)
    sdb_build_docs_index(serenedb)
endif()
set(aliases serened)
if(SDB_BENCH_MICRO)
    list(APPEND aliases search-benchmark-game-build search-benchmark-game-query)
endif()
foreach(alias IN LISTS aliases)
    add_custom_command(
        TARGET serenedb
        POST_BUILD
        COMMAND
            ${CMAKE_COMMAND} -E create_symlink serenedb
            $<TARGET_FILE_DIR:serenedb>/${alias}
        VERBATIM
    )
endforeach()
include(Licenses)
cmake_language(DEFER DIRECTORY ${serenedb_SOURCE_DIR} CALL sdb_licenses)

install(TARGETS serenedb RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR} OPTIONAL)
install(
    PROGRAMS $<TARGET_FILE_DIR:serenedb>/serened
    DESTINATION ${CMAKE_INSTALL_BINDIR}
    OPTIONAL
)
configure_file(
    ${CMAKE_SOURCE_DIR}/etc/serenedb/serened.conf.in
    ${CMAKE_BINARY_DIR}/etc/serenedb/serened.conf
    NEWLINE_STYLE UNIX
    @ONLY
)
install(
    FILES ${CMAKE_BINARY_DIR}/etc/serenedb/serened.conf
    DESTINATION ${CMAKE_INSTALL_SYSCONFDIR}/serenedb
)
