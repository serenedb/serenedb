add_library(sereneserver STATIC)
target_link_libraries(
    sereneserver
    PUBLIC iresearch llhttp
    PRIVATE
        _libxml2
        absl::demangle_internal
        geographiclib
        libcmark-gfm-extensions_static
        libcmark-gfm_static
        unwind-headers
)
sdb_precompile_headers(
    sereneserver
    PRIVATE
        <server/function/builtin/loader.hpp>
        <server/planner/binder.hpp>
        <server/planner/expression/function.hpp>
        <server/session/connection_context.hpp>
)

include(Codegen)
sdb_server_codegen()

add_subdirectory(app)
add_subdirectory(catalog)
add_subdirectory(execution)
add_subdirectory(formats)
add_subdirectory(function)
add_subdirectory(network)
add_subdirectory(optimizer)
add_subdirectory(parser)
add_subdirectory(planner)
add_subdirectory(remote)
add_subdirectory(replication)
add_subdirectory(session)
add_subdirectory(shell)
add_subdirectory(storage)

sdb_unity_sources(
    sereneserver
    table_filters
    function/scalar/tablefilter/bloom.cpp
    function/scalar/tablefilter/dynamic.cpp
    function/scalar/tablefilter/filters.cpp
    function/scalar/tablefilter/optional.cpp
    function/scalar/tablefilter/prefix_range.cpp
    function/scalar/tablefilter/selectivity_optional.cpp
    planner/filter/compile_zonemap.cpp
    planner/filter/expression_filter.cpp
    planner/filter/set.cpp
    planner/filter/state.cpp
)

add_executable(
    serenedb
    app/command.cpp
    app/docs/builder/command.cpp
    app/main.cpp
    app/server.cpp
    app/shell_commands.cpp
)
target_compile_definitions(
    serenedb
    PRIVATE
        SDB_REMAP_EXECUTABLE=$<IF:$<BOOL:${SDB_REMAP_EXECUTABLE}>,true,false>
)
target_link_libraries(
    serenedb
    PRIVATE sereneserver serene_docs_builder serene_listeners
)
sdb_precompile_headers(serenedb REUSE_FROM sereneserver)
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

if(SDB_IVF_BUILD_CUDA)
    file(
        RELATIVE_PATH
        sdb_ivf_cuda_libdir
        "${CMAKE_INSTALL_FULL_BINDIR}"
        "${CMAKE_INSTALL_FULL_LIBDIR}"
    )
    set_property(
        TARGET serenedb
        APPEND
        PROPERTY INSTALL_RPATH "$ORIGIN/${sdb_ivf_cuda_libdir}"
    )
endif()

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
