add_subdirectory(docs)

target_sources(
    sereneserver
    PRIVATE
        ${CMAKE_CURRENT_BINARY_DIR}/credits.cpp
        async_runtime.cpp
        build_info.cpp
        docs/index_stub.cpp
        docs/search.cpp
        docs/shell_backend.cpp
        embedded.cpp
        engine.cpp
        init.cpp
        job_scheduler.cpp
        lifecycle.cpp
        lockfile.cpp
        metrics.cpp
        process.cpp
        scheduler_executor.cpp
        signals.cpp
        thread_stacks.cpp
)
add_dependencies(sereneserver serene_build_commit)

set_source_files_properties(
    ${CMAKE_CURRENT_BINARY_DIR}/credits.cpp
    TARGET_DIRECTORY sereneserver
    PROPERTIES GENERATED TRUE
)

configure_file(build.hpp.in build.hpp NEWLINE_STYLE UNIX)

function(sdb_build_flags out)
    string(JOIN " " flags ${ARGN})
    string(GENEX_STRIP "${flags}" flags)
    string(REPLACE "SHELL:" "" flags "${flags}")
    string(REGEX REPLACE " +" " " flags "${flags}")
    string(STRIP "${flags}" flags)
    set(${out} "${flags}" PARENT_SCOPE)
endfunction()

string(TOUPPER "${CMAKE_BUILD_TYPE}" _sdb_build_type)
get_directory_property(
    _sdb_compile_options
    DIRECTORY ${serenedb_SOURCE_DIR}
    COMPILE_OPTIONS
)
get_directory_property(
    _sdb_link_options
    DIRECTORY ${serenedb_SOURCE_DIR}
    LINK_OPTIONS
)
sdb_build_flags(SDB_BUILD_CFLAGS "${CMAKE_C_FLAGS}"
    "${CMAKE_C_FLAGS_${_sdb_build_type}}" ${_sdb_compile_options}
)
sdb_build_flags(SDB_BUILD_CXXFLAGS "${CMAKE_CXX_FLAGS}"
    "${CMAKE_CXX_FLAGS_${_sdb_build_type}}" ${_sdb_compile_options}
)
sdb_build_flags(SDB_BUILD_LDFLAGS "${CMAKE_EXE_LINKER_FLAGS}"
    "${CMAKE_EXE_LINKER_FLAGS_${_sdb_build_type}}" ${_sdb_link_options}
)
set(SDB_BUILD_CC "${CMAKE_C_COMPILER_ID} ${CMAKE_C_COMPILER_VERSION}")
set(SDB_BUILD_CXX "${CMAKE_CXX_COMPILER_ID} ${CMAKE_CXX_COMPILER_VERSION}")
set(SDB_BUILD_SYSCONFDIR "${CMAKE_INSTALL_FULL_SYSCONFDIR}/serenedb")
set(SDB_BUILD_CONFIGURE "-DCMAKE_BUILD_TYPE=${CMAKE_BUILD_TYPE}")
get_cmake_property(_sdb_cache_variables CACHE_VARIABLES)
list(FILTER _sdb_cache_variables INCLUDE REGEX "^SDB_")
list(SORT _sdb_cache_variables)
foreach(_sdb_variable IN LISTS _sdb_cache_variables)
    get_property(_sdb_type CACHE ${_sdb_variable} PROPERTY TYPE)
    if(
        _sdb_type MATCHES "^(BOOL|STRING|PATH|FILEPATH)$"
        AND NOT "${${_sdb_variable}}" STREQUAL ""
    )
        string(
            APPEND SDB_BUILD_CONFIGURE
            " -D${_sdb_variable}=${${_sdb_variable}}"
        )
    endif()
endforeach()
configure_file(build_options.hpp.in build_options.hpp NEWLINE_STYLE UNIX @ONLY)
