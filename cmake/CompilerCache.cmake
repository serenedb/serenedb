option(SDB_CCACHE "compile through ccache when it is installed" ON)
find_program(SDB_CCACHE_PROGRAM ccache)

if(NOT SDB_CCACHE OR NOT SDB_CCACHE_PROGRAM OR CMAKE_CXX_COMPILER_LAUNCHER)
    return()
endif()

execute_process(
    COMMAND ${SDB_CCACHE_PROGRAM} --version
    OUTPUT_VARIABLE ccache_version
)
if(
    NOT ccache_version MATCHES "ccache version ([0-9.]+)"
    OR CMAKE_MATCH_1 VERSION_LESS 4.8
)
    message(STATUS "${SDB_CCACHE_PROGRAM} is older than 4.8: not used")
    return()
endif()

foreach(lang C CXX ASM)
    set(CMAKE_${lang}_COMPILER_LAUNCHER
        ${SDB_CCACHE_PROGRAM}
        base_dir=${CMAKE_SOURCE_DIR}
        compiler_check=content
        depend_mode=true
        sloppiness=locale,pch_defines,time_macros
    )
    file(REAL_PATH "${CMAKE_${lang}_COMPILER}" ccache_compiler)
    if(ccache_compiler MATCHES "^(.*/clang)(-[0-9]+)?$")
        set(ccache_compiler ${CMAKE_MATCH_1})
        if(lang STREQUAL "CXX")
            string(APPEND ccache_compiler "++")
        endif()
        if(EXISTS ${ccache_compiler})
            list(
                APPEND CMAKE_${lang}_COMPILER_LAUNCHER
                compiler=${ccache_compiler}
            )
        endif()
    endif()
endforeach()
message(STATUS "Compiling through ${SDB_CCACHE_PROGRAM}")
