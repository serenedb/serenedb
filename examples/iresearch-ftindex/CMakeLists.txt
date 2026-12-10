add_library(paimon_ftindex_iresearch SHARED paimon/paimon_ftindex.cpp)
target_link_libraries(paimon_ftindex_iresearch PRIVATE iresearch)
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    target_link_options(
        paimon_ftindex_iresearch
        PRIVATE
            -fuse-ld=lld
            LINKER:--no-undefined
            LINKER:--version-script=${CMAKE_CURRENT_SOURCE_DIR}/paimon/exports.map
    )
endif()
