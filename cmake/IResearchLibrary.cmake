include_guard(GLOBAL)
include(GNUInstallDirs)

set(IRESEARCH_PUBLIC_HEADERS
    iresearch/analysis/text_tokenizer.hpp
    iresearch/common/memory_file_system.hpp
    iresearch/index/column_info.hpp
    iresearch/index/inverter/fields_inverter.hpp
    iresearch/index/segment_session.hpp
    iresearch/index/segment_view.hpp
    iresearch/parser/query_parser.hpp
    iresearch/search/detail/doc_collector.hpp
    iresearch/search/filters/boolean_filter.hpp
    iresearch/search/filters/filter_optimizer.hpp
    iresearch/search/scorers/bm25.hpp
    iresearch/store/storage.hpp
    iresearch/utils/duckdb_engine.hpp
)

function(iresearch_collect_archives target out_archives out_system)
    set(todo ${target})
    set(seen)
    set(archives)
    set(system)
    while(todo)
        list(POP_FRONT todo name)
        string(REGEX REPLACE "^\\$<LINK_ONLY:(.*)>$" "\\1" name "${name}")
        string(
            REGEX REPLACE "^\\$<BUILD_LOCAL_INTERFACE:(.*)>$"
            "\\1"
            name
            "${name}"
        )
        if(name IN_LIST seen)
            continue()
        endif()
        list(APPEND seen ${name})
        if(NOT TARGET ${name})
            if(NOT name MATCHES "\\$<|^::")
                list(APPEND system ${name})
            endif()
            continue()
        endif()
        get_target_property(aliased ${name} ALIASED_TARGET)
        if(aliased)
            list(APPEND todo ${aliased})
            continue()
        endif()
        get_target_property(type ${name} TYPE)
        if(type STREQUAL "STATIC_LIBRARY")
            list(APPEND archives ${name})
        endif()
        foreach(property LINK_LIBRARIES INTERFACE_LINK_LIBRARIES)
            get_target_property(deps ${name} ${property})
            if(deps)
                list(APPEND todo ${deps})
            endif()
        endforeach()
    endwhile()
    set(${out_archives} ${archives} PARENT_SCOPE)
    set(${out_system} ${system} PARENT_SCOPE)
endfunction()

iresearch_collect_archives(
    iresearch
    archives
    system_libraries
)
list(APPEND archives unwind_static cxxabi_static cxx_static)
list(REMOVE_DUPLICATES archives)
list(REMOVE_DUPLICATES system_libraries)

set(library_dir ${CMAKE_BINARY_DIR}/iresearch-library)
set(merged_archive ${library_dir}/libiresearch_all.a)
set(script "CREATE ${merged_archive}\n")
foreach(archive IN LISTS archives)
    string(APPEND script "ADDLIB $<TARGET_FILE:${archive}>\n")
endforeach()
string(APPEND script "SAVE\nEND\n")
file(GENERATE OUTPUT ${library_dir}/merge.mri CONTENT "${script}")
add_custom_command(
    OUTPUT ${merged_archive}
    COMMAND ${CMAKE_COMMAND} -E remove -f ${merged_archive}
    COMMAND ${CMAKE_AR} -M < ${library_dir}/merge.mri
    DEPENDS ${archives} ${library_dir}/merge.mri
    COMMENT "Merging the iresearch archives"
    VERBATIM
)

set(umbrella ${library_dir}/public_headers.cpp)
set(includes "")
foreach(header IN LISTS IRESEARCH_PUBLIC_HEADERS)
    string(APPEND includes "#include <${header}>\n")
endforeach()
file(WRITE ${umbrella} "${includes}int main() {}\n")

add_library(iresearch_public_headers INTERFACE)
target_link_libraries(iresearch_public_headers INTERFACE iresearch)
foreach(property COMPILE_DEFINITIONS COMPILE_OPTIONS INCLUDE_DIRECTORIES)
    file(
        GENERATE OUTPUT ${library_dir}/${property}.txt
        CONTENT
            "$<JOIN:$<TARGET_PROPERTY:iresearch_public_headers,INTERFACE_${property}>,\n>\n"
    )
endforeach()

add_custom_command(
    OUTPUT ${library_dir}/headers.txt ${library_dir}/flags.txt
    COMMAND
        ${CMAKE_COMMAND} -DDIR=${library_dir} -DCXX=${CMAKE_CXX_COMPILER}
        -DSOURCE=${umbrella} "-DFLAGS=${CMAKE_CXX_FLAGS}"
        -DSTANDARD=${CMAKE_CXX_STANDARD} -P
        ${CMAKE_SOURCE_DIR}/cmake/IResearchHeaders.cmake
    DEPENDS
        ${umbrella}
        ${CMAKE_SOURCE_DIR}/cmake/IResearchHeaders.cmake
        ${library_dir}/COMPILE_DEFINITIONS.txt
        ${library_dir}/COMPILE_OPTIONS.txt
        ${library_dir}/INCLUDE_DIRECTORIES.txt
    VERBATIM
)

add_custom_target(
    iresearch_library
    DEPENDS
        ${merged_archive}
        ${library_dir}/headers.txt
        ${library_dir}/flags.txt
)

install(
    CODE
        "
    set(IRESEARCH_LIBRARY_DIR \"${library_dir}\")
    set(IRESEARCH_SYSTEM_LIBRARIES \"${system_libraries}\")
    set(IRESEARCH_CMAKE_DIR \"${CMAKE_SOURCE_DIR}/cmake\")
    set(CMAKE_INSTALL_INCLUDEDIR \"${CMAKE_INSTALL_INCLUDEDIR}\")
    set(CMAKE_INSTALL_LIBDIR \"${CMAKE_INSTALL_LIBDIR}\")
    set(IRESEARCH_INCLUDE_DIR \"\${CMAKE_INSTALL_PREFIX}/${CMAKE_INSTALL_INCLUDEDIR}/iresearch-library\")
    set(IRESEARCH_LIB_DIR \"\${CMAKE_INSTALL_PREFIX}/${CMAKE_INSTALL_LIBDIR}\")
    set(IRESEARCH_CONFIG_DIR \"\${CMAKE_INSTALL_PREFIX}/${CMAKE_INSTALL_LIBDIR}/cmake/iresearch\")
    include(\"${CMAKE_SOURCE_DIR}/cmake/IResearchInstall.cmake\")
    "
)
