foreach(file libiresearch_all.a headers.txt flags.txt)
    if(NOT EXISTS ${IRESEARCH_LIBRARY_DIR}/${file})
        message(
            FATAL_ERROR
            "build the iresearch_library target first: ${IRESEARCH_LIBRARY_DIR}/${file} is missing"
        )
    endif()
endforeach()

file(
    INSTALL ${IRESEARCH_LIBRARY_DIR}/libiresearch_all.a
    DESTINATION ${IRESEARCH_LIB_DIR}
)

file(STRINGS ${IRESEARCH_LIBRARY_DIR}/headers.txt entries)
foreach(entry IN LISTS entries)
    string(REPLACE "|" ";" parts "${entry}")
    list(GET parts 0 source)
    list(GET parts 1 relative)
    get_filename_component(directory "${relative}" DIRECTORY)
    file(INSTALL ${source} DESTINATION ${IRESEARCH_INCLUDE_DIR}/${directory})
endforeach()

file(STRINGS ${IRESEARCH_LIBRARY_DIR}/flags.txt flags)
set(definitions)
set(options)
foreach(flag IN LISTS flags)
    if(flag MATCHES "^-D(.+)$")
        list(APPEND definitions "${CMAKE_MATCH_1}")
    else()
        list(APPEND options "${flag}")
    endif()
endforeach()

file(READ ${IRESEARCH_CMAKE_DIR}/iresearchConfig.cmake.in template)
string(CONFIGURE "${template}" config @ONLY)
file(WRITE ${IRESEARCH_CONFIG_DIR}/iresearchConfig.cmake "${config}")
