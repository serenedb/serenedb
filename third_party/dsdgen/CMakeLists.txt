include_directories(include include/dsdgen include/dsdgen-c ${CMAKE_BINARY_DIR}/third_party/dsdgen/include)
add_subdirectory(dsdgen-c)

add_library(dsdgen OBJECT dsdgen.cpp append_info-c.cpp dsdgen_helpers.cpp)

set(DSDGEN_OBJECT_FILES
    ${DSDGEN_OBJECT_FILES} $<TARGET_OBJECTS:dsdgen>
    PARENT_SCOPE)

target_link_libraries(dsdgen PRIVATE iresearch)
add_dependencies(dsdgen server_codegen)
target_compile_options(dsdgen PRIVATE -w)
target_compile_options(dsdgen PRIVATE ${SDB_NO_COVERAGE_FLAGS})
