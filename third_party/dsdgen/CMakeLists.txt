include_directories(include include/dsdgen include/dsdgen-c ${CMAKE_BINARY_DIR}/third_party/dsdgen/include)
add_subdirectory(dsdgen-c)

add_library(dsdgen OBJECT dsdgen.cpp append_info-c.cpp dsdgen_helpers.cpp)

set(DSDGEN_OBJECT_FILES
    ${DSDGEN_OBJECT_FILES} $<TARGET_OBJECTS:dsdgen>
    PARENT_SCOPE)

disable_target_warnings(dsdgen)
target_compile_options(dsdgen PRIVATE ${SDB_NO_COVERAGE_FLAGS})
