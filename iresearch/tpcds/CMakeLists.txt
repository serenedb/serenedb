
add_subdirectory(dsdgen)

build_extension_library(tpcds tpcds_extension.cpp ${DSDGEN_OBJECT_FILES})
