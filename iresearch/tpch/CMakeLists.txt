set_extension_version_sources(tpch tpch_extension.cpp)

add_subdirectory(dbgen)

build_extension_library(tpch tpch_extension.cpp ${DBGEN_OBJECT_FILES})
