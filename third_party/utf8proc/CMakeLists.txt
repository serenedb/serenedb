include_directories(include)

add_library(duckdb_utf8proc STATIC utf8proc.cpp utf8proc_wrapper.cpp)
target_link_libraries(duckdb_utf8proc PRIVATE duckdb_deps)
