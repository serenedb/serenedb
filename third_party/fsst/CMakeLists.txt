add_library(duckdb_fsst STATIC libfsst.cpp libfsst12.cpp fsst_simd.cpp fsst_avx512.cpp)

if(CMAKE_SYSTEM_PROCESSOR MATCHES "x86_64|AMD64|amd64" AND NOT MSVC)
  set_source_files_properties(fsst_avx512.cpp PROPERTIES COMPILE_OPTIONS "-mavx512f;-mavx512bw;-mavx512dq")
endif()

target_include_directories(duckdb_fsst PUBLIC $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>)
target_link_libraries(duckdb_fsst PRIVATE duckdb_deps)

disable_target_warnings(duckdb_fsst)
