if(TARGET jemalloc AND CMAKE_SYSTEM_NAME STREQUAL "Linux")
  add_library_unity(duckdb_common_allocator OBJECT allocator.cpp
                    allocator_jemalloc.cpp)
  target_compile_definitions(duckdb_common_allocator
                             PRIVATE DUCKDB_ENABLE_JEMALLOC)
else()
  add_library_unity(duckdb_common_allocator OBJECT allocator.cpp
                    allocator_standard.cpp)
endif()

set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_common_allocator>
    PARENT_SCOPE)
