if(SDB_ALLOC STREQUAL "JE")
    set(heap_backend heap_jemalloc.cpp)
else()
    set(heap_backend heap_standard.cpp)
endif()

add_library_unity(duckdb_common_allocator OBJECT allocator.cpp ${heap_backend})

set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES}
    $<TARGET_OBJECTS:duckdb_common_allocator>
    PARENT_SCOPE
)
