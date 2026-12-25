add_subdirectory(buffer)
add_subdirectory(external_file_cache)
add_subdirectory(serialization)
add_subdirectory(statistics)
add_subdirectory(table)

add_library_unity(
  duckdb_storage
  OBJECT
  arena_allocator.cpp
  buffer_manager.cpp
  temporary_memory_manager.cpp
  block.cpp
  block_allocator.cpp
  block_copy_store.cpp
  object_cache.cpp
  shared_object_cache.cpp
  magic_bytes.cpp
  standard_buffer_manager.cpp
  temporary_compression.cpp
  temporary_file_manager.cpp
  storage_index.cpp
  storage_info.cpp)
target_compile_options(duckdb_storage PRIVATE -Wno-thread-safety-analysis)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_storage>
    PARENT_SCOPE)
