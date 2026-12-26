add_subdirectory(allocator)
add_subdirectory(arrow)
add_subdirectory(build_info)
add_subdirectory(enums)
add_subdirectory(exception)
add_subdirectory(multi_file)
add_subdirectory(operator)
add_subdirectory(progress_bar)
add_subdirectory(tree_renderer)
add_subdirectory(row_operations)
add_subdirectory(serializer)
add_subdirectory(sort)
add_subdirectory(types)
add_subdirectory(util)
add_subdirectory(value_operations)
add_subdirectory(vector)
add_subdirectory(vector_operations)

add_library_unity(
  duckdb_common
  OBJECT
  assert.cpp
  bind_helpers.cpp
  box_renderer.cpp
  box_renderer_context.cpp
  client_box_renderer_context.cpp
  column_data_collection_render_interface.cpp
  column_index.cpp
  csv_writer.cpp
  compressed_file_system.cpp
  constants.cpp
  checksum.cpp
  exception.cpp
  exception_format_value.cpp
  explain_value.cpp
  logical_type_info.cpp
  fault_points.cpp
  file_buffer.cpp
  file_system.cpp
  filename_pattern.cpp
  path.cpp
  gzip_file_system.cpp
  handle_file_writer.cpp
  memory_safety.cpp
  hive_partitioning.cpp
  json_document.cpp
  number_text.cpp
  pipe_file_system.cpp
  process_util.cpp
  local_file_system.cpp
  memory_file_system.cpp
  memory_mapped_file.cpp
  name_lookup.cpp
  enum_util.cpp
  error_data.cpp
  opener_file_system.cpp
  open_file_info.cpp
  optional_idx.cpp
  page_residency.cpp
  printer.cpp
  radix_partitioning.cpp
  random_engine.cpp
  stack_depth.cpp
  stacktrace.cpp
  string_format.cpp
  message_buffer.cpp
  string_util.cpp
  render_tree.cpp
  thread_util.cpp
  time_point.cpp
  tree_delete.cpp
  tree_renderer.cpp
  types.cpp
  bignum.cpp
  clustered_aggregate.cpp
  hazard_pointer.cpp
  virtual_file_system.cpp
  windows_util.cpp)
sdb_instantiation_axis(
  DUCKDB_BITPACKING_TYPES
  "u8 T=uint8_t"
  "u16 T=uint16_t"
  "u32 T=uint32_t"
  "u64 T=uint64_t")
sdb_instantiate(
  duckdb_common
  DIR common
  PREFIX bitpacking
  NAMESPACE duckdb::bitpacking
  INCLUDE iresearch/common/bitpacking_kernels.hpp
  CALL "template const Kernels<@TYPE.T@> *const KERNELS<@TYPE.T@>;"
  AXES TYPE=DUCKDB_BITPACKING_TYPES)
include(CheckCXXSymbolExists)
check_cxx_symbol_exists(fdatasync unistd.h DUCKDB_HAVE_FDATASYNC)
if(DUCKDB_HAVE_FDATASYNC)
  target_compile_definitions(duckdb_common PRIVATE DUCKDB_HAVE_FDATASYNC=1)
endif()
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_common>
    PARENT_SCOPE)
