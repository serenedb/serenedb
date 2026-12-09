cmake_minimum_required(VERSION 2.8.12...3.29)

project(ArrowExtension)

set_extension_version_sources(arrow arrow_extension.cpp)

include_directories(include)

set(ARROW_EXTENSION_FILES
    arrow_extension.cpp
    file_scanner/arrow_file_scan.cpp
    file_scanner/arrow_multi_file_info.cpp
    ipc/array_stream.cpp
    ipc/codecs.cpp
    ipc/stream_factory.cpp
    ipc/stream_reader/base_stream_reader.cpp
    ipc/stream_reader/ipc_buffer_stream_reader.cpp
    ipc/stream_reader/ipc_file_stream_reader.cpp
    scanner/arrow_kv_metadata.cpp
    scanner/read_arrow.cpp
    scanner/scan_arrow_ipc.cpp
    writer/arrow_stream_writer.cpp
    writer/column_data_collection_serializer.cpp
    writer/to_arrow_ipc.cpp
    writer/write_arrow_stream.cpp)

build_extension_library(arrow ${ARROW_EXTENSION_FILES})

install(
  TARGETS arrow_extension
  EXPORT "${DUCKDB_EXPORT_SET}"
  LIBRARY DESTINATION "${INSTALL_LIB_DIR}"
  ARCHIVE DESTINATION "${INSTALL_LIB_DIR}")
