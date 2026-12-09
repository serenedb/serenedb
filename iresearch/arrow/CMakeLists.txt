set_extension_version_sources(arrow arrow_extension.cpp)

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
