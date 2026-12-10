set_extension_version_sources(parquet parquet_extension.cpp)

include_directories(${CMAKE_SOURCE_DIR}/third_party/parquet)

add_subdirectory(decoder)
add_subdirectory(reader)
add_subdirectory(writer)
set(PARQUET_EXTENSION_FILES
    ${PARQUET_EXTENSION_FILES}
    column_reader.cpp
    column_writer.cpp
    parquet_crypto.cpp
    parquet_extension.cpp
    parquet_file_metadata_cache.cpp
    parquet_float16.cpp
    parquet_multi_file_info.cpp
    read_single_parquet_file.cpp
    parquet_metadata.cpp
    parquet_prefetch_cost_model.cpp
    parquet_reader.cpp
    parquet_statistics.cpp
    parquet_timestamp.cpp
    parquet_writer.cpp
    parquet_shredding.cpp
    parquet_column_schema.cpp
    parquet_geometry.cpp
    ${SDB_GENERATED}/parquet/serialize_parquet.cpp
    zstd_file_system.cpp
    ${CMAKE_SOURCE_DIR}/third_party/parquet/parquet_types.cpp)

build_extension_library(parquet ${PARQUET_EXTENSION_FILES})
