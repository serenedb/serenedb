cmake_minimum_required(VERSION 2.8.12...3.29)

project(AvroExtension)

set_extension_version_sources(avro avro_extension.cpp)

include_directories(include)

set(AVRO_EXTENSION_FILES
    avro_binary.cpp
    avro_copy.cpp
    avro_extension.cpp
    avro_metadata.cpp
    avro_reader.cpp
    avro_schema.cpp
    read_avro.cpp)

build_extension_library(avro ${AVRO_EXTENSION_FILES})

install(
  TARGETS avro_extension
  EXPORT "${DUCKDB_EXPORT_SET}"
  LIBRARY DESTINATION "${INSTALL_LIB_DIR}"
  ARCHIVE DESTINATION "${INSTALL_LIB_DIR}")
