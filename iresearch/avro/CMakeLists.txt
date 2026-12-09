set_extension_version_sources(avro avro_extension.cpp)

set(AVRO_EXTENSION_FILES
    avro_binary.cpp
    avro_copy.cpp
    avro_extension.cpp
    avro_metadata.cpp
    avro_reader.cpp
    avro_schema.cpp
    read_avro.cpp)

build_extension_library(avro ${AVRO_EXTENSION_FILES})
