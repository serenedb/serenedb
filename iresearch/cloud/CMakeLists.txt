target_sources(
    iresearch
    PRIVATE
        aws/credentials.cpp
        aws/sigv4.cpp
        azure/credentials.cpp
        command.cpp
        gcp/credentials.cpp
        json.cpp
        token.cpp
        xml_reader.cpp
)

target_link_libraries(iresearch PRIVATE _libxml2)
