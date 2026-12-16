build_extension_library(
    pdf
    podofo_reader.cpp
    podofo_layout.cpp
    podofo_tables.cpp
    podofo_document.cpp
    podofo_convert.cpp
    podofo_write.cpp
    podofo_mutate.cpp
    podofo_text.cpp
    podofo_info.cpp
    podofo_stamp.cpp
    podofo_elements.cpp
    podofo_inventory.cpp
)
target_link_libraries(
    pdf_extension
    PUBLIC podofo
    PRIVATE duckdb_utf8proc OpenSSL::Crypto _libxml2
)
