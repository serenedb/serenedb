target_sources(
    iresearch
    PRIVATE client.cpp conninfo.cpp handshake.cpp scram.cpp wire.cpp
)

if(IRESEARCH_BENCH)
    return()
endif()

target_sources(
    iresearch
    PRIVATE
        binary_copy_decoder.cpp
        catalog/builtin_types.cpp
        copy_batch_builder.cpp
        copy_in_batches.cpp
        copy_in_stream.cpp
        definition_text.cpp
        deserialize.cpp
        encoding.cpp
        hooks.cpp
        input_error.cpp
        pg_value_decoder.cpp
        serialize.cpp
        types/bytea.cpp
        types/cast.cpp
        types/char.cpp
        types/float.cpp
        types/function.cpp
        types/geometric.cpp
        types/json.cpp
        types/mac.cpp
        types/mapping.cpp
        types/money.cpp
        types/multirange.cpp
        types/pg_lsn.cpp
        types/range.cpp
        types/tid.cpp
        types/time_zone.cpp
        types/vector.cpp
        types/xml.cpp
)

target_link_libraries(iresearch PRIVATE _libxml2)
