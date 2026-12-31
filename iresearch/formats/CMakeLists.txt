target_sources(
    iresearch
    PRIVATE
        ann_entries.cpp
        column/codecs/codec.cpp
        column/codecs/constant.cpp
        column/codecs/distinct_texts.cpp
        column/codecs/nulls.cpp
        column/codecs/numbers.cpp
        column/codecs/plain.cpp
        column/codecs/related_parts.cpp
        column/codecs/row_collector.cpp
        column/codecs/texts.cpp
        column/codecs/texts_writer.cpp
        column/codecs/wide_numbers.cpp
        column/columns_writer.cpp
        column/file_writer.cpp
        column/filter/adaptive_filter.cpp
        column/filter/comparison.cpp
        column/filter/conjunction.cpp
        column/filter/dynamic.cpp
        column/filter/dynamic_filter_data.cpp
        column/filter/entry_ranges.cpp
        column/filter/executor.cpp
        column/filter/in_list.cpp
        column/filter/null_check.cpp
        column/filter/state.cpp
        column/filter/window_rows.cpp
        column/filter/zonemap_checker.cpp
        column/hot_reader.cpp
        column/immutable_payloads.cpp
        column/list_ingest.cpp
        column/merge.cpp
        column/meta.cpp
        column/patch.cpp
        column/read_context.cpp
        column/reader.cpp
        column/reader_point.cpp
        column/row_group_parts.cpp
        column/variant_reader.cpp
        column/writer.cpp
        field_writer.cpp
        index_writer.cpp
        norm/column_reader.cpp
        norm/column_writer.cpp
        norm/segment_reader.cpp
        norm/segment_writer.cpp
        piece_fields.cpp
        posting/block_codec.cpp
        posting/block_index.cpp
        posting/block_io.cpp
        posting/reader.cpp
        segment_file.cpp
        term_dict/block_writer.cpp
        term_dict/index.cpp
        term_dict/meta.cpp
        term_dict/part.cpp
        term_dict/prefixes.cpp
        term_dict/ranges.cpp
        term_dict/reader.cpp
        term_dict/records.cpp
        term_dict/single.cpp
        term_dict/store.cpp
        term_dict/walk.cpp
)

sdb_instantiate(
    iresearch
    DIR posting
    PREFIX block_encode
    NAMESPACE irs::block_codec
    INCLUDE iresearch/formats/posting/block_encode.hpp
    CALL
        "template uint32_t EncodeDelta<true>(const doc_id_t*, uint32_t, doc_id_t, byte_type*, const EncodeOptions&) noexcept;
template uint32_t EncodeDelta<false>(const doc_id_t*, uint32_t, doc_id_t, byte_type*, const EncodeOptions&) noexcept;
template uint32_t EncodeValues<true>(const uint32_t*, uint32_t, byte_type*, const EncodeOptions&) noexcept;
template uint32_t EncodeValues<false>(const uint32_t*, uint32_t, byte_type*, const EncodeOptions&) noexcept;"
)

if(IRESEARCH_BENCH)
    return()
endif()

target_sources(
    iresearch
    PRIVATE
        hnsw/bases.cpp
        hnsw/graph.cpp
        hnsw/reader.cpp
        hnsw/writer.cpp
        ivf/centroids.cpp
        ivf/clustering.cpp
        ivf/kmeans.cpp
        ivf/knn.cpp
        ivf/quantizer.cpp
        ivf/quantizers/bq.cpp
        ivf/quantizers/fast_scan.cpp
        ivf/quantizers/osq.cpp
        ivf/quantizers/panorama.cpp
        ivf/quantizers/pq.cpp
        ivf/quantizers/pq_codebook.cpp
        ivf/quantizers/rabitq.cpp
        ivf/quantizers/scalar.cpp
        ivf/quantizers/scalar_codec.cpp
        ivf/quantizers/tq.cpp
        ivf/random.cpp
        ivf/reader.cpp
        ivf/writer.cpp
)
