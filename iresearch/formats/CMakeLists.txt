target_sources(
    iresearch
    PRIVATE
        column/codecs/auto.cpp
        column/codecs/bytes/lz4.cpp
        column/codecs/bytes/segment_dictionary.cpp
        column/codecs/bytes/zstd.cpp
        column/codecs/compression_function.cpp
        column/codecs/constant.cpp
        column/codecs/numeric/alp.cpp
        column/codecs/numeric/alprd.cpp
        column/codecs/numeric/numeric.cpp
        column/codecs/registry.cpp
        column/codecs/text/fsst_front.cpp
        column/codecs/text/fsst_plus.cpp
        column/codecs/text/lz4.cpp
        column/codecs/text/onpair.cpp
        column/codecs/text/segment_buffer.cpp
        column/codecs/text/segment_rows.cpp
        column/codecs/text/string_scan.cpp
        column/codecs/text/values.cpp
        column/codecs/text/zstd.cpp
        column/codecs/uncompressed.cpp
        column/codecs/validity/empty_validity.cpp
        column/codecs/validity/roaring.cpp
        column/col_file_writer.cpp
        column/col_writer.cpp
        column/column_meta.cpp
        column/column_patch.cpp
        column/column_reader.cpp
        column/column_reader_point.cpp
        column/column_writer.cpp
        column/hot_column_reader.cpp
        column/immutable_payloads.cpp
        column/list_ingest.cpp
        column/merge.cpp
        column/norm_column_reader.cpp
        column/norm_writer.cpp
        column/norms_writer.cpp
        column/segment_norms.cpp
        column/read_context.cpp
        column/variant_column_reader.cpp
        format_utils.cpp
        index/field_writer.cpp
        index/index_writer.cpp
        index/term_dict_block_writer.cpp
        index/term_dict_index.cpp
        index/term_dict_meta.cpp
        index/term_dict_part.cpp
        index/term_dict_prefixes.cpp
        index/term_dict_ranges.cpp
        index/term_dict_reader.cpp
        index/term_dict_records.cpp
        index/term_dict_single.cpp
        index/term_dict_store.cpp
        index/term_dict_walk.cpp
        piece_fields.cpp
        posting/block_codec.cpp
        posting/block_index.cpp
        posting/block_io.cpp
        posting/reader.cpp
)
sdb_instantiation_axis(
    IRS_NUMERIC_BITS
    "b8 U=uint8_t"
    "b16 U=uint16_t"
    "b32 U=uint32_t"
    "b64 U=uint64_t"
)
sdb_instantiate(
    iresearch
    DIR column/codecs/numeric
    PREFIX block_kernels
    NAMESPACE irs::codecs::numeric
    INCLUDE iresearch/formats/column/codecs/numeric/numeric_block_kernels.hpp
    CALL
        "template const PackBlockKernel<@BITS.U@>* const kPackBlocks<@BITS.U@>;
template const UnpackBlockKernel<@BITS.U@>* const kUnpackBlocks<@BITS.U@>;"
    AXES BITS=IRS_NUMERIC_BITS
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

add_library_unity(
    duckdb_formats
    OBJECT
    arrow_ipc.cpp
    block_codecs.cpp
    byte_escaper.cpp
    column/filter_selection.cpp
    copy_encoding.cpp
    copy_fields.cpp
    copy_file_writer.cpp
    copy_from.cpp
    copy_options.cpp
    copy_rows_writer.cpp
    csv_encoder.cpp
    csv_grammar.cpp
    csv_scan.cpp
    csv_sniff.cpp
    field_ids.cpp
    json_ranges.cpp
    nested_text.cpp
    pushed_filters.cpp
    range_lines.cpp
    raw_predicates.cpp
    row_input.cpp
    row_lexer.cpp
    row_ranges.cpp
    row_remote.cpp
    shapefile.cpp
    text_rows.cpp
    utf8_validation.cpp
    value_codecs.cpp
    value_parsers.cpp
    value_text.cpp
)
add_library(duckdb_formats_avx512 OBJECT row_lexer_avx512.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES}
    $<TARGET_OBJECTS:duckdb_formats>
    $<TARGET_OBJECTS:duckdb_formats_avx512>
    PARENT_SCOPE
)

if(IRESEARCH_BENCH)
    return()
endif()

target_sources(
    iresearch
    PRIVATE
        hnsw/hnsw_bases.cpp
        hnsw/hnsw_graph.cpp
        hnsw/hnsw_reader.cpp
        hnsw/hnsw_writer.cpp
        ivf/centroids.cpp
        ivf/clustering.cpp
        ivf/build_backend.cpp
        ivf/build_backend_cpu.cpp
        ivf/ivf_reader.cpp
        ivf/ivf_writer.cpp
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
)

if(SDB_IVF_BUILD_CUDA)
    target_sources(
        iresearch
        PRIVATE
            ivf/build_backend_cuda.cpp
            ivf/cuda/flat_search.cpp
            ivf/cuda/rotation.cpp
            ivf/cuda/runtime.cpp
            ivf/cuda/kernels/select_best.cu
    )
    target_compile_definitions(iresearch PRIVATE SDB_IVF_BUILD_CUDA)
    target_link_libraries(
        iresearch
        PRIVATE CUDA::cudart_static CUDA::cublas_static
    )
endif()
