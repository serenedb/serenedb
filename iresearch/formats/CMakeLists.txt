target_sources(
    iresearch
    PRIVATE
        ann_entries.cpp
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
        column/codecs/text/entry_ranges.cpp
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
        column/codecs/validity/empty.cpp
        column/codecs/validity/roaring.cpp
        column/columns_writer.cpp
        column/file_writer.cpp
        column/filter/adaptive_filter.cpp
        column/filter/comparison.cpp
        column/filter/conjunction.cpp
        column/filter/dynamic.cpp
        column/filter/dynamic_filter_data.cpp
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
    INCLUDE iresearch/formats/column/codecs/numeric/block_kernels.hpp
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
        ivf/build_backend.cpp
        ivf/build_backend_cpu.cpp
        ivf/build_coordinator.cpp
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

if(SDB_IVF_BUILD_CUDA)
    set(cuda_kernels
        ivf/cuda/kernels/descend_tree.cu
        ivf/cuda/kernels/gather.cu
        ivf/cuda/kernels/panorama.cu
        ivf/cuda/kernels/select_best.cu
    )
    target_sources(
        iresearch
        PRIVATE
            ivf/build_backend_cuda.cpp
            ivf/cuda/flat_search.cpp
            ivf/cuda/panorama_packer.cpp
            ivf/cuda/payload_loader.cpp
            ivf/cuda/rotation.cpp
            ivf/cuda/runtime.cpp
            ivf/cuda/tree_search.cpp
            ${cuda_kernels}
    )
    set_source_files_properties(
        ${cuda_kernels}
        TARGET_DIRECTORY iresearch
        PROPERTIES
            LANGUAGE CXX
            COMPILE_OPTIONS "${SDB_CUDA_FLAGS}"
            SKIP_PRECOMPILE_HEADERS ON
    )
    target_compile_definitions(iresearch PRIVATE SDB_IVF_BUILD_CUDA)
    target_link_libraries(
        iresearch
        PRIVATE CUDA::cudart_static CUDA::cublas_static
    )
endif()
