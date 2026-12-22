target_sources(
    iresearch
    PRIVATE
        application_exit.cpp
        attributes.cpp
        compression.cpp
        conjunction_acceptor.cpp
        cpu_features.cpp
        crash_handler.cpp
        crypto_hash.cpp
        fsst.cpp
        fsst12.cpp
        huge_page_allocator.cpp
        index_utils.cpp
        jaro_winkler.cpp
        number_of_cores.cpp
        levenshtein_default_pdp.cpp
        levenshtein_utils.cpp
        log.cpp
        log_flags.cpp
        parallel_for.cpp
        pg/error_mapping.cpp
        regexp_acceptor.cpp
        regexp_ngram.cpp
        regexp_utils.cpp
        registry.cpp
        remap_executable.cpp
        startup.cpp
        utf8_grapheme.cpp
        utf8_utils.cpp
        wildcard_utils.cpp
)
set_source_files_properties(
    startup.cpp
    TARGET_DIRECTORY iresearch
    PROPERTIES
        COMPILE_OPTIONS
            "${SDB_ARCH_BASELINE_FLAGS};-fno-sanitize=all;-fno-stack-protector;-fno-builtin"
        COMPILE_DEFINITIONS "SDB_STATIC=$<IF:$<BOOL:${SDB_STATIC}>,true,false>"
)
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    target_link_options(iresearch INTERFACE "LINKER:-e,SdbStart")
endif()

sdb_instantiation_axis(
    IRS_PACKED_VALUES
    "u8 TYPE=uint8_t"
    "u16 TYPE=uint16_t"
    "u32 TYPE=uint32_t"
    "u64 TYPE=uint64_t"
)
set(irs_packed_block_call
    "template const BlockKernels<@VALUE.TYPE@>& BlockKernelsOf<@VALUE.TYPE@>(BlockLevel) noexcept;
template void PackBlock(const @VALUE.TYPE@*, size_t, unsigned, @VALUE.TYPE@, byte_type*) noexcept;
template void UnpackBlock(const byte_type*, size_t, unsigned, @VALUE.TYPE@, @VALUE.TYPE@*) noexcept;
template void PackSteps(const @VALUE.TYPE@*, size_t, unsigned, @VALUE.TYPE@, byte_type*) noexcept;
template void UnpackSteps(const byte_type*, size_t, unsigned, @VALUE.TYPE@, @VALUE.TYPE@, @VALUE.TYPE@*) noexcept;
template void SumSteps(const byte_type*, unsigned, @VALUE.TYPE@, @VALUE.TYPE@, StepLanes<@VALUE.TYPE@>&) noexcept;"
)
sdb_instantiate(
    iresearch
    DIR utils/packed_block
    NAMESPACE irs::bitpack
    INCLUDE iresearch/utils/packed_block.tpp
    CALL "${irs_packed_block_call}"
    AXES VALUE=IRS_PACKED_VALUES
)

if(IRESEARCH_BENCH)
    return()
endif()

target_sources(
    iresearch
    PRIVATE
        geo/coding.cpp
        geo/geo_json.cpp
        geo/s2/multi_point_region.cpp
        geo/s2/multi_polyline_region.cpp
        geo/shape_container.cpp
        geo/wkb.cpp
        settings.cpp
        snowball_stemmer.cpp
)
