target_sources(
    iresearch
    PRIVATE
        ${CMAKE_SOURCE_DIR}/third_party/icu-cmake/iresearch/utils/icu/collation/data.cpp
        ${CMAKE_SOURCE_DIR}/third_party/icu-cmake/iresearch/utils/icu/datetime/tz_data.cpp
        ${CMAKE_SOURCE_DIR}/third_party/icu-cmake/iresearch/utils/icu/property_data.cpp
        ${CMAKE_SOURCE_DIR}/third_party/icu-cmake/iresearch/utils/icu/data.cpp
        automaton/conjunction_acceptor.cpp
        automaton/levenshtein_acceptor.cpp
        automaton/levenshtein_default_pdp.cpp
        automaton/levenshtein_description.cpp
        automaton/regexp_acceptor.cpp
        automaton/regexp_ngram.cpp
        automaton/regexp_pattern.cpp
        automaton/row_arena.cpp
        automaton/wildcard_pattern.cpp
        error/sql_exception.cpp
        system/cgroup.cpp
        compression/frames.cpp
        compression/fsst.cpp
        compression/fsst12.cpp
        system/cpu_groups.cpp
        distance/string/edit_costs.cpp
        distance/string/edit_distance.cpp
        distance/string/hamming.cpp
        distance/string/jaccard.cpp
        distance/string/jaro.cpp
        distance/string/weighted_distance.cpp
        distance/vector_kernels.cpp
        encoding/beginnings.cpp
        encoding/bin_table.cpp
        encoding/block_bounds.cpp
        encoding/code_book.cpp
        encoding/code_set.cpp
        encoding/lane_bits.cpp
        encoding/lone_texts.cpp
        encoding/number_estimate.cpp
        encoding/number_writer.cpp
        encoding/numbers.cpp
        encoding/packed_block.cpp
        encoding/packed_line.cpp
        encoding/page_layout.cpp
        encoding/page_search.cpp
        encoding/part_bytes.cpp
        encoding/piece_finder.cpp
        encoding/piece_learner.cpp
        encoding/piece_pool.cpp
        encoding/piece_search.cpp
        encoding/piece_table.cpp
        encoding/pivot_tree.cpp
        encoding/plain_search.cpp
        encoding/row_set.cpp
        encoding/shared_index.cpp
        encoding/text_fields.cpp
        encoding/text_pages.cpp
        encoding/text_writer.cpp
        encoding/texts.cpp
        hash/crypto.cpp
        icu/break_iterator.cpp
        icu/casing.cpp
        icu/collation/collator.cpp
        icu/collation/loader.cpp
        icu/datetime/astronomy.cpp
        icu/datetime/calendar.cpp
        icu/datetime/chinese.cpp
        icu/datetime/coptic.cpp
        icu/datetime/grego.cpp
        icu/datetime/gregorian.cpp
        icu/datetime/hebrew.cpp
        icu/datetime/helpers.cpp
        icu/datetime/islamic.cpp
        icu/datetime/japanese.cpp
        icu/datetime/persian.cpp
        icu/datetime/timestamp_tz_zone.cpp
        icu/datetime/timezone.cpp
        icu/datetime/tz_loader.cpp
        icu/datetime/zone_lut_cache.cpp
        icu/dictionary.cpp
        icu/locale.cpp
        icu/normalizer.cpp
        icu/properties.cpp
        icu/transform.cpp
        icu/unit.cpp
        icu/text_wrap.cpp
        icu/utf8_grapheme.cpp
        icu/utf8_utils.cpp
        json/path.cpp
        json/deserializer.cpp
        json/object.cpp
        json/serializer.cpp
        log/flags.cpp
        log/log.cpp
        memory/huge_page_allocator.cpp
        meta/down_cast.cpp
        meta/registry.cpp
        system/user.cpp
        system/whole_file.cpp
        string/html_entities.cpp
        system/application_exit.cpp
        system/cpu_features.cpp
        system/crash_handler.cpp
        system/number_of_cores.cpp
        system/remap_executable.cpp
        system/startup.cpp
        unique_id.cpp
)

sdb_unity_sources(
    iresearch
    utils
    compression/block_codecs.cpp
    constants.cpp
    containers/message_buffer.cpp
    debug/d_assert.cpp
    debug/fault_points.cpp
    icu/utf8_validation.cpp
    json/document.cpp
    json/ranges.cpp
    math/random_engine.cpp
    memory/allocator.cpp
    memory/arena_allocator.cpp
    memory/iterative_delete.cpp
    meta/enum_util.cpp
    optional_idx.cpp
    string/byte_escaper.cpp
    string/csv_quoting.cpp
    string/glob.cpp
    string/url.cpp
    string/util.cpp
)

sdb_unity_sources(
    iresearch
    utils_error
    error/query_location.cpp
    error/sql_error.cpp
)

sdb_unity_sources(
    iresearch
    utils_serializer
    serializer/binary_deserializer.cpp
    serializer/binary_serializer.cpp
    serializer/memory_stream.cpp
)

sdb_unity_sources(
    iresearch
    utils_sort
    sort/key_chunk.cpp
    sort/key_columns.cpp
    sort/presorted_merge.cpp
    sort/sorted_runs.cpp
    sort/text_runs.cpp
)

sdb_unity_sources(
    iresearch
    utils_system
    system/memory_safety.cpp
    system/printer.cpp
    system/process_util.cpp
    system/stack_depth.cpp
    system/stacktrace.cpp
    system/thread.cpp
    system/time_point.cpp
    system/windows_util.cpp
)

if(SDB_ALLOC STREQUAL "JE")
    target_sources(iresearch PRIVATE memory/heap_jemalloc.cpp)
else()
    target_sources(iresearch PRIVATE memory/heap_standard.cpp)
endif()

target_sources(iresearch PRIVATE system/build_info.cpp)
set_source_files_properties(
    system/build_info.cpp
    TARGET_DIRECTORY iresearch
    PROPERTIES COMPILE_DEFINITIONS "SERENEDB_VERSION=\"${SERENEDB_VERSION}\""
)
add_dependencies(iresearch serene_build_commit)

set_source_files_properties(
    system/startup.cpp
    TARGET_DIRECTORY iresearch
    PROPERTIES
        COMPILE_OPTIONS
            "${SDB_ARCH_BASELINE_FLAGS};-fno-sanitize=all;-fno-stack-protector;-fno-builtin"
        COMPILE_DEFINITIONS "SDB_STATIC=$<IF:$<BOOL:${SDB_STATIC}>,true,false>"
        SKIP_PRECOMPILE_HEADERS ON
)
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    target_link_options(iresearch INTERFACE "LINKER:-e,SdbStart")
endif()

sdb_instantiation_axis(
    IRS_BITPACKING_TYPES
    "u8 T=uint8_t"
    "u16 T=uint16_t"
    "u32 T=uint32_t"
    "u64 T=uint64_t"
)
sdb_instantiate(
    iresearch
    DIR utils/compression
    PREFIX bitpacking
    NAMESPACE duckdb::bitpacking
    INCLUDE iresearch/utils/compression/bitpacking_kernels.hpp
    CALL "template const Kernels<@TYPE.T@> *const KERNELS<@TYPE.T@>;"
    AXES TYPE=IRS_BITPACKING_TYPES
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
        icu/segment/block_masks.cpp
        icu/segment/case.cpp
)
