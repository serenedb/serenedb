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
        automaton/wildcard_pattern.cpp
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
        error/mapping.cpp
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
    compression/type.cpp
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
    error/binder_exception.cpp
    error/conversion_exception.cpp
    error/data.cpp
    error/error_manager.cpp
    error/exception.cpp
    error/exception_format_value.cpp
    error/parser_exception.cpp
    error/query_location.cpp
    error/string_format.cpp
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

target_sources(
    iresearch
    PRIVATE
        geo/accessors.cpp
        geo/area_groups.cpp
        geo/area_locator.cpp
        geo/box_clipper.cpp
        geo/box_shape.cpp
        geo/boxes.cpp
        geo/buffer.cpp
        geo/circles.cpp
        geo/clusters.cpp
        geo/concave_hull.cpp
        geo/coordinate_system.cpp
        geo/coordinate_system_reader.cpp
        geo/coordinate_system_text.cpp
        geo/coverage.cpp
        geo/coverage_checker.cpp
        geo/coverage_cleaner.cpp
        geo/coverage_simplifier.cpp
        geo/dissolve.cpp
        geo/edge_tree.cpp
        geo/geojson_reader.cpp
        geo/geojson_writer.cpp
        geo/geometry_rows.cpp
        geo/geometry_tree.cpp
        geo/graph_parts.cpp
        geo/hull.cpp
        geo/line_graph.cpp
        geo/line_merger.cpp
        geo/linework.cpp
        geo/make_valid.cpp
        geo/measures.cpp
        geo/median.cpp
        geo/noder.cpp
        geo/normalize.cpp
        geo/offset_curves.cpp
        geo/offset_line.cpp
        geo/outline.cpp
        geo/overlay.cpp
        geo/plane.cpp
        geo/plane_distance.cpp
        geo/plane_result.cpp
        geo/plane_shape.cpp
        geo/point_column.cpp
        geo/point_clusters.cpp
        geo/point_inside.cpp
        geo/polygon_hull.cpp
        geo/polygon_triangles.cpp
        geo/polygonizer.cpp
        geo/proj_string.cpp
        geo/projection.cpp
        geo/projection_methods.cpp
        geo/projections/latitudes.cpp
        geo/reach.cpp
        geo/relate.cpp
        geo/ring_clipper.cpp
        geo/shape_filter.cpp
        geo/shape_joiner.cpp
        geo/shape_writer.cpp
        geo/shredding.cpp
        geo/simplify.cpp
        geo/sites.cpp
        geo/snapping.cpp
        geo/space_distance.cpp
        geo/sphere.cpp
        geo/spheroid.cpp
        geo/statistics.cpp
        geo/tile.cpp
        geo/triangulation.cpp
        geo/validity.cpp
        geo/voronoi.cpp
        geo/wkt_tree.cpp
)

if(IRESEARCH_BENCH)
    sdb_unfused_sources(iresearch "utils/geo/")
    return()
endif()

target_sources(
    iresearch
    PRIVATE
        geo/box_order.cpp
        geo/cell_coverer.cpp
        geo/cells.cpp
        geo/centroid.cpp
        geo/globe_box.cpp
        geo/globe_buffer.cpp
        geo/globe_covers.cpp
        geo/globe_distance.cpp
        geo/globe_frame.cpp
        geo/globe_overlay.cpp
        geo/globe_shape.cpp
        geo/globe_window.cpp
        geo/shape_join.cpp
        geo/shape_text_reader.cpp
        icu/segment/block_masks.cpp
        icu/segment/case.cpp
)
sdb_unfused_sources(iresearch "utils/geo/")
