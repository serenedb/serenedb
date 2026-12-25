target_sources(
    iresearch
    PRIVATE
        application_exit.cpp
        attributes.cpp
        cgroup.cpp
        compression.cpp
        conjunction_acceptor.cpp
        cpu_features.cpp
        crash_handler.cpp
        crypto_hash.cpp
        fsst.cpp
        fsst12.cpp
        huge_page_allocator.cpp
        index_utils.cpp
        number_of_cores.cpp
        levenshtein_acceptor.cpp
        levenshtein_default_pdp.cpp
        levenshtein_utils.cpp
        log.cpp
        log_flags.cpp
        parallel_for.cpp
        pg/error_mapping.cpp
        read_file.cpp
        regexp_acceptor.cpp
        regexp_ngram.cpp
        regexp_utils.cpp
        registry.cpp
        remap_executable.cpp
        startup.cpp
        string_distance/edit_costs.cpp
        string_distance/edit_distance.cpp
        string_distance/hamming.cpp
        string_distance/jaccard.cpp
        string_distance/jaro.cpp
        string_distance/weighted_distance.cpp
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
        SKIP_PRECOMPILE_HEADERS ON
)
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    target_link_options(iresearch INTERFACE "LINKER:-e,SdbStart")
endif()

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
