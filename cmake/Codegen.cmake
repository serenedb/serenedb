set(SDB_CODEGEN ${CMAKE_SOURCE_DIR}/scripts/codegen)
set(SDB_GENERATED ${CMAKE_BINARY_DIR}/iresearch)

function(sdb_codegen script)
    cmake_parse_arguments(PARSE_ARGV 1 arg "" "" "OUTPUT;DEPENDS;ARGS")
    add_custom_command(
        OUTPUT ${arg_OUTPUT}
        COMMAND
            ${Python3_EXECUTABLE} -B ${SDB_CODEGEN}/${script} --root
            ${CMAKE_SOURCE_DIR} --out ${CMAKE_BINARY_DIR} ${arg_ARGS}
        DEPENDS
            ${SDB_CODEGEN}/${script}
            ${SDB_CODEGEN}/python_helpers.py
            ${arg_DEPENDS}
        COMMENT "Generating with scripts/codegen/${script}"
        VERBATIM
    )
    set(SDB_CODEGEN_OUTPUTS ${SDB_CODEGEN_OUTPUTS} ${arg_OUTPUT} PARENT_SCOPE)
endfunction()

function(sdb_add_codegen)
    set(SDB_CODEGEN_OUTPUTS)
    set(irs ${CMAKE_SOURCE_DIR}/iresearch)

    sdb_codegen(
        generate_html_template.py
        OUTPUT ${SDB_GENERATED}/common/tree_renderer/html_template.hpp
        DEPENDS ${irs}/common/tree_renderer/html_template.html
    )

    sdb_codegen(
        generate_metrics.py
        OUTPUT
            ${SDB_GENERATED}/main/profiler/metrics.hpp
            ${SDB_GENERATED}/main/profiler/metrics_manager.gen.inc
        DEPENDS ${irs}/common/metrics.json
    )

    set(module_settings ${irs}/icu/settings.json)
    if(NOT IRESEARCH_BENCH)
        list(
            APPEND module_settings
            ${irs}/clickhouse/settings.json
            ${irs}/httpfs/azure/settings.json
            ${irs}/httpfs/settings.json
            ${irs}/iceberg/settings.json
            ${irs}/json/settings.json
            ${irs}/parquet/settings.json
            ${irs}/postgres/settings.json
            ${irs}/spatial/settings.json
        )
    endif()
    sdb_codegen(
        generate_settings.py
        OUTPUT
            ${SDB_GENERATED}/main/settings.gen.inc
            ${SDB_GENERATED}/main/config_options.gen.inc
            ${SDB_GENERATED}/main/config_aliases.gen.inc
        DEPENDS ${irs}/common/settings.json ${module_settings}
        ARGS --settings ${module_settings}
    )

    set(function_lists)
    set(function_headers)
    set(function_jsons)
    foreach(
        group_types
        IN
        ITEMS
            "core_functions:scalar;aggregate"
            "function:scalar;aggregate;window"
    )
        string(REPLACE ":" ";" group_types "${group_types}")
        list(POP_FRONT group_types group)
        list(
            APPEND function_lists
            ${SDB_GENERATED}/${group}/function_list.gen.inc
        )
        foreach(type IN LISTS group_types)
            file(
                GLOB jsons
                CONFIGURE_DEPENDS
                ${irs}/${group}/${type}/*/functions.json
            )
            list(APPEND function_jsons ${jsons})
            foreach(json IN LISTS jsons)
                cmake_path(GET json PARENT_PATH dir)
                cmake_path(GET dir FILENAME name)
                list(
                    APPEND function_headers
                    ${SDB_GENERATED}/${group}/${type}/${name}_functions.hpp
                )
            endforeach()
        endforeach()
    endforeach()
    sdb_codegen(
        generate_functions.py
        OUTPUT ${function_lists} ${function_headers}
        DEPENDS ${function_jsons}
    )

    file(
        GLOB serialization_jsons
        CONFIGURE_DEPENDS
        ${irs}/storage/serialization/*.json
    )
    set(serialization_sources)
    foreach(json IN LISTS serialization_jsons)
        cmake_path(GET json STEM name)
        list(
            APPEND serialization_sources
            ${SDB_GENERATED}/storage/serialization/serialize_${name}.cpp
        )
    endforeach()
    sdb_codegen(
        generate_serialization.py
        OUTPUT ${serialization_sources}
        DEPENDS ${serialization_jsons}
    )
    set(SDB_STORAGE_SERIALIZATION_SOURCES ${serialization_sources} PARENT_SCOPE)

    sdb_codegen(
        generate_util.py
        OUTPUT ${SDB_GENERATED}/common/util/util_parsed_expression.cpp
        DEPENDS ${irs}/storage/serialization/parsed_expression.json
    )

    set(peg ${irs}/parser/peg)
    file(
        GLOB grammar
        CONFIGURE_DEPENDS
        ${peg}/grammar/statements/*.gram
        ${peg}/grammar/keywords/*.list
    )
    file(
        GLOB parser_scripts
        CONFIGURE_DEPENDS
        ${SDB_CODEGEN}/parser/*.py
        ${SDB_CODEGEN}/parser/*.yml
    )
    file(GLOB transforms CONFIGURE_DEPENDS ${peg}/transformer/transform_*.cpp)
    sdb_codegen(
        parser/inline_grammar.py
        OUTPUT
            ${SDB_GENERATED}/parser/peg/inlined_grammar.hpp
            ${SDB_GENERATED}/parser/peg/inlined_grammar.gram
            ${SDB_GENERATED}/parser/peg/keyword_map.cpp
        DEPENDS ${grammar}
    )
    sdb_codegen(
        parser/generate_transformer_trampoline.py
        OUTPUT
            ${SDB_GENERATED}/parser/peg/transformer/peg_transformer_result_types.gen.inc
            ${SDB_GENERATED}/parser/peg/transformer/peg_transformer_trampolines.gen.inc
            ${SDB_GENERATED}/parser/peg/transformer/transform_generated_trampoline.cpp
            ${SDB_GENERATED}/parser/peg/compiled_grammar_overrides.gen.inc
            ${SDB_GENERATED}/parser/peg/matcher_factory_packrat.gen.inc
        DEPENDS ${grammar} ${parser_scripts} ${transforms}
    )

    if(SDB_TPC_EXTENSIONS)
        file(
            GLOB_RECURSE tpch_data
            CONFIGURE_DEPENDS
            ${CMAKE_SOURCE_DIR}/third_party/dbgen/queries/*
            ${CMAKE_SOURCE_DIR}/third_party/dbgen/answers/*
        )
        sdb_codegen(
            generate_csv_header.py
            OUTPUT ${CMAKE_BINARY_DIR}/third_party/dbgen/include/tpch_constants.hpp
            DEPENDS ${tpch_data}
            ARGS --tpch
        )
        file(
            GLOB_RECURSE tpcds_data
            CONFIGURE_DEPENDS
            ${CMAKE_SOURCE_DIR}/third_party/dsdgen/queries/*
            ${CMAKE_SOURCE_DIR}/third_party/dsdgen/answers/*
        )
        sdb_codegen(
            generate_csv_header.py
            OUTPUT
                ${CMAKE_BINARY_DIR}/third_party/dsdgen/include/tpcds_constants.hpp
                ${CMAKE_BINARY_DIR}/third_party/dsdgen/include/tpcds_idx.hpp
            DEPENDS
                ${tpcds_data}
                ${CMAKE_SOURCE_DIR}/third_party/dsdgen/tpcds.idx
            ARGS --tpcds
        )
    endif()

    set(iceberg_generator
        ${SDB_CODEGEN}/iceberg/generate_cpp_code.py
        ${SDB_CODEGEN}/iceberg/parse_openapi_spec.py
    )
    set(iceberg_api ${irs}/iceberg/rest_catalog/api.yaml)
    set_property(
        DIRECTORY
        APPEND
        PROPERTY
            CMAKE_CONFIGURE_DEPENDS
                ${iceberg_api}
                ${iceberg_generator}
                ${SDB_CODEGEN}/python_helpers.py
    )
    execute_process(
        COMMAND
            ${Python3_EXECUTABLE} -B ${SDB_CODEGEN}/iceberg/generate_cpp_code.py
            --root ${CMAKE_SOURCE_DIR} --out ${CMAKE_BINARY_DIR} --list
        OUTPUT_VARIABLE iceberg_sources
        ERROR_VARIABLE iceberg_error
        RESULT_VARIABLE iceberg_result
    )
    if(NOT iceberg_result EQUAL 0)
        message(
            FATAL_ERROR
            "scripts/codegen/iceberg/generate_cpp_code.py failed; the build needs Python's PyYAML (pip install pyyaml):\n${iceberg_error}"
        )
    endif()
    string(STRIP "${iceberg_sources}" iceberg_sources)
    string(REPLACE "\n" ";" iceberg_sources "${iceberg_sources}")
    set(iceberg_objects ${SDB_GENERATED}/iceberg/rest_catalog/objects)
    list(TRANSFORM iceberg_sources PREPEND ${iceberg_objects}/)
    set(iceberg_headers ${iceberg_sources})
    list(TRANSFORM iceberg_headers REPLACE "\\.cpp$" ".hpp")
    sdb_codegen(
        iceberg/generate_cpp_code.py
        OUTPUT
            ${iceberg_sources}
            ${iceberg_headers}
            ${iceberg_objects}/json_utils.hpp
            ${iceberg_objects}/list.hpp
        DEPENDS ${iceberg_api} ${iceberg_generator}
    )
    set(SDB_ICEBERG_OBJECTS ${iceberg_sources} PARENT_SCOPE)
    add_custom_target(sdb_codegen DEPENDS ${SDB_CODEGEN_OUTPUTS})
endfunction()
