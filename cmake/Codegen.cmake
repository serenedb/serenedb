set(SDB_CODEGEN ${CMAKE_SOURCE_DIR}/scripts/codegen)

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

function(sdb_grammar tool input output)
    cmake_path(GET output PARENT_PATH directory)
    file(MAKE_DIRECTORY ${directory})
    cmake_path(
        RELATIVE_PATH output
        BASE_DIRECTORY ${CMAKE_BINARY_DIR}
        OUTPUT_VARIABLE relative
    )
    set(outputs ${output})
    set(options -L)
    if(tool STREQUAL "BISON")
        cmake_path(
            REPLACE_EXTENSION output
            LAST_ONLY
            hpp
            OUTPUT_VARIABLE header
        )
        list(APPEND outputs ${header})
        set(options
            --header
            --warnings=deprecated,other,error=conflicts-sr,error=conflicts-rr
            --file-prefix-map=${CMAKE_SOURCE_DIR}/=
        )
    endif()
    add_custom_command(
        OUTPUT ${outputs}
        COMMAND ${${tool}_EXECUTABLE} ${options} -o ${relative} ${input}
        WORKING_DIRECTORY ${CMAKE_BINARY_DIR}
        DEPENDS ${input}
        COMMENT "Generating ${relative}"
        VERBATIM
    )
    set(SDB_CODEGEN_OUTPUTS ${SDB_CODEGEN_OUTPUTS} ${outputs} PARENT_SCOPE)
endfunction()

function(sdb_serialization_codegen target)
    file(
        GLOB specs
        CONFIGURE_DEPENDS
        ${SDB_CODEGEN}/serialization/${target}/*.json
    )
    set(generated ${CMAKE_BINARY_DIR}/${target}/serialization)
    set(sources)
    foreach(spec IN LISTS specs)
        cmake_path(GET spec STEM name)
        list(APPEND sources ${generated}/${name}.cpp)
    endforeach()
    set(included ${ARGN})
    list(TRANSFORM included PREPEND ${generated}/)
    sdb_codegen(
        generate_serialization.py
        OUTPUT ${sources} ${included}
        DEPENDS ${specs}
        ARGS --target ${target}
    )
    set(SDB_SERIALIZATION_SOURCES ${sources} PARENT_SCOPE)
    set(SDB_CODEGEN_OUTPUTS ${SDB_CODEGEN_OUTPUTS} PARENT_SCOPE)
endfunction()

function(sdb_iresearch_codegen)
    set(SDB_CODEGEN_OUTPUTS)
    set(source ${CMAKE_SOURCE_DIR}/iresearch)
    set(generated ${CMAKE_BINARY_DIR}/iresearch)

    sdb_codegen(
        generate_storage_versions.py
        OUTPUT ${generated}/utils/serializer/storage_version.hpp
        DEPENDS ${source}/utils/serializer/version_map.json
    )
    file(GLOB keywords CONFIGURE_DEPENDS ${source}/types/name/keywords/*.list)
    sdb_codegen(
        generate_keywords.py
        OUTPUT ${generated}/types/name/keywords.gen.inc
        DEPENDS ${keywords}
    )
    sdb_codegen(
        generate_html_entities.py
        OUTPUT ${generated}/utils/string/html_entities.gen.inc
    )

    set(settings ${source}/runtime/settings.json)
    sdb_codegen(
        generate_settings.py
        OUTPUT
            ${generated}/runtime/config_options.gen.inc
            ${generated}/runtime/settings.gen.inc
        DEPENDS ${settings}
        ARGS
            --target iresearch/runtime
            --settings ${settings}
    )

    sdb_serialization_codegen(iresearch)

    find_package(FLEX REQUIRED)
    find_package(BISON 3.8 REQUIRED)
    set(parser ${generated}/search/parser)
    sdb_grammar(FLEX ${source}/search/parser/lucene_lexer.l ${parser}/lucene_lexer.cpp)
    sdb_grammar(BISON ${source}/search/parser/lucene_parser.y ${parser}/lucene_parser.cpp)

    target_sources(
        iresearch
        PRIVATE ${parser}/lucene_lexer.cpp ${parser}/lucene_parser.cpp
    )
    sdb_unity_sources(
        iresearch
        serialization
        ${SDB_SERIALIZATION_SOURCES}
    )
    add_custom_target(iresearch_codegen DEPENDS ${SDB_CODEGEN_OUTPUTS})
    add_dependencies(iresearch iresearch_codegen)
endfunction()

function(sdb_server_codegen)
    set(SDB_CODEGEN_OUTPUTS)
    set(source ${CMAKE_SOURCE_DIR}/server)
    set(generated ${CMAKE_BINARY_DIR}/server)

    set(renderer execution/explain/tree_renderer)
    sdb_codegen(
        generate_html_template.py
        OUTPUT ${generated}/${renderer}/html_template.hpp
        DEPENDS ${source}/${renderer}/html_template.html
    )
    sdb_codegen(
        generate_metrics.py
        OUTPUT
            ${generated}/session/profiler/metrics.gen.inc
            ${generated}/session/profiler/metrics.hpp
        DEPENDS ${source}/session/profiler/metrics.json
    )

    file(
        GLOB settings
        CONFIGURE_DEPENDS
        ${source}/session/settings/specs/*.json
    )
    set(library_settings ${CMAKE_SOURCE_DIR}/iresearch/runtime/settings.json)
    sdb_codegen(
        generate_settings.py
        OUTPUT
            ${generated}/session/settings/config_options.gen.inc
            ${generated}/session/settings/settings.gen.inc
        DEPENDS ${settings} ${library_settings}
        ARGS
            --target server/session/settings
            --settings ${settings}
            --after ${library_settings}
    )

    file(
        GLOB_RECURSE function_specs
        CONFIGURE_DEPENDS
        ${source}/function/functions.json
    )
    set(function_headers ${function_specs})
    list(TRANSFORM function_headers REPLACE "^${source}/" "${generated}/")
    list(TRANSFORM function_headers REPLACE "\\.json$" ".hpp")
    sdb_codegen(
        generate_functions.py
        OUTPUT ${generated}/function/builtin/list.gen.inc ${function_headers}
        DEPENDS ${function_specs}
    )

    file(
        GLOB catalog_sources
        CONFIGURE_DEPENDS
        ${source}/catalog/information_schema/*/*.cpp
        ${source}/catalog/pg_catalog/*/*.cpp
        ${source}/catalog/sdb/*/*.cpp
    )
    sdb_codegen(
        generate_catalog_registry.py
        OUTPUT
            ${generated}/catalog/system/generated/registry.gen.inc
            ${generated}/catalog/system/generated/table_declarations.gen.inc
            ${generated}/catalog/system/generated/view_declarations.gen.inc
        DEPENDS
            ${CMAKE_SOURCE_DIR}/scripts/pg_catalog/registry.py
            ${catalog_sources}
    )

    sdb_serialization_codegen(server children.gen.inc)

    set(peg ${source}/parser/peg)
    file(
        GLOB grammar
        CONFIGURE_DEPENDS
        ${CMAKE_SOURCE_DIR}/iresearch/types/name/keywords/*.list
        ${peg}/grammar/*.gram
    )
    file(
        GLOB parser_scripts
        CONFIGURE_DEPENDS
        ${SDB_CODEGEN}/parser/*.py
        ${SDB_CODEGEN}/parser/*.yml
    )
    file(GLOB transforms CONFIGURE_DEPENDS ${peg}/transformer/*.cpp)
    sdb_codegen(
        parser/inline_grammar.py
        OUTPUT
            ${generated}/parser/peg/inlined_grammar.gram
            ${generated}/parser/peg/inlined_grammar.hpp
        DEPENDS ${grammar}
    )
    sdb_codegen(
        parser/generate_transformer.py
        OUTPUT
            ${generated}/parser/peg/compiled_grammar_overrides.gen.inc
            ${generated}/parser/peg/matcher/factory_packrat.gen.inc
            ${generated}/parser/peg/transformer/declarations.gen.inc
            ${generated}/parser/peg/transformer/generated.cpp
            ${generated}/parser/peg/transformer/to_string.cpp
        DEPENDS ${grammar} ${parser_scripts} ${transforms}
    )

    set(parquet_types ${CMAKE_BINARY_DIR}/third_party/parquet/parquet_types)
    sdb_codegen(
        generate_parquet_types.py
        OUTPUT ${parquet_types}.cpp ${parquet_types}.h
        DEPENDS ${CMAKE_SOURCE_DIR}/third_party/parquet/parquet.thrift
    )
    target_sources(sereneserver PRIVATE ${parquet_types}.cpp)
    target_include_directories(
        sereneserver
        PUBLIC ${CMAKE_BINARY_DIR}/third_party/parquet
    )

    set(otel_schema ${CMAKE_SOURCE_DIR}/scripts/otel/schema.py)
    set(otel_header ${generated}/formats/otlp/schema_sql.hpp)
    file(MAKE_DIRECTORY ${generated}/formats/otlp)
    add_custom_command(
        OUTPUT ${otel_header}
        COMMAND ${Python3_EXECUTABLE} ${otel_schema} embed ${otel_header}
        DEPENDS
            ${CMAKE_SOURCE_DIR}/resources/otel/otel_schema.sql
            ${otel_schema}
        COMMENT "Generating the OpenTelemetry schema"
        VERBATIM
    )
    list(APPEND SDB_CODEGEN_OUTPUTS ${otel_header})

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
    set(iceberg_api ${source}/remote/iceberg/rest/api.yaml)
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
    set(iceberg_objects ${generated}/remote/iceberg/rest)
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

    target_sources(sereneserver PRIVATE ${iceberg_sources})
    sdb_unity_sources(
        sereneserver
        serialization
        ${SDB_SERIALIZATION_SOURCES}
    )
    add_custom_target(server_codegen DEPENDS ${SDB_CODEGEN_OUTPUTS})
    add_dependencies(sereneserver server_codegen)
endfunction()
