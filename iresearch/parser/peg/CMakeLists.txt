add_subdirectory(tokenizer)
add_subdirectory(transformer)
add_subdirectory(keyword_helper)

add_library_unity(
  duckdb_parser_peg
  OBJECT
  autocomplete_core.cpp
  match_program.cpp
  match_program_builder.cpp
  matcher.cpp
  operator_matcher.cpp
  compiled_grammar.cpp
  matcher_factory.cpp
  parser_packrat.cpp
  peg_parser.cpp
  parsed_grammar.cpp
  passthrough_dialect.cpp
  sql_formatter.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_parser_peg>
    PARENT_SCOPE)
