////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "server/parser/peg/match_program.hpp"
#include "server/parser/peg/parsed_grammar.hpp"
#include "server/parser/peg/transformer/transformer.hpp"

namespace duckdb {

using compiled_rules_map_t =
  case_insensitive_map_t<std::unique_ptr<CompiledGrammarRule>>;

struct CompiledGrammar {
 public:
  CompiledGrammar(MatcherAllocator&& allocator_p,
                  std::unique_ptr<PEGKeywordHelper>&& keyword_helper_p,
                  std::unique_ptr<Tokenizer>&& tokenizer_p,
                  compiled_rules_map_t&& rules_p,
                  MatchProgram&& match_program_p)
    : allocator(std::move(allocator_p)),
      keyword_helper(std::move(keyword_helper_p)),
      tokenizer(std::move(tokenizer_p)),
      rules(std::move(rules_p)),
      match_program(std::move(match_program_p)) {}

 public:
  const MatchProgram& GetMatchProgram() const { return match_program; }
  const PEGKeywordHelper& GetKeywordHelper() const { return *keyword_helper; }
  const Tokenizer& GetTokenizer() const { return *tokenizer; }

 public:
  static const CompiledGrammar& Base();
  static CompiledGrammar Create();
  static CompiledGrammar Compile(ParsedGrammar& grammar);

 private:
  MatcherAllocator allocator;
  std::unique_ptr<PEGKeywordHelper> keyword_helper;
  std::unique_ptr<Tokenizer> tokenizer;
  compiled_rules_map_t rules;
  MatchProgram match_program;
};

}  // namespace duckdb
