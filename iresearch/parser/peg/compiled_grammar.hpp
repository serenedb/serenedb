////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/parser/peg/match_program.hpp"
#include "iresearch/parser/peg/parsed_grammar.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"

namespace duckdb {

using compiled_rules_map_t =
  case_insensitive_map_t<std::unique_ptr<CompiledGrammarRule>>;

struct CompiledGrammar {
 public:
  CompiledGrammar(MatcherAllocator&& allocator,
                  std::unique_ptr<PEGKeywordHelper>&& keyword_helper,
                  std::unique_ptr<Tokenizer>&& tokenizer,
                  compiled_rules_map_t&& rules, MatchProgram&& match_program);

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
