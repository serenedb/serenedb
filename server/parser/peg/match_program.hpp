////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "server/parser/peg/matcher/matcher.hpp"

namespace duckdb {

enum class MatchOp : uint8_t {
  KEYWORD,
  CHOICE,
  ATOMIC,
  LIST,
  COMMA_LIST,
  CHAIN,
  REPEAT,
  MEMOIZED,
};

struct MatchNode {
  static constexpr uint8_t OPTIONAL = 1;
  static constexpr uint8_t COLLAPSIBLE = 2;
  static constexpr uint8_t NO_SUGGESTIONS = 4;

  MatchOp op = MatchOp::KEYWORD;
  uint8_t flags = 0;
  union {
    uint16_t child_count = 0;
    uint16_t symbol;
    uint16_t chain_level;
    uint16_t packrat_slot;
  };
  uint32_t start_slot = 0;
  union {
    uint32_t first_child = 0;
    uint32_t atomic;
    uint32_t chain;
  };
  uint32_t rule = 0;
};

struct ChainLevel {
  uint32_t first_child;
  uint32_t rule;
  uint16_t child_count;
  uint16_t core;
};

struct MatchChain {
  uint32_t first_level;
  uint32_t prefix_slot;
  uint32_t suffix_slot;
};

struct StartBlock {
  static constexpr idx_t SLOTS = 64;
  static constexpr idx_t WEAK = 1;
  static constexpr idx_t FOLLOW = 2;
  static constexpr idx_t AFTER_NAME = 3;
  static constexpr idx_t CHECKED_WORDS = 4;
};

struct MatchProgram {
  explicit MatchProgram(const GrammarLiteralTable& literals)
    : literals(literals) {}

  static constexpr idx_t ROOT = 0;

  std::vector<MatchNode> nodes;
  std::vector<std::reference_wrapper<const AtomicMatcher>> atomics;
  std::vector<const CompiledGrammarRule*> rules;
  std::vector<MatchChain> chains;
  std::vector<ChainLevel> chain_levels;
  std::vector<uint64_t> start_rows;
  uint32_t first_unchecked_slot = 0;
  uint32_t name_slot = 0;
  uint16_t name_separator = TokenSymbol::PAST_THE_END;
  idx_t row_words = 0;
  idx_t packrat_slots = 0;
  std::vector<const Matcher*> node_matchers;
  const GrammarLiteralTable& literals;
};

MatchProgram BuildMatchProgram(const MatcherAllocator& matchers,
                               const GrammarLiteralTable& literals,
                               const Matcher& root);

ParseResult* MatchStatement(const MatchProgram& program,
                            TokenIterator& token_iterator,
                            ParseResultAllocator& allocator,
                            idx_t& max_token_index);
void RecognizeStatements(const MatchProgram& program,
                         TokenIterator& token_iterator, Allocator& memory,
                         std::vector<MatcherSuggestion>& suggestions,
                         bool annotate_tokens = false);

}  // namespace duckdb
