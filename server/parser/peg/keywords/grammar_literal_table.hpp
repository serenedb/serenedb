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

#include <absl/hash/hash.h>
#include <absl/strings/match.h>

#include <array>
#include <bit>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/bits/swar.hpp"
#include "iresearch/utils/hash/probe.hpp"
#include "iresearch/utils/icu/segment/case.hpp"
#include "server/parser/peg/literal_info.hpp"
#include "server/parser/peg/parser.hpp"

namespace duckdb {

class ParsedGrammar;

struct KeywordRule {
  std::string_view name;
  keyword_categories_t category;
};

class LiteralKey {
 public:
  explicit LiteralKey(std::string_view text)
    : ends(std::bit_cast<std::array<uint64_t, 2>>(
        irs::analysis::casing::CaseConvertAscii<true>(
          std::bit_cast<irs::simd::U8x16>(SwarEnds(text))))),
      size(static_cast<uint32_t>(text.size())) {}

  bool operator==(const LiteralKey& other) const = default;
  template<typename H>
  friend H AbslHashValue(H state, const LiteralKey& key) {
    return H::combine(std::move(state), key.ends[0], key.ends[1]);
  }

 private:
  std::array<uint64_t, 2> ends;
  uint32_t size;
};

//! Immutable after construction, including literals only present in
//! keyword-category rules.
class GrammarLiteralTable {
 public:
  struct Literal {
    LiteralKey key;
    LiteralInfo info;
    std::string text;
  };

  GrammarLiteralTable(const ParsedGrammar& grammar,
                      std::span<const KeywordRule> keyword_rules);
  GrammarLiteralTable(const GrammarLiteralTable&) = delete;
  GrammarLiteralTable& operator=(const GrammarLiteralTable&) = delete;

  uint32_t CacheId() const { return cache_id; }

  LiteralInfo Lookup(std::string_view text) const {
    if (text.empty() || text.size() > max_literal_length ||
        !first_bytes[static_cast<uint8_t>(text[0])]) {
      return LiteralInfo();
    }
    if (text.size() == 1) {
      return single_byte_literals[static_cast<uint8_t>(text[0])];
    }
    const auto id = literal_ids[FindSlot(text)];
    return id ? literals[id - 1].info : LiteralInfo();
  }

  const std::vector<Literal>& Literals() const { return literals; }

 private:
  static constexpr idx_t BYTE_VALUES = 256;
  static constexpr idx_t INITIAL_SLOTS = 2048;

  idx_t FindSlot(std::string_view text) const {
    const LiteralKey key(text);
    return irs::ProbeSlots(
      literal_ids.size(), absl::HashOf(key), [&](size_t slot) {
        if (!literal_ids[slot]) {
          return true;
        }
        const auto& literal = literals[literal_ids[slot] - 1];
        return literal.key == key &&
               (text.size() <= SwarEnds::MAX_TEXT_SIZE ||
                absl::EqualsIgnoreCase(literal.text, text));
      });
  }

  void AddLiterals(const PEGExpression& expression);
  void AddKeywords(const ParsedGrammar& grammar,
                   const KeywordRule& keyword_rule, std::string_view rule_name,
                   std::vector<std::string_view>& active_rules);
  void AddKeywords(const ParsedGrammar& grammar,
                   const KeywordRule& keyword_rule,
                   const PEGExpression& expression,
                   std::vector<std::string_view>& active_rules);
  LiteralInfo& Add(std::string_view text);
  void Grow();

 private:
  const uint32_t cache_id;
  idx_t max_literal_length = 0;
  std::vector<Literal> literals;
  std::vector<uint16_t> literal_ids;
  std::array<bool, BYTE_VALUES> first_bytes{};
  std::array<LiteralInfo, BYTE_VALUES> single_byte_literals;
};

}  // namespace duckdb
