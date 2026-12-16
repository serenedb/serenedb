////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include <cstdint>
#include <iresearch/storage/shared_object_cache.hpp>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/analysis/expand_tokens.hpp"
#include "iresearch/analysis/text/dict/string_table.hpp"
#include "iresearch/analysis/tokenizer.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs::analysis {

class WordnetSynonymsTokenizer final
  : public TypedTokenizer<WordnetSynonymsTokenizer>,
    public TypedTokenExpander<WordnetSynonymsTokenizer>,
    private util::Noncopyable {
 public:
  struct Group {
    uint32_t begin;
    uint32_t size;
  };

  using SynonymsMap = dict::StringMap<Group, containers::TrackedFlatHashMap>;

  struct State : duckdb::ObjectCacheEntry, Tracked {
    explicit State(TrackedAllocator<> alloc) noexcept : budget{alloc} {}

    static constexpr std::string_view ObjectType() {
      return "wordnet_synonyms_state";
    }

    std::string GetObjectType() final { return std::string{ObjectType()}; }

    duckdb::optional_idx GetEstimatedCacheMemory() const final {
      return text.get_deleter().count +
             ids.get_deleter().count * sizeof(std::string_view) +
             mapping.MemoryBytes();
    }
    bool CountsOwnMemory() const final { return true; }

    std::span<const std::string_view> Ids(Group group) const noexcept {
      return {ids.get() + group.begin, group.size};
    }

    LocalBudget budget;
    TrackedUniquePtr<char[]> text;
    TrackedUniquePtr<std::string_view[]> ids;
    SynonymsMap mapping{TrackedAllocator<>{budget}};
  };

  struct Options {
    using Owner = WordnetSynonymsTokenizer;
    // Inline synonyms file content (Wordnet `s(...)` lines).
    TrackedString synonyms_text{TrackedAllocator<char>{GlobalAccount()}};
  };

  static constexpr TokenTraits kTraits{
    .explicit_pos = true,
    .offsets = true,
    .stable = true,
  };
  static Tokenizer::ptr Make(const Options& opts, const MakeContext& ctx);

  static constexpr std::string_view type_name() noexcept {
    return "expand_wordnet_synonyms";
  }

  static std::unique_ptr<State> MakeState(TrackedAllocator<> account,
                                          std::string_view text);

  WordnetSynonymsTokenizer(TrackedAllocator<> alloc,
                           std::shared_ptr<const State> state) noexcept;

  template<TokenLayout Layout, typename Sink>
  IRS_FORCE_INLINE bool DoFill(const duckdb::string_t& value, Sink& sink);

 private:
  std::shared_ptr<const State> _state;
};

extern template class TypedTokenizer<WordnetSynonymsTokenizer>;
extern template struct TypedTokenExpander<WordnetSynonymsTokenizer>;

}  // namespace irs::analysis
