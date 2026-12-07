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
#include <duckdb/storage/shared_object_cache.hpp>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/analysis/expand_tokens.hpp"
#include "iresearch/analysis/text/dict/string_table.hpp"
#include "iresearch/analysis/tokenizer.hpp"
#include "iresearch/utils/containers/tracked_buffer.hpp"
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

  struct State final : duckdb::ObjectCacheEntry {
    static constexpr std::string_view ObjectType() {
      return "wordnet_synonyms_state";
    }

    std::string GetObjectType() final { return std::string{ObjectType()}; }

    ~State() final {
      text.Free(TrackedAllocator<>{budget});
      ids.Free(TrackedAllocator<>{budget});
    }

    duckdb::optional_idx GetEstimatedCacheMemory() const final {
      return text.capacity() + ids.capacity() * sizeof(std::string_view) +
             mapping.MemoryBytes();
    }

    std::span<const std::string_view> Ids(Group group) const noexcept {
      return {ids.data() + group.begin, group.size};
    }

    LocalBudget budget;
    containers::TrackedBuffer<char> text;
    containers::TrackedBuffer<std::string_view> ids;
    SynonymsMap mapping{TrackedAllocator<>{budget}};
  };

  struct Options {
    using Owner = WordnetSynonymsTokenizer;
    // Inline synonyms file content (Wordnet `s(...)` lines).
    std::string synonyms_text;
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

  static duckdb::unique_ptr<State> MakeState(std::string_view text);

  explicit WordnetSynonymsTokenizer(
    duckdb::shared_ptr<const State> state) noexcept;

  template<TokenLayout Layout, typename Sink>
  IRS_FORCE_INLINE bool DoFill(const duckdb::string_t& value, Sink& sink);

 private:
  duckdb::shared_ptr<const State> _state;
};

}  // namespace irs::analysis
