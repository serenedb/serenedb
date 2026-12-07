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

#include <duckdb/storage/shared_object_cache.hpp>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/analysis/expand_tokens.hpp"
#include "iresearch/analysis/text/dict/string_table.hpp"
#include "iresearch/analysis/tokenizer.hpp"
#include "iresearch/utils/containers/tracked_buffer.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs::analysis {

class SolrSynonymsTokenizer final
  : public TypedTokenizer<SolrSynonymsTokenizer>,
    public TypedTokenExpander<SolrSynonymsTokenizer>,
    private util::Noncopyable {
 public:
  // synonyms_list represents either a full synonym line from Solr format,
  // or split halves (left/right side of '=>' for one-way mappings)
  // Examples:
  //   Full line:  ["i-pod", "i pod", "ipod"]
  //   Split form: "i-pod, i pod => ipod"
  //               |------------|  |----|
  //                  left side     right side
  //               ["i-pod", "i pod"] ["ipod"]
  using SynonymsList = std::vector<std::string_view>;

  struct SynonymsLine;
  using SynonymsLines = std::vector<SynonymsLine>;
  using SynonymsMap =
    dict::StringMap<dict::TermList, containers::TrackedFlatHashMap>;

  // Represents a parsed synonym line from Solr format.
  // - If 'in' is empty: this is a bidirectional synonym (full line)
  //   Example: "i-pod, i pod, ipod" -> in=[], out=["i-pod", "i pod", "ipod"]
  // - If 'in' is non-empty: this is a one-way mapping ('=>' was present)
  //   Example: "i-pod, i pod => ipod" -> in=["i-pod", "i pod"], out=["ipod"]
  struct SynonymsLine final {
    SynonymsList in;
    SynonymsList out;

    bool operator==(const SynonymsLine& line) const = default;
  };

  struct State final : duckdb::ObjectCacheEntry {
    static constexpr std::string_view ObjectType() {
      return "solr_synonyms_state";
    }

    std::string GetObjectType() final { return std::string{ObjectType()}; }

    ~State() final {
      text.Free(TrackedAllocator<>{budget});
      words.Free(TrackedAllocator<>{budget});
    }

    duckdb::optional_idx GetEstimatedCacheMemory() const final {
      return text.capacity() + words.capacity() * sizeof(std::string_view) +
             synonyms.MemoryBytes();
    }

    LocalBudget budget;
    containers::TrackedBuffer<char> text;
    containers::TrackedBuffer<std::string_view> words;
    SynonymsMap synonyms{TrackedAllocator<>{budget}};
  };

  struct Options {
    using Owner = SolrSynonymsTokenizer;
    // Inline synonyms file content (Solr format).
    std::string synonyms_text;
  };

  static constexpr TokenTraits kTraits{
    .explicit_pos = true,
    .offsets = true,
    .stable = true,
  };
  static Tokenizer::ptr Make(const Options& opts, const MakeContext& ctx);

  static constexpr std::string_view type_name() noexcept {
    return "expand_solr_synonyms";
  }

  static SynonymsLines ParseSynonymsLines(std::string_view input);
  static duckdb::unique_ptr<State> MakeState(std::string_view text);

  explicit SolrSynonymsTokenizer(
    duckdb::shared_ptr<const State> state) noexcept;

  template<TokenLayout Layout, typename Sink>
  IRS_FORCE_INLINE bool DoFill(const duckdb::string_t& value, Sink& sink);

 private:
  duckdb::shared_ptr<const State> _state;
};

}  // namespace irs::analysis
