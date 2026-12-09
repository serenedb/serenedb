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

#include <string>

#include "iresearch/analysis/process_tokens.hpp"
#include "iresearch/analysis/stopword_set.hpp"
#include "iresearch/utils/containers/tracked_strings.hpp"
#include "iresearch/utils/tracked_strings_serde.hpp"
#include "tokenizer.hpp"

namespace duckdb {

class SharedObjectCache;

}  // namespace duckdb
namespace irs::analysis {

// An analyzer capable of masking the input, treated as a single token,
// if it is present in the configured list
class StopwordsTokenizer final : public TypedTokenizer<StopwordsTokenizer>,
                                 public TypedTokenStage<StopwordsTokenizer>,
                                 private util::Noncopyable {
 public:
  struct Options {
    using Owner = StopwordsTokenizer;
    containers::TrackedStrings mask{GlobalAccount()};
    std::string stopwords_path;
  };

  static constexpr TokenTraits kTraits{
    .unique = true, .offsets = true, .stable = true, .keeps_ascii = true};
  static ptr Make(const Options& opts, const MakeContext& ctx);

  static constexpr std::string_view type_name() noexcept {
    return "remove_stopwords";
  }

  StopwordsTokenizer(TrackedAllocator<> alloc,
                     duckdb::shared_ptr<const StopwordSet> stopwords) noexcept;

  template<TokenLayout Layout, typename Sink>
  IRS_FORCE_INLINE bool DoFill(const duckdb::string_t& value, Sink& sink);

 private:
  duckdb::shared_ptr<const StopwordSet> _stopwords;
};

extern template class TypedTokenizer<StopwordsTokenizer>;
extern template struct TypedTokenStage<StopwordsTokenizer>;

}  // namespace irs::analysis
