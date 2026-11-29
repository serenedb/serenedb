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
#include <vector>

#include "iresearch/analysis/process_tokens.hpp"
#include "iresearch/analysis/stopword_set.hpp"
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
    std::vector<std::string> mask;
    std::string stopwords_path;
  };

  static duckdb::LogicalTypeId Terms(const Options& /*options*/,
                                     const duckdb::LogicalType& input) {
    return TextOrBytes(type_name(), input);
  }
  static constexpr TokenTraits kTraits{
    .unique = true, .offsets = true, .stable = true, .keeps_ascii = true};
  static ptr Make(const Options& opts, const MakeContext& ctx);

  static constexpr std::string_view type_name() noexcept {
    return "remove_stopwords";
  }

  explicit StopwordsTokenizer(
    duckdb::shared_ptr<const StopwordSet> stopwords) noexcept;

  template<TokenLayout Layout, typename Sink>
  IRS_FORCE_INLINE bool DoFill(const duckdb::string_t& value, Sink& sink);

 private:
  duckdb::shared_ptr<const StopwordSet> _stopwords;
};

}  // namespace irs::analysis
