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

#include <limits>

#include "iresearch/analysis/dict/snowball_stemmer.hpp"
#include "iresearch/analysis/dict/stem_cache.hpp"
#include "iresearch/analysis/process_tokens.hpp"
#include "iresearch/analysis/tokenizer.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/icu/locale_serde.hpp"

namespace irs::analysis {

// an tokenizer capable of stemming the text, treated as a single token,
// for supported languages
// expects UTF-8 encoded input
class StemmingTokenizer final : public TypedTokenizer<StemmingTokenizer>,
                                public TypedTokenStage<StemmingTokenizer>,
                                private util::Noncopyable {
 public:
  struct Options {
    using Owner = StemmingTokenizer;
    duckdb::text::Locale locale;
  };

  static TokenTraits ResolveTraits(const Options& options);

  static constexpr std::string_view type_name() noexcept {
    return "stem_words";
  }

  explicit StemmingTokenizer(const Options& options);

  template<TokenLayout Layout, typename Sink>
  IRS_FORCE_INLINE bool DoFill(const duckdb::string_t& value, Sink& sink);

  size_t UnaccountedMemory() const noexcept final {
    return _cache.UnaccountedMemory();
  }

  size_t MemoryUsage() const noexcept final { return _cache.MemoryBytes(); }

 private:
  static bool FitsStemmer(size_t size) noexcept {
    return size <= static_cast<size_t>(std::numeric_limits<int32_t>::max());
  }

  stemmer_ptr _stemmer;
  dict::StemCache _cache;
};

extern template class TypedTokenizer<StemmingTokenizer>;
extern template struct TypedTokenStage<StemmingTokenizer>;

}  // namespace irs::analysis
