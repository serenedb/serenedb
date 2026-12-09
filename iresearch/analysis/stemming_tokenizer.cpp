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

#include "stemming_tokenizer.hpp"

#include <absl/algorithm/container.h>
#include <libstemmer.h>

#include <array>
#include <string>
#include <string_view>

#include "iresearch/analysis/token_batch.hpp"
#include "iresearch/analysis/typed_tokenizer_impl.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs::analysis {

TokenTraits StemmingTokenizer::ResolveTraits(const Options& options) {
  static constexpr std::array<std::string_view, 5> kStemsLeaveAscii{
    "eo", "fr", "pt", "sr", "tr",
  };
  return {
    .unique = true,
    .offsets = true,
    .keeps_ascii =
      !absl::c_linear_search(kStemsLeaveAscii, options.locale.GetLanguage()),
  };
}

StemmingTokenizer::StemmingTokenizer(TrackedAllocator<> alloc,
                                     const Options& options)
  : TypedTokenizer{alloc, ResolveTraits(options)}, _cache{Scratch()} {
  if (options.locale.IsBogus()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("stem_words: invalid locale"));
  }
  const TrackedString language{options.locale.GetLanguage(), Scratch()};
  _stemmer = make_stemmer_ptr(language.c_str(), nullptr);
}

template<TokenLayout Layout, typename Sink>
IRS_FORCE_INLINE void EmitStem(const duckdb::string_t& stem, Sink& sink) {
  if (stem.IsInlined()) [[likely]] {
    sink.template Emit<Layout>(stem);
    return;
  }
  sink.template Emit<Layout>(stem.GetData(),
                             static_cast<uint32_t>(stem.GetSize()));
}

template<TokenLayout Layout, typename Sink>
bool StemmingTokenizer::DoFill(const duckdb::string_t& raw, Sink& sink) {
  if (const auto* stem = _cache.Find(raw)) [[likely]] {
    EmitStem<Layout>(*stem, sink);
    return true;
  }
  if (!_stemmer || !FitsStemmer(raw.GetSize())) {
    sink.template Emit<Layout>(raw);
    return true;
  }
  const auto stemmed = dict::StemUncached(_stemmer.get(), raw.AsView());
  if (!stemmed) {
    sink.template Emit<Layout>(raw);
    return true;
  }
  EmitStem<Layout>(_cache.Insert(raw, *stemmed), sink);
  return true;
}

template class TypedTokenizer<StemmingTokenizer>;
template struct TypedTokenStage<StemmingTokenizer>;

}  // namespace irs::analysis
