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

#include <libstemmer.h>

#include <string>
#include <string_view>

#include "iresearch/analysis/token_batch.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs::analysis {

StemmingTokenizer::StemmingTokenizer(const Options& options)
  : TypedTokenizer{kTraits} {
  if (options.locale.IsBogus()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("stem_words: invalid locale"));
  }
  const std::string language{options.locale.GetLanguage()};
  _stemmer = make_stemmer_ptr(language.c_str(), nullptr);
}

Tokenizer::ptr StemmingTokenizer::Make(const Options& opts,
                                       const MakeContext& /*ctx*/) {
  return std::make_unique<StemmingTokenizer>(opts);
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
  const auto stemmed =
    dict::StemUncached(_stemmer.get(), {raw.GetData(), raw.GetSize()});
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
