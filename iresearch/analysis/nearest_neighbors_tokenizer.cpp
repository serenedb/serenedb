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

#include "nearest_neighbors_tokenizer.hpp"

#include <fasttext.h>

#include <istream>
#include <string_view>

#include "iresearch/analysis/fast_text_model.hpp"
#include "iresearch/analysis/token_batch.hpp"
#include "iresearch/analysis/typed_tokenizer_impl.hpp"
#include "iresearch/utils/fasttext_utils.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs::analysis {

Tokenizer::ptr NearestNeighborsTokenizer::Make(const Options& opts,
                                               const MakeContext& ctx) {
  if (opts.model_location.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("find_nearest_words: empty model location"));
  }
  if (opts.top_k <= 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("find_nearest_words: top_k must be positive"));
  }
  auto model = irs::fast_text::GetOrBuildModel<fasttext::ImmutableFastText>(
    ctx.cache, opts.model_location);
  return MakeTrackedObject<NearestNeighborsTokenizer>(ctx.alloc, opts,
                                                      std::move(model));
}

NearestNeighborsTokenizer::NearestNeighborsTokenizer(TrackedAllocator<> alloc,
                                                     const Options& options,
                                                     model_ptr model) noexcept
  : TypedTokenizer{alloc, kTraits},
    _model{std::move(model)},
    _line_token_ids{fast_text::MakeVector<int32_t>(Scratch())},
    _line_token_label_ids{fast_text::MakeVector<int32_t>(Scratch())},
    _neighbors{
      fast_text::MakeVector<std::pair<fasttext::real, int32_t>>(Scratch())},
    _top_k{options.top_k} {
  SDB_ASSERT(_model);

  _model_dict = _model->getDictionary();
  SDB_ASSERT(_model_dict);
}

template<TokenLayout Layout>
bool NearestNeighborsTokenizer::DoFill(duckdb::string_t raw, TokenSink& sink) {
  fast_text::TextBuf text{raw.AsView()};
  std::istream ss{&text};

  _model_dict->getLine(ss, _line_token_ids, _line_token_label_ids);

  uint32_t pos = 0;
  for (const auto token_id : _line_token_ids) {
    _model->getNearestWords(_model_dict->getWord(token_id), _top_k, _neighbors);
    if (_neighbors.empty()) {
      continue;
    }
    ++pos;
    for (const auto& [score, id] : _neighbors) {
      const auto& word = _model_dict->getWord(id);
      sink.Emit<Layout>(word.data(), static_cast<uint32_t>(word.size()), pos);
    }
  }
  return true;
}

template class TypedTokenizer<NearestNeighborsTokenizer>;

}  // namespace irs::analysis
