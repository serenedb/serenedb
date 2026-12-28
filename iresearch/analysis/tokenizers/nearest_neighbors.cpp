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

#include "iresearch/analysis/tokenizers/nearest_neighbors.hpp"

#include <string_view>

#include "iresearch/analysis/token_batch.hpp"
#include "iresearch/analysis/typed_tokenizer_impl.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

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
  auto model = fast_text::GetOrBuildModel(ctx.cache, opts.model_location);
  return std::make_unique<NearestNeighborsTokenizer>(opts, std::move(model));
}

NearestNeighborsTokenizer::NearestNeighborsTokenizer(const Options& options,
                                                     model_ptr model) noexcept
  : TypedTokenizer{kTraits}, _model{std::move(model)}, _top_k{options.top_k} {
  SDB_ASSERT(_model);
}

template<TokenLayout Layout>
bool NearestNeighborsTokenizer::DoFill(duckdb::string_t raw, TokenSink& sink) {
  uint32_t pos = 0;
  _model->ForEachToken(raw.AsView(), [&](std::string_view token) {
    _model->Nearest(token, _top_k, _scratch, _neighbors);
    if (_neighbors.empty()) {
      return;
    }
    ++pos;
    for (const auto& neighbor : _neighbors) {
      const auto word = _model->Entry(neighbor.word);
      sink.Emit<Layout>(word.data(), static_cast<uint32_t>(word.size()), pos);
    }
  });
  return true;
}

template class TypedTokenizer<NearestNeighborsTokenizer>;

}  // namespace irs::analysis
