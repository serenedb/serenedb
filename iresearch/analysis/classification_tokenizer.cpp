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

#include "classification_tokenizer.hpp"

#include <fasttext.h>

#include <istream>
#include <string_view>

#include "iresearch/analysis/fast_text_model.hpp"
#include "iresearch/analysis/token_batch.hpp"
#include "iresearch/analysis/typed_tokenizer_impl.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs::analysis {

Tokenizer::ptr ClassificationTokenizer::Make(const Options& opts,
                                             const MakeContext& ctx) {
  if (opts.model_location.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("classify_text: empty model location"));
  }
  if (opts.top_k <= 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("classify_text: top_k must be positive"));
  }
  if (opts.threshold < 0.0 || opts.threshold > 1.0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("classify_text: threshold must be in [0, 1]"));
  }
  auto model = irs::fast_text::GetOrBuildModel<fasttext::FastText>(
    ctx.cache, opts.model_location);
  return std::make_unique<ClassificationTokenizer>(opts, std::move(model));
}

ClassificationTokenizer::ClassificationTokenizer(const Options& options,
                                                 model_ptr model) noexcept
  : TypedTokenizer{kTraits},
    _model{std::move(model)},
    _threshold{options.threshold},
    _top_k{options.top_k} {
  SDB_ASSERT(_model);
}

template<TokenLayout Layout>
bool ClassificationTokenizer::DoFill(duckdb::string_t raw, TokenSink& sink) {
  fast_text::TextBuf text{raw.AsView()};
  std::istream ss{&text};
  _predictions.clear();
  _model->predictLine(ss, _predictions, _top_k, static_cast<float>(_threshold));

  for (const auto& [score, label] : _predictions) {
    sink.Emit<Layout>(label.data(), static_cast<uint32_t>(label.size()), 1);
  }
  return true;
}

template class TypedTokenizer<ClassificationTokenizer>;

}  // namespace irs::analysis
