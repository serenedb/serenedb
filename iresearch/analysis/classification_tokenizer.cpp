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
  return MakeTrackedObject<ClassificationTokenizer>(ctx.alloc, opts,
                                                    std::move(model));
}

ClassificationTokenizer::ClassificationTokenizer(TrackedAllocator<> alloc,
                                                 const Options& options,
                                                 model_ptr model) noexcept
  : TypedTokenizer{alloc, kTraits},
    _model{std::move(model)},
    _words{fast_text::MakeVector<int32_t>(Scratch())},
    _labels{fast_text::MakeVector<int32_t>(Scratch())},
    _predictions{
      fast_text::MakeVector<std::pair<fasttext::real, int32_t>>(Scratch())},
    _threshold{options.threshold},
    _top_k{options.top_k} {
  SDB_ASSERT(_model);
  _model_dict = _model->getDictionary();
  SDB_ASSERT(_model_dict);
}

template<TokenLayout Layout>
bool ClassificationTokenizer::DoFill(duckdb::string_t raw, TokenSink& sink) {
  fast_text::TextBuf text{raw.AsView()};
  std::istream ss{&text};
  _model->predictLine(ss, _words, _labels, _predictions, _top_k,
                      static_cast<float>(_threshold));

  for (const auto& [score, label] : _predictions) {
    const auto& name = _model_dict->getLabel(label);
    sink.Emit<Layout>(name.data(), static_cast<uint32_t>(name.size()), 1);
  }
  return true;
}

template class TypedTokenizer<ClassificationTokenizer>;

}  // namespace irs::analysis
