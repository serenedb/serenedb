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

#include <fasttext.h>

#include "iresearch/analysis/tokenizer.hpp"

namespace duckdb {

class SharedObjectCache;

}  // namespace duckdb
namespace irs::analysis {

class ClassificationTokenizer final
  : public TypedTokenizer<ClassificationTokenizer>,
    private util::Noncopyable {
 public:
  using model_ptr = duckdb::shared_ptr<const fasttext::FastText>;

  struct Options {
    using Owner = ClassificationTokenizer;
    std::string model_location;
    double threshold = 0.0;
    int32_t top_k = 1;
  };

  static constexpr std::string_view type_name() noexcept {
    return "classify_text";
  }

  static constexpr TokenTraits kTraits{
    .explicit_pos = true,
    .offsets = true,
  };
  static constexpr auto kTermType = duckdb::LogicalTypeId::VARCHAR;
  static ptr Make(const Options& opts, const MakeContext& ctx);

  ClassificationTokenizer(TrackedAllocator<> alloc, const Options& options,
                          model_ptr model) noexcept;

  template<TokenLayout Layout>
  bool DoFill(duckdb::string_t value, TokenSink& sink);

 private:
  model_ptr _model;
  std::shared_ptr<const fasttext::Dictionary> _model_dict;
  fasttext::Ids _words;
  fasttext::Ids _labels;
  fasttext::Predictions _predictions;
  double _threshold;
  int32_t _top_k;
};

extern template class TypedTokenizer<ClassificationTokenizer>;

}  // namespace irs::analysis
