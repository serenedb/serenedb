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

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/search/scorers/score_function.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace irs {

class ScaleScore : public ScoreOperatorOf<ScaleScore> {
 public:
  ScaleScore(const score_t* scale, score_t constant) noexcept
    : _constant{constant}, _scale{scale} {
    SDB_ASSERT(scale);
  }

  template<ScoreMergeType MergeType = ScoreMergeType::Noop>
  IRS_FORCE_INLINE void ScoreImpl(score_t* res, size_t n) const noexcept {
    for (scores_size_t i = 0; i != n; ++i) {
      Merge<MergeType>(res[i], _scale[i] * _constant);
    }
  }

 private:
  score_t _constant;
  const score_t* _scale;
};

inline ScoreFunction MakeScaleScore(const ScoreContext& ctx, score_t value) {
  const auto* scale = irs::get<ScaleBlockAttr>(ctx.doc_attrs);
  if (!scale) {
    return ScoreFunction::Constant(value);
  }
  return ScoreFunction::Make<ScaleScore>(scale->value, value);
}

}  // namespace irs
