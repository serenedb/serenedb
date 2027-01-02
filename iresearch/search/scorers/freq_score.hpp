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

#include <cstdint>
#include <utility>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/search/scorers/score_function.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/meta/empty.hpp"

namespace irs {

template<bool HasScale, typename Formula>
struct FreqScore : public ScoreOperatorOf<FreqScore<HasScale, Formula>> {
  FreqScore(Formula formula, const FreqBlockAttr* freq, const uint32_t* norm,
            const score_t* scale) noexcept
    : freq{freq}, norm{norm}, scale{scale}, formula{std::move(formula)} {}

  template<ScoreMergeType MergeType = ScoreMergeType::Noop>
  IRS_FORCE_INLINE void ScoreImpl(score_t* res,
                                  scores_size_t n) const noexcept {
    if constexpr (requires {
                    formula.template ScoreBlock<MergeType, HasScale>(
                      res, n, freq->value, norm, TryGetValue(scale));
                  }) {
      formula.template ScoreBlock<MergeType, HasScale>(
        res, n, freq->value, norm, TryGetValue(scale));
    } else {
      ScoreFreqs<MergeType, HasScale>(res, n, freq->value, norm,
                                      TryGetValue(scale), formula);
    }
  }

  const FreqBlockAttr* freq;
  const uint32_t* norm;
  [[no_unique_address]] utils::Need<HasScale, const score_t*> scale;
  Formula formula;
};

template<typename Formula>
ScoreFunction MakeFreqScore(Formula formula, const FreqBlockAttr* freq,
                            const uint32_t* norm, const score_t* scale) {
  return Resolve(scale != nullptr, [&]<bool HasScale> {
    return ScoreFunction::Make<FreqScore<HasScale, Formula>>(std::move(formula),
                                                             freq, norm, scale);
  });
}

}  // namespace irs
