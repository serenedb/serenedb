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

#include "iresearch/search/scorers/raw_tf.hpp"

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/search/explain/factors.hpp"
#include "iresearch/search/scorers/freq_score.hpp"
#include "iresearch/search/scorers/score_function.hpp"
#include "iresearch/search/scorers/score_inputs.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/compiler.hpp"

namespace irs {
namespace {

struct RawTfFormula {
  IRS_FORCE_INLINE score_t operator()(score_t tf) const noexcept {
    return boost * tf;
  }

  score_t boost;
};

}  // namespace

void RawTF::Explain(const ScoreContext& ctx, const explain::SlotStats*,
                    explain::Node& out) const {
  if (!explain::FreqOf(ctx)) {
    explain::ExplainNoFreq(ctx, false, out);
    return;
  }
  explain::AddBoost(out, ctx.boost);
  explain::AddFreq(out, ctx);
  out.expression = "boost * freq";
}

ScoreFunction RawTF::PrepareScorer(const ScoreContext& ctx) const {
  auto* freq = irs::get<FreqBlockAttr>(ctx.doc_attrs);
  if (!freq) {
    return ScoreFunction::Default();
  }

  return MakeFreqScore(RawTfFormula{ctx.boost}, freq, nullptr, ScaleOf(ctx));
}

}  // namespace irs
