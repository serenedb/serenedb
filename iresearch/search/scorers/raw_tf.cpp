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

#include "raw_tf.hpp"

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/formats/posting/score_bound_writer.hpp"
#include "iresearch/search/explain/factors.hpp"
#include "iresearch/search/scorers/score_function.hpp"
#include "iresearch/search/scorers/score_inputs.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/search/scorers/scorer_options.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/empty.hpp"
#include "iresearch/utils/shared.hpp"

namespace irs {
namespace {

struct RawTfFormula {
  IRS_FORCE_INLINE score_t operator()(score_t tf) const noexcept {
    return boost * tf;
  }

  score_t boost;
};

template<bool HasScale>
struct RawTfScore final : public ScoreOperatorOf<RawTfScore<HasScale>> {
  RawTfScore(score_t boost, const FreqBlockAttr* freq,
             const score_t* scale) noexcept
    : freq{freq}, scale{scale}, formula{boost} {
    SDB_ASSERT(this->freq);
  }

  template<ScoreMergeType MergeType = ScoreMergeType::Noop>
  IRS_FORCE_INLINE void ScoreImpl(score_t* IRS_RESTRICT res,
                                  scores_size_t n) const noexcept {
    ScoreFreqs<MergeType, HasScale>(res, n, freq->value, nullptr,
                                    TryGetValue(scale), formula);
  }

  const FreqBlockAttr* freq;
  [[no_unique_address]] utils::Need<HasScale, const score_t*> scale;
  RawTfFormula formula;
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

  const auto* scale = ScaleOf(ctx);

  return Resolve(scale != nullptr, [&]<bool HasScale>() {
    return ScoreFunction::Make<RawTfScore<HasScale>>(ctx.memory, ctx.boost,
                                                     freq, scale);
  });
}

ScoreBoundWriter::ptr RawTF::PrepareScoreBoundWriter(
  TrackedAllocator<> alloc) const {
  return MakeTrackedUnique<FreqNormWriter<kScoreBoundMaxFreq>>(alloc);
}

ScoreBoundSource::ptr RawTF::PrepareScoreBoundSource(PlanMemory& memory) const {
  return MakeArenaUnique<FreqNormSource<kScoreBoundFreq>>(memory);
}

bool RawTF::Compatible(const ScorerOptions& persisted) const noexcept {
  return irs::BoundTypeOf(persisted) == BoundTypeOf(Options{});
}

}  // namespace irs
