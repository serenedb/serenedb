////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2016 by EMC Corporation, All Rights Reserved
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
/// Copyright holder is EMC Corporation
///
/// @author Andrey Abramov
////////////////////////////////////////////////////////////////////////////////

#include "bm25.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/inlined_vector.h>
#include <absl/strings/str_cat.h>

#include <cstdint>
#include <exception>
#include <ranges>
#include <utility>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/formats/posting/score_bound_writer.hpp"
#include "iresearch/index/field_meta.hpp"
#include "iresearch/index/norm.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/collectors.hpp"
#include "iresearch/search/detail/column_collector.hpp"
#include "iresearch/search/detail/scale_score.hpp"
#include "iresearch/search/explain/factors.hpp"
#include "iresearch/search/scorers/score_function.hpp"
#include "iresearch/search/scorers/score_inputs.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/search/scorers/scorer_options.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/attribute_provider.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/empty.hpp"
#include "iresearch/utils/shared.hpp"

namespace irs {
namespace {

constexpr std::string_view kIdfExpression =
  "log(1 + (N - df + 0.5) / (df + 0.5))";

struct Bm15Formula {
  IRS_FORCE_INLINE score_t operator()(score_t tf) const noexcept {
    return num - num / (1.f + tf * norm_const_inv);
  }

  score_t num;
  score_t norm_const_inv;
};

template<bool HasScale>
struct Bm15Score final : public ScoreOperatorOf<Bm15Score<HasScale>> {
  Bm15Score(score_t boost, const BM25Stats& stats, const FreqBlockAttr* freq,
            const score_t* scale) noexcept
    : scale{scale},
      formula{boost * stats.idf, 1.f / stats.norm_const},
      freq{freq} {
    SDB_ASSERT(stats.norm_const != 0.f);
    SDB_ASSERT(this->freq);
  }

  template<ScoreMergeType MergeType = ScoreMergeType::Noop>
  IRS_FORCE_INLINE void ScoreImpl(score_t* res,
                                  scores_size_t n) const noexcept {
    ScoreFreqs<MergeType, HasScale>(res, n, freq->value, nullptr,
                                    TryGetValue(scale), formula);
  }

  [[no_unique_address]] utils::Need<HasScale, const score_t*> scale;
  Bm15Formula formula;
  const FreqBlockAttr* freq;
};

struct Bm25Formula {
  IRS_FORCE_INLINE score_t operator()(score_t tf, score_t dl) const noexcept {
    const score_t c1 = norm_const + norm_length * dl;
    return num - num * c1 / (c1 + tf);
  }

  score_t num;
  score_t norm_const;
  score_t norm_length;
};

template<bool HasScale>
struct Bm25Score final : public ScoreOperatorOf<Bm25Score<HasScale>> {
  Bm25Score(score_t boost, const BM25Stats& stats, const FreqBlockAttr* freq,
            const uint32_t* norm, const score_t* scale) noexcept
    : scale{scale},
      formula{boost * stats.idf, stats.norm_const, stats.norm_length},
      freq{freq},
      norm{norm} {}

  template<ScoreMergeType MergeType = ScoreMergeType::Noop>
  IRS_FORCE_INLINE void ScoreImpl(score_t* res,
                                  scores_size_t n) const noexcept {
    ScoreFreqs<MergeType, HasScale>(res, n, freq->value, norm,
                                    TryGetValue(scale), formula);
  }

  [[no_unique_address]] utils::Need<HasScale, const score_t*> scale;
  Bm25Formula formula;
  const FreqBlockAttr* freq;
  const uint32_t* norm;
};

}  // namespace

void BM25::collect(byte_type* stats_buf, const irs::FieldCollector* field,
                   const irs::TermCollector* term, StatsArena&) const {
  auto* stats = stats_cast(stats_buf);

  const auto docs_with_field = field ? field->docs_with_field : 0;
  const auto docs_with_term = term ? term->docs_with_term : 0;
  const auto total_term_freq = field ? field->total_term_freq : 0;

  stats->idf += Bm25Idf(docs_with_field, docs_with_term);
  SDB_ASSERT(stats->idf >= 0.f);

  if (!NeedsNorm()) {
    stats->norm_const = _k;
    return;
  }

  const score_t kb = _k * _b;

  stats->norm_const = _k - kb;
  if (total_term_freq && docs_with_field) {
    const auto avg_dl = static_cast<score_t>(total_term_freq) /
                        static_cast<score_t>(docs_with_field);
    stats->norm_length = kb / avg_dl;
  } else {
    stats->norm_length = kb;
  }
}

ScoreFunction BM25::PrepareScorer(const ScoreContext& ctx) const {
  if (IsBM1()) {
    return MakeScaleScore(ctx, ctx.boost * stats_cast(ctx.stats)->idf);
  }

  auto* freq = irs::get<FreqBlockAttr>(ctx.doc_attrs);

  if (!freq) {
    if (!_boost_as_score || 0.f == ctx.boost) {
      return ScoreFunction::Default();
    }

    return ScoreFunction::Constant(ctx.memory, ctx.boost);
  }

  auto* stats = stats_cast(ctx.stats);
  const auto* scale = ScaleOf(ctx);

  return Resolve(scale != nullptr, [&]<bool HasScale>() {
    if (IsBM15()) {
      return ScoreFunction::Make<Bm15Score<HasScale>>(ctx.memory, ctx.boost,
                                                      *stats, freq, scale);
    }

    const uint32_t* norm = NormsOf(ctx);

    return ScoreFunction::Make<Bm25Score<HasScale>>(ctx.memory, ctx.boost,
                                                    *stats, freq, norm, scale);
  });
}

void ExplainBm25Idf(const ScoreContext& ctx, score_t idf,
                    const explain::SlotStats* stats, explain::Node& out) {
  explain::AddBoost(out, ctx.boost);
  explain::AddIdf(out, idf, stats, kIdfExpression, &Bm25Idf);
  explain::AddScale(out, ctx, "boost * idf", "scale * boost * idf");
}

void BM25::Explain(const ScoreContext& ctx, const explain::SlotStats* stats,
                   explain::Node& out) const {
  const auto& own = *stats_cast(ctx.stats);
  if (IsBM1()) {
    ExplainBm25Idf(ctx, own.idf, stats, out);
    return;
  }
  if (!explain::FreqOf(ctx)) {
    explain::ExplainNoFreq(ctx, _boost_as_score, out);
    return;
  }
  explain::AddBoost(out, ctx.boost);
  explain::AddIdf(out, own.idf, stats, kIdfExpression, &Bm25Idf);
  auto& tf = explain::AddDetail(out, "tf", score_t{0});
  const auto freq = explain::AddFreq(tf, ctx);
  explain::AddDetail(tf, "k1", _k);
  if (IsBM15()) {
    tf.value = freq / (freq + own.norm_const);
    tf.expression = "freq / (freq + k1)";
  } else {
    explain::AddDetail(tf, "b", _b);
    const auto length = TermCountToScore(explain::AddLength(tf, ctx));
    explain::AddAverageLength(tf, _k * _b / own.norm_length, stats);
    const auto c1 = own.norm_const + own.norm_length * length;
    tf.value = freq / (freq + c1);
    tf.expression = "freq / (freq + k1 * (1 - b + b * dl / avgdl))";
  }
  out.expression = "boost * idf * tf";
}

ScoreBoundWriter::ptr BM25::PrepareScoreBoundWriter(
  TrackedAllocator<> alloc) const {
  if (IsBM1()) {
    SDB_ASSERT(BoundTypeOf(GetOptions()) == ScoreBoundType::None);
    return {};
  }
  if (IsBM15()) {
    SDB_ASSERT(BoundTypeOf(GetOptions()) == ScoreBoundType::MaxFreq);
    return MakeTrackedUnique<FreqNormWriter<kScoreBoundMaxFreq>>(alloc);
  }
  if (IsBM11()) {
    SDB_ASSERT(BoundTypeOf(GetOptions()) == ScoreBoundType::DivNorm);
    return MakeTrackedUnique<FreqNormWriter<kScoreBoundDivNorm>>(alloc);
  }
  SDB_ASSERT(BoundTypeOf(GetOptions()) == ScoreBoundType::MinNorm);
  if (_approximate) {
    return MakeTrackedUnique<FreqNormWriter<kScoreBoundAvgDL>>(alloc, _b);
  }
  return MakeTrackedUnique<FreqNormWriter<kScoreBoundBM25>>(alloc, _b);
}

ScoreBoundSource::ptr BM25::PrepareScoreBoundSource(PlanMemory& memory) const {
  if (IsBM1()) {
    SDB_ASSERT(BoundTypeOf(GetOptions()) == ScoreBoundType::None);
    return {};
  }
  if (IsBM15()) {
    SDB_ASSERT(BoundTypeOf(GetOptions()) == ScoreBoundType::MaxFreq);
    return MakeArenaUnique<FreqNormSource<kScoreBoundFreq>>(memory);
  }
  SDB_ASSERT(BoundTypeOf(GetOptions()) != ScoreBoundType::None);
  return MakeArenaUnique<FreqNormSource<kScoreBoundFreq | kScoreBoundNorm>>(
    memory);
}

bool BM25::Compatible(const ScorerOptions& persisted) const noexcept {
  const auto type = BoundTypeOf(GetOptions());
  if (type == ScoreBoundType::None || type != irs::BoundTypeOf(persisted)) {
    return false;
  }
  if (type != ScoreBoundType::MinNorm) {
    return true;
  }
  const auto* other = std::get_if<Options>(&persisted.params);
  return other && other->b == _b && other->approximate == _approximate;
}

std::string BM25::ToString() const {
  return absl::StrCat("bm25(k1=", _k, ", b=", _b, ")");
}

bool BM25::equals(const Scorer& other) const noexcept {
  if (!Scorer::equals(other)) {
    return false;
  }
  const auto& p = irs::utils::downCast<BM25>(other);
  return p._k == _k && p._b == _b;
}

}  // namespace irs
