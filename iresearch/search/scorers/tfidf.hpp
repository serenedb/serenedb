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

#pragma once

#include <cmath>

#include "iresearch/search/detail/column_collector.hpp"
#include "iresearch/search/scorers/scorer.hpp"

namespace irs {

inline score_t TfIdfIdf(uint64_t docs_with_field,
                        uint64_t docs_with_term) noexcept {
  return static_cast<score_t>(
    std::log1p((docs_with_field + 1.0) / (docs_with_term + 1.0)));
}

struct TFIDFStats {
  score_t value;
};

class TFIDF final : public irs::ScorerBase<TFIDF, TFIDFStats> {
 public:
  static constexpr std::string_view type_name() noexcept { return "tfidf"; }

  static constexpr bool WITH_NORMS() noexcept { return false; }

  static constexpr bool BOOST_AS_SCORE() noexcept { return false; }

  struct Options {
    using Owner = TFIDF;
    bool with_norms = WITH_NORMS();
    bool boost_as_score = BOOST_AS_SCORE();
    bool operator==(const Options&) const = default;
  };

  static ScoreBoundType BoundTypeOf(const Options& opts) noexcept {
    return opts.with_norms ? ScoreBoundType::DivNorm : ScoreBoundType::MaxFreq;
  }

  static TrackedUniquePtr<TFIDF> Make(TrackedAllocator<> alloc,
                                      const Options& opts) {
    return MakeTrackedUnique<TFIDF>(alloc, opts.with_norms,
                                    opts.boost_as_score);
  }

  explicit TFIDF(bool normalize = WITH_NORMS(),
                 bool boost_as_score = BOOST_AS_SCORE()) noexcept
    : _normalize{normalize}, _boost_as_score{boost_as_score} {}

  void collect(byte_type* stats_buf, const irs::FieldCollector* field,
               const irs::TermCollector* term, StatsArena&) const final;

  IndexFeatures GetIndexFeatures() const noexcept final {
    if (normalize()) {
      return IndexFeatures::Freq | IndexFeatures::Norm;
    }

    return IndexFeatures::Freq;
  }

  ScoreFunction PrepareScorer(const ScoreContext& ctx) const final;

  void Explain(const ScoreContext& ctx, const explain::SlotStats* stats,
               explain::Node& out) const final;

  ScoreBoundWriter::ptr PrepareScoreBoundWriter(
    TrackedAllocator<> alloc) const final;

  ScoreBoundSource::ptr PrepareScoreBoundSource(PlanMemory& memory) const final;

  bool HasScoreBounds() const noexcept final { return true; }

  bool Compatible(const ScorerOptions& persisted) const noexcept final;

  bool equals(const Scorer& other) const noexcept final;

  std::string ToString() const final;

  Options GetOptions() const noexcept {
    return {.with_norms = _normalize, .boost_as_score = _boost_as_score};
  }

  bool normalize() const noexcept { return _normalize; }

  bool use_boost_as_score() const noexcept { return _boost_as_score; }

 private:
  bool _normalize;
  bool _boost_as_score;
};

}  // namespace irs
