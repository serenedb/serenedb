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

#include "iresearch/index/field_meta.hpp"
#include "iresearch/search/scorers/scorer.hpp"

namespace irs {

class RawTF final : public irs::ScorerBase<RawTF, void> {
 public:
  static constexpr std::string_view type_name() noexcept { return "raw_tf"; }

  struct Options {
    using Owner = RawTF;
    bool operator==(const Options&) const = default;
  };

  static ScoreBoundType BoundTypeOf(const Options&) noexcept {
    return ScoreBoundType::MaxFreq;
  }

  static TrackedUniquePtr<RawTF> Make(TrackedAllocator<> alloc,
                                      const Options&) {
    return MakeTrackedUnique<RawTF>(alloc);
  }

  RawTF() noexcept = default;

  IndexFeatures GetIndexFeatures() const noexcept final {
    return IndexFeatures::Freq;
  }

  ScoreBoundWriter::ptr PrepareScoreBoundWriter(
    TrackedAllocator<> alloc) const final;

  ScoreBoundSource::ptr PrepareScoreBoundSource(PlanMemory& memory) const final;

  bool HasScoreBounds() const noexcept final { return true; }

  bool Compatible(const ScorerOptions& persisted) const noexcept final;

  ScoreFunction PrepareScorer(const ScoreContext& ctx) const final;

  void Explain(const ScoreContext& ctx, const explain::SlotStats* stats,
               explain::Node& out) const final;
};

}  // namespace irs
