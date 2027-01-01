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

#include <cmath>

#include "iresearch/index/field_meta.hpp"
#include "iresearch/search/scorers/lm_similarity.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace irs {

class LMDirichlet final : public ShareScorer<LMDirichlet> {
 public:
  static constexpr std::string_view type_name() noexcept {
    return "lm_dirichlet";
  }

  static constexpr score_t MU() noexcept { return 2000.f; }

  struct Options {
    using Owner = LMDirichlet;
    float mu = MU();
    bool operator==(const Options&) const = default;
  };

  static ScoreBoundType BoundTypeOf(const Options&) noexcept {
    return ScoreBoundType::MinNorm;
  }

  static std::unique_ptr<LMDirichlet> Make(const Options& opts) {
    if (opts.mu < 0.f || !std::isfinite(opts.mu)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("lm_dirichlet: mu must be a non-negative finite value"));
    }
    return std::make_unique<LMDirichlet>(opts.mu);
  }

  explicit LMDirichlet(score_t mu = MU()) noexcept : _mu{mu} {}

  ScoreBoundType BoundType() const noexcept final { return BoundTypeOf({}); }

  ScoreFunction PrepareScorer(const ScoreContext& ctx) const final;

  void Explain(const ScoreContext& ctx, const explain::SlotStats* stats,
               explain::Node& out) const final;

  std::string ToString() const final {
    return absl::StrCat("lm_dirichlet(mu=", _mu, ")");
  }

  Options GetOptions() const noexcept { return {.mu = _mu}; }

  score_t mu() const noexcept { return _mu; }

 private:
  score_t _mu;
};

}  // namespace irs
