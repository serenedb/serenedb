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

#include <optional>

#include "iresearch/utils/geo/globe_distance.hpp"
#include "iresearch/utils/geo/pair_rule.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/expression/function.hpp"

namespace sdb::optimizer {

struct ShapeCondition {
  static std::optional<ShapeCondition> Of(const duckdb::Expression& condition);
  static std::optional<ShapeCondition> OfDistance(
    const duckdb::Expression& distance);

  const duckdb::Expression& First() const { return *call->GetChildren()[0]; }
  const duckdb::Expression& Second() const { return *call->GetChildren()[1]; }

  bool IsOnGlobe() const;
  std::optional<irs::geo::Globe> OwnGlobe() const;
  std::optional<bool> UseSpheroid() const;

  bool HoldsInside(bool column_is_first) const noexcept {
    return !is_compared_exactly && rule.HoldsInside(column_is_first);
  }
  bool Decides() const noexcept {
    return !is_comparison && (rule.relation || rule.IsAboutShapes());
  }

  const duckdb::BoundFunctionExpression* call;
  irs::geo::PairRule rule;
  const duckdb::Expression* farthest = nullptr;
  bool is_near_when_true = true;
  bool is_comparison = false;
  bool is_compared_exactly = false;
  bool is_strict = false;
};

}  // namespace sdb::optimizer
