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

#include <memory>
#include <optional>
#include <vector>

#include "iresearch/types/value.hpp"
#include "iresearch/utils/geo/relate.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/spatial_join.hpp"

namespace sdb::optimizer {

struct ShapeQuestion {
  static std::optional<ShapeQuestion> Of(const duckdb::Expression& condition);

  const duckdb::Expression* first;
  const duckdb::Expression* second;
  const duckdb::Expression* distance = nullptr;
  const duckdb::Expression* use_spheroid = nullptr;
  std::optional<irs::geo::Relation> relation;
  bool decides = false;
};

const duckdb::BoundFunctionExpression* AsCall(
  const duckdb::Expression& expression);

const duckdb::Value* ConstantOf(const duckdb::Expression& expression);

bool IsBetterByKeys(duckdb::ClientContext& context,
                    duckdb::LogicalComparisonJoin& join);

std::vector<std::unique_ptr<duckdb::Expression>> TakeConditions(
  duckdb::LogicalJoin& join);

void AddCondition(duckdb::SpatialJoinConditions& conditions,
                  std::unique_ptr<duckdb::Expression> condition,
                  bool is_decided);

void SwapSides(duckdb::LogicalJoin& join);

}  // namespace sdb::optimizer
