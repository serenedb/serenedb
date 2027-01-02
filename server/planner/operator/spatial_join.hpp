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
#include <string>
#include <utility>
#include <vector>

#include "iresearch/utils/geo/shape_join.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/filter/set.hpp"
#include "server/planner/operator/join.hpp"

namespace duckdb {

struct SpatialJoinSide {
  std::unique_ptr<Expression> shape;
  std::unique_ptr<Expression> distance;
};

struct SpatialJoinConditions {
  SpatialJoinSide left;
  SpatialJoinSide right;
  irs::geo::ShapeRule rule;
  std::vector<std::unique_ptr<Expression>> cheap;
  std::vector<std::unique_ptr<Expression>> costly;
  std::vector<std::unique_ptr<Expression>> counted;
  std::string text;
};

struct SpatialFilterTarget {
  std::shared_ptr<DynamicTableFilterSet> filters;
  ProjectionIndex column;
  LogicalType type;
};

class LogicalSpatialJoin final : public LogicalJoin {
 public:
  static constexpr auto TYPE = LogicalOperatorType::LOGICAL_SPATIAL_JOIN;

  explicit LogicalSpatialJoin(JoinType type,
                              SpatialJoinConditions conditions = {})
    : LogicalJoin{type, TYPE}, conditions{std::move(conditions)} {}

  InsertionOrderPreservingMap<std::string> ParamsToString() const final;
  void Serialize(Serializer& serializer) const final;
  std::unique_ptr<LogicalOperator> Copy() const final;

  SpatialJoinConditions conditions;
  std::vector<SpatialFilterTarget> filter_targets;
};

}  // namespace duckdb
