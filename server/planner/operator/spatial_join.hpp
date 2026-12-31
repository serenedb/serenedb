////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "server/execution/join/spatial_join.hpp"
#include "server/planner/operator/join.hpp"

namespace duckdb {

class LogicalSpatialJoin final : public LogicalJoin {
 public:
  static constexpr auto TYPE = LogicalOperatorType::LOGICAL_SPATIAL_JOIN;

  explicit LogicalSpatialJoin(JoinType join_type)
    : LogicalJoin(join_type, TYPE) {}

  void Serialize(Serializer& serializer) const final;
  std::unique_ptr<LogicalOperator> Copy() const final;

  bool has_const_distance = false;
  double const_distance = 0.0;
  std::unique_ptr<Expression> spatial_predicate;
  //! Probe-side targets into which we push a bounding-box filter derived from
  //! the build-side R-tree
  std::vector<SpatialJoinPushdownTarget> filter_pushdown_targets;
};

}  // namespace duckdb
