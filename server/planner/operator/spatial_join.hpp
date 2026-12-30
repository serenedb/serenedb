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
#include "server/planner/operator/extension_operator.hpp"

namespace duckdb {

class LogicalSpatialJoin final : public LogicalExtensionOperator {
 public:
  static constexpr auto TYPE = LogicalOperatorType::LOGICAL_EXTENSION_OPERATOR;

 public:
  //! The type of the join (INNER, OUTER, etc...)
  JoinType join_type;
  bool has_const_distance = false;
  //! Table index used to refer to the MARK column (in case of a MARK join)
  TableIndex mark_index{};

  //! The spatial predicate of the join
  std::unique_ptr<Expression> spatial_predicate;

  //! Extra conditions to be applied after the join, e.g. for filtering
  std::vector<std::unique_ptr<Expression>> extra_conditions;

  //! The columns of the LHS that are output by the join
  std::vector<ProjectionIndex> left_projection_map;
  //! The columns of the RHS that are output by the join
  std::vector<ProjectionIndex> right_projection_map;
  //! Join Keys statistics (optional)
  std::vector<std::unique_ptr<BaseStatistics>> join_stats;
  double const_distance = 0.0;

  //! Probe-side targets into which we push a bounding-box filter derived from
  //! the build-side R-tree. Populated by the optimizer; not serialized (holds
  //! runtime shared_ptrs).
  std::vector<SpatialJoinPushdownTarget> filter_pushdown_targets;

 public:
  explicit LogicalSpatialJoin(JoinType join_type_p) : join_type(join_type_p) {}

  std::vector<ColumnBinding> GetColumnBindings() override;

  void ResolveColumnBindings(ColumnBindingResolver& res,
                             std::vector<ColumnBinding>& bindings) override;

  bool HasProjectionMap() const override {
    return !left_projection_map.empty() || !right_projection_map.empty();
  }

  PhysicalOperator& CreatePlan(ClientContext& context,
                               PhysicalPlanGenerator& generator) override;

 public:
  void Serialize(Serializer& serializer) const override;

 public:
  std::string GetName() const override { return "SPATIAL_JOIN"; }
  std::string GetExtensionName() const override { return "duckdb_spatial"; }

 protected:
  void ResolveTypes() override;
};

}  // namespace duckdb
