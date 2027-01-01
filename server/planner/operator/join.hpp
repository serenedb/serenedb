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

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "server/planner/operator/join_type.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {

//! LogicalJoin represents a join between two relations
class LogicalJoin : public LogicalOperator {
 public:
  LogicalPlanSQLExportResult ToSQL(
    LogicalPlanSQLExportContext& context,
    const LogicalPlanVerificationPath& path) override;

  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_INVALID;

 public:
  explicit LogicalJoin(JoinType join_type, LogicalOperatorType logical_type =
                                             LogicalOperatorType::LOGICAL_JOIN)
    : LogicalOperator(logical_type), join_type(join_type) {}

 public:
  //! Gets the set of table references that are reachable from this node
  static void GetTableReferences(
    LogicalOperator& op, irs::containers::FlatHashSet<TableIndex>& bindings);
  static void GetExpressionBindings(
    const Expression& expr, irs::containers::FlatHashSet<TableIndex>& bindings);
  //! Moves the state shared by all logical joins when replacing one join
  //! operator with another
  static void MoveJoinState(LogicalJoin& source, LogicalJoin& target);

  bool HasProjectionMap() const override {
    return !left_projection_map.empty() || !right_projection_map.empty();
  }

  //! The type of the join (INNER, OUTER, etc...)
  JoinType join_type;
  //! Table index used to refer to the MARK column (in case of a MARK join)
  TableIndex mark_index{};
  //! The columns of the LHS that are output by the join
  std::vector<ProjectionIndex> left_projection_map;
  //! The columns of the RHS that are output by the join
  std::vector<ProjectionIndex> right_projection_map;

 public:
  std::vector<ColumnBinding> GetColumnBindings() override {
    return GetDerivedColumnBindings();
  }
  std::vector<TableIndex> GetTableIndex() const override;

 protected:
  void ResolveTypes() override;
  optional_ptr<LogicalOperator> GetBindingChild() override {
    return children[OutputsSide(join_type, 0) ? 0 : 1].get();
  }
  void DeriveColumnBindings(std::vector<ColumnBinding>& bindings) override;
};

struct JoinTables {
  JoinTables() = default;
  JoinTables(LogicalOperator& left_child, LogicalOperator& right_child) {
    LogicalJoin::GetTableReferences(left_child, left);
    LogicalJoin::GetTableReferences(right_child, right);
  }

  irs::containers::FlatHashSet<TableIndex> left;
  irs::containers::FlatHashSet<TableIndex> right;
};

}  // namespace duckdb
