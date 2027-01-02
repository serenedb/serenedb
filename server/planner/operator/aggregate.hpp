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

#include "iresearch/types/expression_type.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "server/execution/collection/tuple_data_layout_enums.hpp"
#include "server/parser/group_by_node.hpp"
#include "server/planner/column_binding.hpp"
#include "server/planner/operator/group_limit.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {

//! LogicalAggregate represents an aggregate operation with (optional) GROUP BY
//! operator.
class LogicalAggregate : public LogicalOperator {
 public:
  LogicalPlanSQLExportResult ToSQL(
    LogicalPlanSQLExportContext& context,
    const LogicalPlanVerificationPath& path) override;

  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY;

 public:
  LogicalAggregate(TableIndex group_index, TableIndex aggregate_index,
                   std::vector<std::unique_ptr<Expression>> select_list)
    : LogicalOperator(LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY,
                      std::move(select_list)),
      group_index(group_index),
      aggregate_index(aggregate_index) {}

  //! The table index for the groups of the LogicalAggregate
  TableIndex group_index;
  //! The table index for the aggregates of the LogicalAggregate
  TableIndex aggregate_index;
  //! The table index for the GROUPING function calls of the LogicalAggregate
  TableIndex groupings_index;
  //! The set of groups (optional).
  std::vector<std::unique_ptr<Expression>> groups;
  //! The set of grouping sets (optional).
  std::vector<GroupingSet> grouping_sets;
  //! The list of grouping function calls (optional)
  std::vector<std::vector<ProjectionIndex>> grouping_functions;
  //! Statistics of the values that are grouped (optional). In the output a
  //! group is also NULL where a grouping set leaves it out
  std::vector<std::unique_ptr<BaseStatistics>> group_stats;
  optional_idx max_input_rows;
  GroupLimit group_limit;
  std::vector<bool> unread_groups;
  bool removes_duplicates = false;

 public:
  InsertionOrderPreservingMap<std::string> ParamsToString() const override;

  std::vector<ColumnBinding> GetColumnBindings() override;

  void Serialize(Serializer& serializer) const override;
  std::unique_ptr<LogicalOperator> Copy() const final;
  idx_t EstimateCardinality(ClientContext& context) override;
  std::vector<TableIndex> GetTableIndex() const override;

  const Expression& GetExpression(ColumnBinding binding) const;
  const Expression& GetGroupExpression(ProjectionIndex group_col_idx) const {
    return GetExpression(ColumnBinding(group_index, group_col_idx));
  }
  bool HasOneGrouping() const {
    return grouping_sets.size() <= 1 && grouping_functions.empty();
  }
  bool GroupsByAll() const {
    return grouping_sets.empty() || (grouping_sets.size() == 1 &&
                                     grouping_sets[0].size() == groups.size());
  }
  bool GroupsOnce() const { return HasOneGrouping() && GroupsByAll(); }
  bool LeavesOut(ProjectionIndex group) const;
  bool IgnoresDuplicates() const;
  bool KeepsAnyRow() const;
  optional_ptr<const Expression> BoundedInput(ColumnBinding output,
                                              ExpressionType comparison) const;

 protected:
  void ResolveTypes() override;
};

}  // namespace duckdb
