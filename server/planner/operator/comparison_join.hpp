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

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "server/execution/join/filter_pushdown.hpp"
#include "server/parser/tableref/join_ref_type.hpp"
#include "server/planner/operator/join.hpp"
#include "server/planner/operator/join_side.hpp"

namespace duckdb {

//! LogicalComparisonJoin represents a join that involves comparisons between
//! the LHS and RHS
class LogicalComparisonJoin : public LogicalJoin {
 public:
  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_INVALID;

 public:
  explicit LogicalComparisonJoin(JoinType join_type,
                                 LogicalOperatorType logical_type =
                                   LogicalOperatorType::LOGICAL_COMPARISON_JOIN)
    : LogicalJoin(join_type, logical_type) {}

  //! The conditions of the join
  std::vector<JoinCondition> conditions;
  //! The types of the correlation keys, for MARK joins of correlated subqueries
  std::vector<LogicalType> mark_types;
  //! (If join_type == MARK) can this comparison join be converted from a mark
  //! join to semi
  bool convert_mark_to_semi = true;
  bool selects_outer_rows = false;
  bool looks_up_outer_rows = false;
  bool computes_value_above = false;
  //! Scans where we should push generated filters into (if any)
  std::unique_ptr<JoinFilterPushdownInfo> filter_pushdown;

 public:
  InsertionOrderPreservingMap<std::string> ParamsToString() const override;

  void Serialize(Serializer& serializer) const override;
  std::unique_ptr<LogicalOperator> Copy() const final;

 public:
  static std::unique_ptr<LogicalOperator> CreateJoin(
    ClientContext& context, JoinType type, JoinRefType ref_type,
    std::unique_ptr<LogicalOperator> left_child,
    std::unique_ptr<LogicalOperator> right_child,
    std::unique_ptr<Expression> condition);
  static std::unique_ptr<LogicalOperator> CreateJoin(
    JoinType type, JoinRefType ref_type,
    std::unique_ptr<LogicalOperator> left_child,
    std::unique_ptr<LogicalOperator> right_child,
    std::vector<JoinCondition> conditions);

  static void ExtractJoinConditions(
    ClientContext& context, JoinType type, JoinRefType ref_type,
    std::unique_ptr<LogicalOperator>& left_child,
    std::unique_ptr<LogicalOperator>& right_child,
    const irs::containers::FlatHashSet<TableIndex>& left_bindings,
    const irs::containers::FlatHashSet<TableIndex>& right_bindings,
    std::vector<std::unique_ptr<Expression>>& expressions,
    std::vector<JoinCondition>& conditions);
  static void ExtractJoinConditions(
    ClientContext& context, JoinType type, JoinRefType ref_type,
    std::unique_ptr<LogicalOperator>& left_child,
    std::unique_ptr<LogicalOperator>& right_child,
    std::vector<std::unique_ptr<Expression>>& expressions,
    std::vector<JoinCondition>& conditions);
  static void ExtractJoinConditions(
    ClientContext& context, JoinType type, JoinRefType ref_type,
    std::unique_ptr<LogicalOperator>& left_child,
    std::unique_ptr<LogicalOperator>& right_child,
    std::unique_ptr<Expression> condition,
    std::vector<JoinCondition>& conditions);

  bool HasEquality(idx_t& range_count) const;
  bool HasArbitraryConditions() const;
  bool TryGetMarkJoinGroupTypes(std::vector<LogicalType>& group_types) const;
};

}  // namespace duckdb
