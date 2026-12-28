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

#include "server/execution/expression/executor.hpp"
#include "server/execution/join/filter_pushdown.hpp"
#include "server/execution/join/join.hpp"

namespace duckdb {

class ColumnDataCollection;
struct ColumnDataScanState;
class LogicalGet;

//! PhysicalJoin represents the base class of the join operators
class PhysicalComparisonJoin : public PhysicalJoin {
 public:
  PhysicalComparisonJoin(PhysicalPlan& physical_plan, LogicalOperator& op,
                         PhysicalOperatorType type,
                         std::vector<JoinCondition> cond, JoinType join_type,
                         idx_t estimated_cardinality);

  std::vector<JoinCondition> conditions;
  //! Non-comparison predicate for additional filtering (can be nullptr)
  std::unique_ptr<Expression> predicate;
  //! Scans where we should push generated filters into (if any)
  std::unique_ptr<JoinFilterPushdownInfo> filter_pushdown;

 public:
  InsertionOrderPreservingMap<std::string> ParamsToString() const override;
  void ClearStates() override;

  //! Re-order join conditions so that equality predicates are first, followed
  //! by other predicates
  static void ReorderConditions(std::vector<JoinCondition>& conditions);

  //! Construct the join result of a join with an empty RHS
  static void ConstructEmptyJoinResult(JoinType type, bool has_null,
                                       DataChunk& input, DataChunk& result);
  //! Construct the remainder of a Full Outer Join based on which tuples in the
  //! RHS found no match
  static void ConstructFullOuterJoinResult(bool* found_match,
                                           ColumnDataCollection& input,
                                           DataChunk& result,
                                           ColumnDataScanState& scan_state);
};

}  // namespace duckdb
