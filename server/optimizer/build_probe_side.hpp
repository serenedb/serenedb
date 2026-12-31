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

#include <vector>

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"
#include "iresearch/utils/containers/reference_map.hpp"
#include "server/optimizer/join_filter_pushdown.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {

struct BuildSize {
  double left_side{1};
  double right_side{1};

  // Initialize with 1 so the build side is just the cardinality if types aren't
  // known.
  BuildSize() {}
};

enum class RecursiveProbeSidePreference : uint8_t {
  NONE,
  KEEP,
  SWAP,
};

enum class RangeOfLargeScan : uint8_t {
  NONE,
  KNOWN,
  DYNAMIC,
};

class BuildProbeSideOptimizer : LogicalOperatorVisitor {
 private:
  static constexpr idx_t COLUMN_COUNT_PENALTY = 2;
  static constexpr double PREFER_RIGHT_DEEP_PENALTY = 0.15;
  static constexpr idx_t MIN_SUBQUERY_ROWS_PER_OUTER_ROW = 16;

 public:
  explicit BuildProbeSideOptimizer(ClientContext& context, LogicalOperator& op);
  void VisitOperator(LogicalOperator& op) override;
  void VisitExpression(std::unique_ptr<Expression>* expression) override {}

 private:
  bool HasFewOuterRows(const LogicalComparisonJoin& subquery_join) const;
  bool IsWorthBuildingOnOuterRows(LogicalComparisonJoin& subquery_join);
  RangeOfLargeScan FindRangeOfLargeScan(LogicalComparisonJoin& join,
                                        idx_t outer_rows, idx_t searched_rows);
  bool CanFlip(const LogicalComparisonJoin& join);
  bool TryFlipJoinChildren(LogicalOperator& op);
  static bool ChildHasJoins(LogicalOperator& op);
  bool ContainsActiveRecursiveReference(const LogicalOperator& op) const;
  RecursiveProbeSidePreference GetRecursiveProbeSidePreference(
    const LogicalOperator& op) const;

  static BuildSize GetBuildSizes(const LogicalOperator& op,
                                 idx_t lhs_cardinality, idx_t rhs_cardinality);
  static double GetBuildSize(std::vector<LogicalType> types, idx_t cardinality);

 private:
  ClientContext& context;
  std::vector<ColumnBinding> preferred_on_probe_side;
  irs::containers::FlatHashSet<TableIndex> active_recursive_cte_indexes;
  reference_memo_t<const LogicalOperator, bool> filtering;
};

}  // namespace duckdb
