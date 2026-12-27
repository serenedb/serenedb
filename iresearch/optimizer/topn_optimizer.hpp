////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <span>

#include "iresearch/common/constants.hpp"
#include "iresearch/common/enums/expression_type.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/execution/operator/join/join_filter_pushdown.hpp"
#include "iresearch/planner/expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/filter/table_filter_functions.hpp"
#include "iresearch/planner/group_limit.hpp"
#include "iresearch/planner/operator/logical_limit.hpp"

namespace duckdb {

class ClientContext;
class LogicalOperator;
class LogicalTopN;
class Optimizer;

class TopN {
 public:
  explicit TopN(ClientContext& context);

  //! Optimize ORDER BY + LIMIT to TopN
  std::unique_ptr<LogicalOperator> Optimize(
    std::unique_ptr<LogicalOperator> op);
  //! Whether we can perform the optimization on this operator
  static bool CanOptimize(LogicalOperator& op);
  static std::shared_ptr<DynamicFilterData> PushDynamicFilterIntoScans(
    std::span<const PushdownFilterTarget> scans, const LogicalType& type,
    bool nulls_first, ExpressionType comparison_type);

 private:
  void PushdownDynamicFilters(LogicalTopN& op);
  void PushdownGroupLimitFilter(LogicalLimit& limit);
  bool PushdownGroupOrderBound(LogicalTopN& op);
  bool PushdownDistinctOrderBound(LogicalTopN& op);
  void BoundGroups(const LogicalTopN& op, LogicalOperator& groups,
                   const BoundColumnRefExpression& key, idx_t column,
                   GroupLimit& group_limit);

 private:
  ClientContext& context;
};

}  // namespace duckdb
