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
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "server/execution/join/filter_pushdown.hpp"
#include "server/function/scalar/tablefilter/filters.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/operator/group_limit.hpp"
#include "server/planner/operator/limit.hpp"

namespace duckdb {

class ClientContext;
class LogicalOperator;
class LogicalTopN;

class TopN {
 public:
  explicit TopN(ClientContext& context_p) : context(context_p) {}

  //! Optimize ORDER BY + LIMIT to TopN
  std::unique_ptr<LogicalOperator> Optimize(
    std::unique_ptr<LogicalOperator> op);
  //! Whether we can perform the optimization on this operator
  static bool CanOptimize(LogicalOperator& op);
  static std::shared_ptr<DynamicFilterData> PushDynamicFilterIntoScans(
    const std::vector<PushdownFilterTarget>& scans, const LogicalType& type,
    bool nulls_first, ExpressionType comparison_type);

 private:
  void PushdownDynamicFilters(LogicalTopN& op);
  void PushdownGroupLimitFilter(LogicalLimit& limit);
  bool PushdownGroupOrderBound(LogicalTopN& op);
  void BoundGroups(const LogicalTopN& op, LogicalOperator& groups,
                   const BoundColumnRefExpression& key, idx_t column,
                   GroupLimit& group_limit);

 private:
  ClientContext& context;
};

}  // namespace duckdb
