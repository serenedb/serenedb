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

#include "iresearch/common/constants.hpp"
#include "iresearch/common/enums/expression_type.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/execution/operator/join/join_filter_pushdown.hpp"
#include "iresearch/planner/column_binding.hpp"
#include "iresearch/planner/expression.hpp"
#include "iresearch/planner/filter/table_filter_functions.hpp"
#include "iresearch/planner/operator/logical_limit.hpp"

namespace duckdb {

class ClientContext;
class LogicalOperator;
class LogicalTopN;
class Optimizer;

//! The column a sort key is a bucket of (date_trunc, time_bucket, ...): its
//! values lie at most `slack` microseconds after the key. Any other key is its
//! own column, with no slack
struct SortKeySource {
  LogicalOperator& op;
  ColumnBinding binding;
  int64_t slack = 0;
};

class TopN {
 public:
  explicit TopN(ClientContext& context);

  //! Optimize ORDER BY + LIMIT to TopN
  std::unique_ptr<LogicalOperator> Optimize(
    std::unique_ptr<LogicalOperator> op);
  //! Whether we can perform the optimization on this operator
  static bool CanOptimize(LogicalOperator& op,
                          optional_ptr<ClientContext> context = nullptr);
  static SortKeySource FindSortKeySource(ClientContext& context,
                                         LogicalOperator& child,
                                         ColumnBinding key);
  static std::shared_ptr<DynamicFilterData> PushDynamicFilterIntoScans(
    const std::vector<PushdownFilterTarget>& scans, const LogicalType& type,
    bool nulls_first, ExpressionType comparison_type);

 private:
  void PushdownDynamicFilters(LogicalTopN& op);
  void PushdownGroupLimitFilter(LogicalLimit& limit);
  bool PushdownGroupOrderBound(LogicalTopN& op);
  bool PushdownDistinctOrderBound(LogicalTopN& op);

 private:
  ClientContext& context;
};

}  // namespace duckdb
