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

#include "iresearch/execution/operator/join/join_filter_pushdown.hpp"
#include "iresearch/function/table_function.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/operator/logical_order.hpp"
#include "iresearch/storage/table/row_group_order_options.hpp"
#include "iresearch/storage/table/scan_state.hpp"

namespace duckdb {

class ClientContext;
class LogicalGet;
class LogicalOperator;

class RowGroupPruner {
 public:
  explicit RowGroupPruner(ClientContext& context);

  //! Reorder and try to prune row groups in queries with LIMIT or simple
  //! aggregates
  std::unique_ptr<LogicalOperator> Optimize(
    std::unique_ptr<LogicalOperator> op);
  //! Whether we can perform the optimization on this operator
  bool TryOptimize(LogicalOperator& op) const;
  static bool OrderScan(ClientContext& context, LogicalOperator& child,
                        const BoundColumnRefExpression& key,
                        OrderType order_type, OrderByNullType null_order);
  static OrderType GroupLimitEnd(ClientContext& context, LogicalOperator& child,
                                 const BoundColumnRefExpression& key);

 private:
  ClientContext& context;

 private:
  void GetLimitAndOffset(const LogicalLimit& logical_limit,
                         optional_idx& row_limit,
                         optional_idx& row_offset) const;
  optional_ptr<LogicalOrder> FindLogicalOrder(
    const LogicalLimit& logical_limit) const;
  static optional_ptr<LogicalGet> FindOrderedScan(
    std::span<const PushdownFilterTarget> scans, ColumnIndex& column_index);
  // row_limit, row_offset, primary_order, logical_get, logical_limit
  std::unique_ptr<RowGroupOrderOptions> CreateRowGroupReordererOptions(
    optional_idx row_limit, optional_idx row_offset,
    const BoundOrderByNode& primary_order, const LogicalGet& logical_get,
    const StorageIndex& storage_index, LogicalLimit& logical_limit,
    const bool single_order_key, const bool push_limit) const;
};

}  // namespace duckdb
