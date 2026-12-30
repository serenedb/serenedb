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

#include "server/function/function.hpp"
#include "server/parser/expression/window.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/expression/window_range_info.hpp"
#include "server/planner/result_modifier.hpp"

namespace duckdb {

class BoundAggregateFunction;
class BoundWindowFunction;

class BoundWindowExpression : public Expression {
 public:
  static constexpr const ExpressionClass TYPE = ExpressionClass::BOUND_WINDOW;

 public:
  BoundWindowExpression(LogicalType return_type,
                        std::unique_ptr<BoundAggregateFunction> aggregate,
                        std::unique_ptr<BoundWindowFunction> window,
                        std::unique_ptr<FunctionData> bind_info);

 public:
  const std::unique_ptr<BoundAggregateFunction>& AggregateFunction() const {
    return aggregate;
  }
  std::unique_ptr<BoundAggregateFunction>& AggregateFunctionMutable() {
    return aggregate;
  }
  const std::unique_ptr<BoundWindowFunction>& WindowFunction() const {
    return window;
  }
  std::unique_ptr<BoundWindowFunction>& WindowFunctionMutable() {
    return window;
  }
  const std::unique_ptr<FunctionData>& BindInfo() const { return bind_info; }
  std::unique_ptr<FunctionData>& BindInfoMutable() { return bind_info; }
  const std::vector<std::unique_ptr<Expression>>& GetChildren() const {
    return children;
  }
  std::vector<std::unique_ptr<Expression>>& GetChildrenMutable() {
    return children;
  }
  const std::vector<std::unique_ptr<Expression>>& Partitions() const {
    return partitions;
  }
  std::vector<std::unique_ptr<Expression>>& PartitionsMutable() {
    return partitions;
  }
  const std::vector<BoundOrderByNode>& OrderBy() const { return orders; }
  std::vector<BoundOrderByNode>& OrderByMutable() { return orders; }
  const std::unique_ptr<Expression>& Filter() const { return filter_expr; }
  std::unique_ptr<Expression>& FilterMutable() { return filter_expr; }
  bool IgnoreNulls() const { return ignore_nulls; }
  bool& IgnoreNullsMutable() { return ignore_nulls; }
  bool Distinct() const { return distinct; }
  bool& DistinctMutable() { return distinct; }
  WindowBoundary WindowStart() const { return start; }
  WindowBoundary& WindowStartMutable() { return start; }
  WindowBoundary WindowEnd() const { return end; }
  WindowBoundary& WindowEndMutable() { return end; }
  WindowExcludeMode WindowExclude() const { return exclude_clause; }
  WindowExcludeMode& WindowExcludeMutable() { return exclude_clause; }
  bool FramesStartWithPartitions() const;
  bool FramesArePartitions() const;
  bool ArgumentsDecide(const std::vector<BoundOrderByNode>& keys) const;
  const std::unique_ptr<Expression>& StartExpr() const { return start_expr; }
  std::unique_ptr<Expression>& StartExprMutable() { return start_expr; }
  const std::unique_ptr<Expression>& EndExpr() const { return end_expr; }
  std::unique_ptr<Expression>& EndExprMutable() { return end_expr; }
  void RetainSQLRange(optional_ptr<const Expression> start,
                      optional_ptr<const Expression> end,
                      const LogicalType& order_type);
  const std::unique_ptr<ParsedExpression>& SQLRangeStart() const {
    return sql_range_start;
  }
  const std::unique_ptr<ParsedExpression>& SQLRangeEnd() const {
    return sql_range_end;
  }
  const LogicalType& SQLRangeOrderType() const { return sql_range_order_type; }
  const std::unique_ptr<WindowRangeBoundary>& SQLRangeStartBoundary() const {
    return sql_range_start_boundary;
  }
  std::unique_ptr<WindowRangeBoundary>& SQLRangeStartBoundaryMutable() {
    return sql_range_start_boundary;
  }
  const std::unique_ptr<WindowRangeBoundary>& SQLRangeEndBoundary() const {
    return sql_range_end_boundary;
  }
  std::unique_ptr<WindowRangeBoundary>& SQLRangeEndBoundaryMutable() {
    return sql_range_end_boundary;
  }
  const std::vector<WindowRangeCast>& SQLRangeOrderCasts() const {
    return sql_range_order_casts;
  }
  std::vector<WindowRangeCast>& SQLRangeOrderCastsMutable() {
    return sql_range_order_casts;
  }
  const std::vector<BoundOrderByNode>& ArgOrders() const { return arg_orders; }
  std::vector<BoundOrderByNode>& ArgOrdersMutable() { return arg_orders; }
  const std::vector<std::unique_ptr<BaseStatistics>>& PartitionsStats() const {
    return partitions_stats;
  }
  std::vector<std::unique_ptr<BaseStatistics>>& PartitionsStatsMutable() {
    return partitions_stats;
  }
  const std::vector<std::unique_ptr<BaseStatistics>>& ExprStats() const {
    return expr_stats;
  }
  std::vector<std::unique_ptr<BaseStatistics>>& ExprStatsMutable() {
    return expr_stats;
  }

  bool IsWindow() const override { return true; }
  bool IsFoldable() const override { return false; }
  using Expression::IsVolatile;
  std::string ToString() const override;

  //! The number of ordering clauses the functions share
  static idx_t GetSharedOrders(const std::vector<BoundOrderByNode>& lhs,
                               const std::vector<BoundOrderByNode>& rhs);
  idx_t GetSharedOrders(const BoundWindowExpression& other) const {
    return GetSharedOrders(orders, other.orders);
  }

  bool PartitionsAreEquivalent(const BoundWindowExpression& other) const;
  bool KeysAreCompatible(const BoundWindowExpression& other) const;
  bool Equals(const BaseExpression& other) const override;

  std::unique_ptr<Expression> Copy() const override;

  void Serialize(Serializer& serializer) const override;

 protected:
  bool IsNodeVolatile() const override;

 private:
  //! The bound aggregate function
  std::unique_ptr<BoundAggregateFunction> aggregate;
  //! The bound window function
  std::unique_ptr<BoundWindowFunction> window;
  //! The bound function info
  std::unique_ptr<FunctionData> bind_info;
  //! The child expressions of the main window function
  std::vector<std::unique_ptr<Expression>> children;
  //! The set of expressions to partition by
  std::vector<std::unique_ptr<Expression>> partitions;
  //! Statistics belonging to the partitions expressions
  std::vector<std::unique_ptr<BaseStatistics>> partitions_stats;
  //! The set of ordering clauses
  std::vector<BoundOrderByNode> orders;
  //! Expression representing a filter, only used for aggregates
  std::unique_ptr<Expression> filter_expr;
  //! True to ignore NULL values
  bool ignore_nulls{false};
  //! Whether or not the aggregate function is distinct, only used for
  //! aggregates
  bool distinct{false};
  //! The window boundaries
  WindowBoundary start = WindowBoundary::INVALID;
  WindowBoundary end = WindowBoundary::INVALID;
  //! The EXCLUDE clause
  WindowExcludeMode exclude_clause = WindowExcludeMode::NO_OTHER;

  std::unique_ptr<Expression> start_expr;
  std::unique_ptr<Expression> end_expr;

  //! Literal SQL offsets before endpoint arithmetic; these are not execution
  //! children.
  std::unique_ptr<ParsedExpression> sql_range_start;
  std::unique_ptr<ParsedExpression> sql_range_end;
  LogicalType sql_range_order_type = LogicalType::INVALID;

  std::unique_ptr<WindowRangeBoundary> sql_range_start_boundary;
  std::unique_ptr<WindowRangeBoundary> sql_range_end_boundary;
  std::vector<WindowRangeCast> sql_range_order_casts;

  //! The set of argument ordering clauses
  //! These are distinct from the frame ordering clauses e.g., the "x" in
  //! FIRST_VALUE(a ORDER BY x) OVER (PARTITION BY p ORDER BY s)
  std::vector<BoundOrderByNode> arg_orders;

  //! Statistics belonging to the other expressions (start, end, offset,
  //! default)
  std::vector<std::unique_ptr<BaseStatistics>> expr_stats;
};

}  // namespace duckdb
