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

#include <span>

#include "iresearch/utils/containers/node_hash_map.hpp"
#include "server/optimizer/optimizer.hpp"

namespace duckdb {

class TableFilterSet;
class TableFilter;

class ExpressionHeuristics : public LogicalOperatorVisitor {
 public:
  static constexpr idx_t EXPENSIVE = 100;

  explicit ExpressionHeuristics(Optimizer& optimizer) : optimizer(optimizer) {}

  Optimizer& optimizer;
  std::unique_ptr<LogicalOperator> root;

 public:
  //! Search for filters to be reordered
  std::unique_ptr<LogicalOperator> Rewrite(std::unique_ptr<LogicalOperator> op);
  //! Reorder the expressions of a filter
  void ReorderExpressions(std::span<std::unique_ptr<Expression>> expressions);
  //! Return the cost of an expression
  static idx_t Cost(const Expression& expr);
  static idx_t Cost(const TableFilter& filter);
  static std::optional<idx_t> Price(idx_t cost) {
    return cost < EXPENSIVE ? std::optional{cost} : std::nullopt;
  }
  static std::optional<idx_t> Price(const TableFilter& filter);

  static std::vector<idx_t> GetInitialOrder(
    const TableFilterSet& table_filters);

  std::unique_ptr<Expression> VisitReplace(
    BoundConjunctionExpression& expr,
    std::unique_ptr<Expression>* expr_ptr) override;
  //! Override this function to search for filter operators
  void VisitOperator(LogicalOperator& op) override;

 private:
  static idx_t ExpressionCost(const BoundCaseExpression& expr);
  static idx_t ExpressionCost(const BoundConjunctionExpression& expr);
  static idx_t ExpressionCost(const BoundFunctionExpression& expr);
  static idx_t ExpressionCost(const BoundOperatorExpression& expr,
                              ExpressionType expr_type);
  static idx_t ExpressionCost(PhysicalType return_type, idx_t multiplier);

  static idx_t Work(const Expression& expr);
  static idx_t ComparisonExpressionCost(const BoundFunctionExpression& expr);
  static idx_t BetweenExpressionCost(const BoundFunctionExpression& expr);
  static idx_t CastExpressionCost(const BoundFunctionExpression& expr);
};

}  // namespace duckdb
