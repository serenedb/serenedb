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

#include "server/planner/operator/operator.hpp"

namespace duckdb {

class ClientContext;
class NotNullExpressionAnalyzer;

class ConstantOrNullSimplification {
 public:
  explicit ConstantOrNullSimplification(ClientContext& context_p)
    : context(context_p) {}

  std::unique_ptr<LogicalOperator> Optimize(
    std::unique_ptr<LogicalOperator> op);

 private:
  std::unique_ptr<LogicalOperator> OptimizeInternal(
    std::unique_ptr<LogicalOperator> op, bool plan_has_side_effects);
  std::unique_ptr<Expression> SimplifyExpression(
    LogicalOperator& input, std::unique_ptr<Expression> expr,
    NotNullExpressionAnalyzer& analyzer, bool allow_folding);
  std::unique_ptr<LogicalOperator> OptimizeFilter(
    std::unique_ptr<LogicalOperator> op, bool plan_has_side_effects);

 private:
  ClientContext& context;
};

}  // namespace duckdb
