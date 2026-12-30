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

#include "iresearch/utils/memory/optional_ptr.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/planner/operator/visitor.hpp"

namespace duckdb {

class ClientContext;
class Optimizer;

class InClauseRewriter : public LogicalOperatorVisitor {
 public:
  explicit InClauseRewriter(ClientContext& context, Optimizer& optimizer)
    : context(context), optimizer(optimizer) {}

  ClientContext& context;
  Optimizer& optimizer;
  optional_ptr<LogicalOperator> current_op;
  std::unique_ptr<LogicalOperator> root;

 public:
  // Minimum number of values to use a hash join
  static constexpr idx_t IN_CLAUSE_REWRITE_THRESHOLD = 6;
  static bool HasRewritableInClause(const Expression& expr);
  std::unique_ptr<LogicalOperator> Rewrite(std::unique_ptr<LogicalOperator> op);
  std::unique_ptr<Expression> VisitReplace(
    BoundOperatorExpression& expr,
    std::unique_ptr<Expression>* expr_ptr) override;

 protected:
  void VisitExpressionChildren(Expression& expression) override;

 private:
  void PlaceOtherConditionsBelow();

  bool guarded = false;
  optional_ptr<std::unique_ptr<Expression>> current_condition;
};

}  // namespace duckdb
