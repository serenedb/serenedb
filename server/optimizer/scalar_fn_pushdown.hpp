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

#include "server/optimizer/type_pushdown.hpp"

namespace duckdb {

/**
 * Collect fn(col) expressions i.e. expressions where a single function (not
 * a function chain) wraps a single bound column. If "col" is used without
 * function application in "plan", record in "analyses.conflicts"
 */
struct ScalarFnCollect final : LogicalOperatorVisitor {
  Analyses& analyses;
  const Projections& projections;

  ScalarFnCollect(Analyses& analyses, const Projections& projections);
  void VisitOperator(LogicalOperator& op) override;
  std::unique_ptr<Expression> VisitReplace(
    BoundColumnRefExpression& expr, std::unique_ptr<Expression>* ptr) override;
  std::unique_ptr<Expression> VisitReplace(
    BoundFunctionExpression& expr, std::unique_ptr<Expression>* ptr) override;
};

/*
 * For "col" in columns collected by ScalarFnCollect, replace fn(col) to "col"
 * if "col" doesn't have conflicting usage. Update return types for bound
 * columns and logical projections referencing this column.
 */
struct ScalarFnReplace final : LogicalOperatorVisitor {
  Analyses& analyses;
  const Projections& projections;

  ScalarFnReplace(Analyses& analyses, const Projections& aliases);
  std::unique_ptr<Expression> VisitReplace(
    BoundColumnRefExpression& expr, std::unique_ptr<Expression>* ptr) override;
  std::unique_ptr<Expression> VisitReplace(
    BoundFunctionExpression& expr, std::unique_ptr<Expression>* ptr) override;
};

class ScalarFnPushdown {
 public:
  explicit inline ScalarFnPushdown(ClientContext& context) : context(context) {}
  std::unique_ptr<LogicalOperator> Optimize(
    std::unique_ptr<LogicalOperator> op) {
    return PushdownOptimize<ScalarFnCollect, ScalarFnReplace>(context,
                                                              std::move(op));
  }

 private:
  ClientContext& context;
};

}  // namespace duckdb
