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

bool ReadsByPosition(const LogicalOperator& op, idx_t child);

struct ScalarFnCollect final : LogicalOperatorVisitor {
  static constexpr bool CASTS = false;

  Analyses& analyses;
  const Projections& projections;
  optional_ptr<const LogicalOperator> reader;
  bool some_rows = false;

  ScalarFnCollect(Analyses& analyses, const Projections& projections)
    : analyses(analyses), projections(projections) {}
  void VisitOperator(LogicalOperator& op) override;
  std::unique_ptr<Expression> VisitReplace(
    BoundCaseExpression&, std::unique_ptr<Expression>* ptr) final {
    return VisitBranches(ptr);
  }
  std::unique_ptr<Expression> VisitReplace(
    BoundColumnRefExpression& expr, std::unique_ptr<Expression>* ptr) override;
  std::unique_ptr<Expression> VisitReplace(
    BoundConjunctionExpression&, std::unique_ptr<Expression>* ptr) final {
    return VisitBranches(ptr);
  }
  std::unique_ptr<Expression> VisitReplace(
    BoundFunctionExpression& expr, std::unique_ptr<Expression>* ptr) override;
  std::unique_ptr<Expression> VisitReplace(
    BoundOperatorExpression& expr, std::unique_ptr<Expression>* ptr) final;
  std::unique_ptr<Expression> VisitBranches(std::unique_ptr<Expression>* ptr);
};

/*
 * For "col" in columns collected by ScalarFnCollect, replace fn(col) to "col"
 * if "col" doesn't have conflicting usage. Update return types for bound
 * columns and logical projections referencing this column.
 */
struct ScalarFnReplace final : LogicalOperatorVisitor {
  Analyses& analyses;
  const Projections& projections;

  ScalarFnReplace(Analyses& analyses, const Projections& projections)
    : analyses(analyses), projections(projections) {}
  void VisitOperator(LogicalOperator& op) final;
  std::unique_ptr<Expression> VisitReplace(
    BoundColumnRefExpression& expr, std::unique_ptr<Expression>* ptr) override;
  std::unique_ptr<Expression> VisitReplace(
    BoundFunctionExpression& expr, std::unique_ptr<Expression>* ptr) override;
};

class ScalarFnPushdown {
 public:
  explicit ScalarFnPushdown(ClientContext& context) : context(context) {}
  std::unique_ptr<LogicalOperator> Optimize(
    std::unique_ptr<LogicalOperator> op) {
    return PushdownOptimize<ScalarFnCollect, ScalarFnReplace>(context,
                                                              std::move(op));
  }

 private:
  ClientContext& context;
};

}  // namespace duckdb
