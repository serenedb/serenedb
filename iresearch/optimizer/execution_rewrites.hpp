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

#include <memory>

#include "iresearch/planner/logical_operator_visitor.hpp"

namespace duckdb {

class ExecutionRewrites final : public LogicalOperatorVisitor {
 public:
  void VisitOperator(LogicalOperator& op) final;

 private:
  std::unique_ptr<Expression> VisitReplace(
    BoundFunctionExpression& expr, std::unique_ptr<Expression>* expr_ptr) final;
};

}  // namespace duckdb
