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

#include "server/planner/expression/expression.hpp"

namespace duckdb {

//! BoundExpandedExpression is an intermediate dummy expression used by the
//! binder. It holds a set of expressions that will be "expanded" in the select
//! list of a query
class BoundExpandedExpression : public Expression {
 public:
  static constexpr const ExpressionClass TYPE = ExpressionClass::BOUND_EXPANDED;

 public:
  explicit BoundExpandedExpression(
    std::vector<std::unique_ptr<Expression>> expanded_expressions_p)
    : Expression(ExpressionType::BOUND_EXPANDED,
                 ExpressionClass::BOUND_EXPANDED, LogicalType::INTEGER),
      children(std::move(expanded_expressions_p)) {}

 public:
  const std::vector<std::unique_ptr<Expression>>& GetChildren() const {
    return children;
  }
  std::vector<std::unique_ptr<Expression>>& GetChildrenMutable() {
    return children;
  }
  std::string ToString() const override { return "BOUND_EXPANDED"; }

  bool Equals(const BaseExpression& other_p) const override {
    return this == &other_p;
  }

  std::unique_ptr<Expression> Copy() const override;

 private:
  std::vector<std::unique_ptr<Expression>> children;
};

}  // namespace duckdb
