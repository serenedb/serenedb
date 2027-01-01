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

struct BoundCaseCheck {
  std::unique_ptr<Expression> when_expr;
  std::unique_ptr<Expression> then_expr;

  bool operator==(const BoundCaseCheck& other) const {
    return when_expr->Equals(*other.when_expr) &&
           then_expr->Equals(*other.then_expr);
  }
  BoundCaseCheck Copy() const { return {when_expr->Copy(), then_expr->Copy()}; }

  void Serialize(Serializer& serializer) const;
  static BoundCaseCheck Deserialize(Deserializer& deserializer);
};

class BoundCaseExpression : public Expression {
 public:
  static constexpr const ExpressionClass TYPE = ExpressionClass::BOUND_CASE;

 public:
  explicit BoundCaseExpression(LogicalType type)
    : Expression(ExpressionType::CASE_EXPR, ExpressionClass::BOUND_CASE,
                 std::move(type)) {}
  BoundCaseExpression(std::unique_ptr<Expression> when_expr,
                      std::unique_ptr<Expression> then_expr,
                      std::unique_ptr<Expression> else_expr);

 public:
  const std::vector<BoundCaseCheck>& CaseChecks() const { return case_checks; }
  std::vector<BoundCaseCheck>& CaseChecksMutable() { return case_checks; }
  const Expression& Else() const { return *else_expr; }
  const std::unique_ptr<Expression>& ElseExpression() const {
    return else_expr;
  }
  std::unique_ptr<Expression>& ElseMutable() { return else_expr; }

 public:
  std::string ToString() const override;

  bool Equals(const BaseExpression& other) const override;

  std::unique_ptr<Expression> Copy() const override;

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<Expression> Deserialize(Deserializer& deserializer);

 private:
  std::vector<BoundCaseCheck> case_checks;
  std::unique_ptr<Expression> else_expr;
};

}  // namespace duckdb
