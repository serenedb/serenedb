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

class BoundOperatorExpression : public Expression {
 public:
  static constexpr const ExpressionClass TYPE = ExpressionClass::BOUND_OPERATOR;

 public:
  BoundOperatorExpression(ExpressionType type, LogicalType return_type)
    : Expression(type, ExpressionClass::BOUND_OPERATOR,
                 std::move(return_type)) {}
  BoundOperatorExpression(ExpressionType type,
                          std::unique_ptr<Expression> child);
  BoundOperatorExpression(ExpressionType type, LogicalType return_type,
                          std::unique_ptr<Expression> left,
                          std::unique_ptr<Expression> right);

 public:
  const std::vector<std::unique_ptr<Expression>>& GetChildren() const {
    return children;
  }
  std::vector<std::unique_ptr<Expression>>& GetChildrenMutable() {
    return children;
  }
  std::string ToString() const override;

  bool Equals(const BaseExpression& other) const override;

  std::unique_ptr<Expression> Copy() const override;

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<Expression> Deserialize(Deserializer& deserializer);

 private:
  std::vector<std::unique_ptr<Expression>> children;
};

}  // namespace duckdb
