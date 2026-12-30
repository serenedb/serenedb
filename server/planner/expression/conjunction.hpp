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

class BoundConjunctionExpression : public Expression {
 public:
  static constexpr const ExpressionClass TYPE =
    ExpressionClass::BOUND_CONJUNCTION;

 public:
  explicit BoundConjunctionExpression(ExpressionType type)
    : Expression(type, ExpressionClass::BOUND_CONJUNCTION,
                 LogicalType::BOOLEAN) {}
  BoundConjunctionExpression(ExpressionType type,
                             std::unique_ptr<Expression> left,
                             std::unique_ptr<Expression> right);

  //! Returns a lone child as is
  static std::unique_ptr<Expression> Create(
    ExpressionType type, std::vector<std::unique_ptr<Expression>> children);
  //! Returns the other side as is when one of them is missing
  static std::unique_ptr<Expression> Combine(ExpressionType type,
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

  bool PropagatesNullValues() const override { return false; }

  std::unique_ptr<Expression> Copy() const override;

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<Expression> Deserialize(Deserializer& deserializer);

 private:
  std::vector<std::unique_ptr<Expression>> children;
};

}  // namespace duckdb
