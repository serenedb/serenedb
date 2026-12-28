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

class BoundDefaultExpression : public Expression {
 public:
  static constexpr const ExpressionClass TYPE = ExpressionClass::BOUND_DEFAULT;

 public:
  explicit BoundDefaultExpression(LogicalType type = LogicalType())
    : Expression(ExpressionType::VALUE_DEFAULT, ExpressionClass::BOUND_DEFAULT,
                 std::move(type)) {}

 public:
  bool IsScalar() const override { return false; }
  bool IsFoldable() const override { return false; }

  std::string ToString() const override { return "DEFAULT"; }

  std::unique_ptr<Expression> Copy() const override {
    return std::make_unique<BoundDefaultExpression>(return_type);
  }

  void Serialize(Serializer& serializer) const override;
};

}  // namespace duckdb
