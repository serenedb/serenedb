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

#include <optional>

#include "iresearch/types/value.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {

class BoundConstantExpression : public Expression {
 public:
  static constexpr const ExpressionClass TYPE = ExpressionClass::BOUND_CONSTANT;

 public:
  explicit BoundConstantExpression(Value value);

 public:
  const Value& GetValue() const { return value; }
  void SetValue(Value value_p);
  Value TakeValue();
  static std::optional<int64_t> TryGetInt64(const Expression& expr);
  void SetReturnType(LogicalType type) override;
  std::string ToString() const override;

  bool Equals(const BaseExpression& other) const override;
  using Expression::Hash;
  std::unique_ptr<Expression> Copy() const override;

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<Expression> Deserialize(Deserializer& deserializer);

 protected:
  hash_t NodeHash() const override;

 private:
  Value value;
};

}  // namespace duckdb
