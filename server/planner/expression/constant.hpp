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
  Value TakeValue() { return std::move(value); }
  //! The value of a constant, nullptr for every other expression
  static const Value* TryGet(const Expression& expr);
  //! The same, and nullptr for NULL
  static const Value* TryGetNotNull(const Expression& expr);
  //! The same, and nullptr for a constant of another type
  static const Value* TryGetNotNull(const Expression& expr, LogicalTypeId type);
  //! The text of a VARCHAR constant
  static const std::string* TryGetText(const Expression& expr);
  static std::optional<int64_t> TryGetInt64(const Expression& expr);
  static std::optional<bool> TryGetBoolean(const Expression& expr);
  void SetReturnType(LogicalType type) override;
  std::string ToString() const override { return value.ToSQLString(); }

  bool Equals(const BaseExpression& other) const override;
  using Expression::Hash;
  std::unique_ptr<Expression> Copy() const override;

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<Expression> Deserialize(Deserializer& deserializer);

 protected:
  hash_t NodeHash() const override {
    return CombineHash(value.Hash(), Expression::NodeHash());
  }

 private:
  Value value;
};

}  // namespace duckdb
