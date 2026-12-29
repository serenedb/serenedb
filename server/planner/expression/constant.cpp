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

#include "server/planner/expression/constant.hpp"

#include "iresearch/types/hash.hpp"
#include "iresearch/utils/meta/down_cast.hpp"

namespace duckdb {

BoundConstantExpression::BoundConstantExpression(Value value_p)
  : Expression(ExpressionType::VALUE_CONSTANT, ExpressionClass::BOUND_CONSTANT,
               value_p.type()),
    value(std::move(value_p)) {}

void BoundConstantExpression::SetValue(Value value_p) {
  return_type = value_p.type();
  value = std::move(value_p);
}

Value BoundConstantExpression::TakeValue() { return std::move(value); }

const Value* BoundConstantExpression::TryGet(const Expression& expr) {
  return expr.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT
           ? &downCast<BoundConstantExpression>(expr).GetValue()
           : nullptr;
}

const Value* BoundConstantExpression::TryGetNotNull(const Expression& expr) {
  const auto* value = TryGet(expr);
  return value && !value->IsNull() ? value : nullptr;
}

const Value* BoundConstantExpression::TryGetNotNull(const Expression& expr,
                                                    LogicalTypeId type) {
  const auto* value = TryGetNotNull(expr);
  return value && value->type().id() == type ? value : nullptr;
}

const std::string* BoundConstantExpression::TryGetText(const Expression& expr) {
  const auto* value = TryGetNotNull(expr, LogicalTypeId::VARCHAR);
  return value ? &StringValue::Get(*value) : nullptr;
}

std::optional<int64_t> BoundConstantExpression::TryGetInt64(
  const Expression& expr) {
  const auto* value = TryGetNotNull(expr);
  return value ? std::optional(value->GetValue<int64_t>()) : std::nullopt;
}

std::optional<bool> BoundConstantExpression::TryGetBoolean(
  const Expression& expr) {
  const auto* value = TryGetNotNull(expr, LogicalTypeId::BOOLEAN);
  return value ? std::optional(BooleanValue::Get(*value)) : std::nullopt;
}

void BoundConstantExpression::SetReturnType(LogicalType type) {
  D_ASSERT(value.type() == type);
  value = value.WithType(type);
  return_type = std::move(type);
}

std::string BoundConstantExpression::ToString() const {
  return value.ToSQLString();
}

bool BoundConstantExpression::Equals(const BaseExpression& other_p) const {
  if (!Expression::Equals(other_p)) {
    return false;
  }
  auto& other = downCast<BoundConstantExpression>(other_p);
  return value.type() == other.value.type() && value.HasSameData(other.value);
}

hash_t BoundConstantExpression::NodeHash() const {
  return CombineHash(value.Hash(), Expression::NodeHash());
}

std::unique_ptr<Expression> BoundConstantExpression::Copy() const {
  auto copy = std::make_unique<BoundConstantExpression>(value);
  copy->CopyProperties(*this);
  return std::move(copy);
}

}  // namespace duckdb
