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

#include "iresearch/types/value_operations.hpp"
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

std::optional<int64_t> BoundConstantExpression::TryGetInt64(
  const Expression& expr) {
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
    return std::nullopt;
  }
  auto& value = downCast<BoundConstantExpression>(expr).GetValue();
  if (value.IsNull()) {
    return std::nullopt;
  }
  return value.GetValue<int64_t>();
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
  return value.type() == other.value.type() &&
         !ValueOperations::DistinctFrom(value, other.value);
}

absl::HashState BoundConstantExpression::HashNode(absl::HashState state) const {
  return absl::HashState::combine(Expression::HashNode(std::move(state)),
                                  value);
}

std::unique_ptr<Expression> BoundConstantExpression::Copy() const {
  auto copy = std::make_unique<BoundConstantExpression>(value);
  copy->CopyProperties(*this);
  return std::move(copy);
}

}  // namespace duckdb
