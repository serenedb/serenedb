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

#include "iresearch/planner/expression/bound_constant_expression.hpp"

#include <absl/algorithm/container.h>

#include <cmath>

#include "iresearch/common/types/hash.hpp"
#include "iresearch/common/value_operations/value_operations.hpp"
#include "iresearch/utils/down_cast.hpp"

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

void BoundConstantExpression::SetReturnType(LogicalType type) {
  D_ASSERT(value.type() == type);
  value = value.WithType(type);
  return_type = std::move(type);
}

std::string BoundConstantExpression::ToString() const {
  return value.ToSQLString();
}

static bool SameRepresentation(const Value& left, const Value& right) {
  if (left.IsNull() || right.IsNull()) {
    return left.IsNull() == right.IsNull();
  }
  const auto same_children = [](const std::vector<Value>& left_children,
                                const std::vector<Value>& right_children) {
    return absl::c_equal(left_children, right_children, SameRepresentation);
  };
  switch (left.type().InternalType()) {
    case PhysicalType::FLOAT:
      return std::signbit(left.GetValueUnsafe<float>()) ==
               std::signbit(right.GetValueUnsafe<float>()) &&
             !ValueOperations::DistinctFrom(left, right);
    case PhysicalType::DOUBLE:
      return std::signbit(left.GetValueUnsafe<double>()) ==
               std::signbit(right.GetValueUnsafe<double>()) &&
             !ValueOperations::DistinctFrom(left, right);
    case PhysicalType::INTERVAL: {
      const auto left_interval = left.GetValueUnsafe<interval_t>();
      const auto right_interval = right.GetValueUnsafe<interval_t>();
      return left_interval.months == right_interval.months &&
             left_interval.days == right_interval.days &&
             left_interval.micros == right_interval.micros;
    }
    case PhysicalType::STRUCT:
      return same_children(StructValue::GetChildren(left),
                           StructValue::GetChildren(right));
    case PhysicalType::LIST:
      return same_children(ListValue::GetChildren(left),
                           ListValue::GetChildren(right));
    case PhysicalType::ARRAY:
      return same_children(ArrayValue::GetChildren(left),
                           ArrayValue::GetChildren(right));
    default:
      return !ValueOperations::DistinctFrom(left, right);
  }
}

bool BoundConstantExpression::Equals(const BaseExpression& other_p) const {
  if (!Expression::Equals(other_p)) {
    return false;
  }
  auto& other = downCast<BoundConstantExpression>(other_p);
  return value.type() == other.value.type() &&
         SameRepresentation(value, other.value);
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
