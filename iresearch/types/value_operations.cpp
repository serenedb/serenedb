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

#include "iresearch/types/value_operations.hpp"

#include <algorithm>
#include <optional>
#include <span>

#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/uhugeint_t.hpp"
#include "iresearch/types/variant/utils.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Comparison Operations
//===--------------------------------------------------------------------===//

namespace {

std::optional<int> Compare(const Value& left, const Value& right);

std::optional<int> CompareNullable(const Value& left, const Value& right) {
  if (left.IsNull() || right.IsNull()) {
    return int{left.IsNull()} - int{right.IsNull()};
  }
  return Compare(left, right);
}

template<typename T>
int CompareAs(const T& left, const T& right) {
  if (duckdb::GreaterThan::Operation(left, right)) {
    return 1;
  }
  return duckdb::Equals::Operation(left, right) ? 0 : -1;
}

std::optional<int> CompareEach(std::span<const Value> left,
                               std::span<const Value> right) {
  StackDepth::Check();
  for (size_t i = 0; i < std::min(left.size(), right.size()); ++i) {
    if (const auto order = CompareNullable(left[i], right[i]); order != 0) {
      return order;
    }
  }
  return CompareAs(left.size(), right.size());
}

Value FromVariant(const Value& variant) {
  const Vector vector(variant, count_t(1));
  RecursiveUnifiedVectorFormat format;
  Vector::RecursiveToUnifiedFormat(vector, format);
  return VariantUtils::ConvertVariantToValue(UnifiedVariantVectorData(format),
                                             0, 0);
}

std::optional<int> CompareVariableSize(const Value& left, const Value& right) {
  switch (left.type().InternalType()) {
    case PhysicalType::VARCHAR: {
      const auto order =
        StringValue::Get(left).compare(StringValue::Get(right));
      return (order > 0) - (order < 0);
    }
    case PhysicalType::STRUCT:
      if (left.type().id() == LogicalTypeId::VARIANT) {
        return CompareNullable(FromVariant(left), FromVariant(right));
      }
      return CompareEach(StructValue::GetChildren(left),
                         StructValue::GetChildren(right));
    case PhysicalType::LIST:
      return CompareEach(ListValue::GetChildren(left),
                         ListValue::GetChildren(right));
    case PhysicalType::ARRAY:
      return CompareEach(ArrayValue::GetChildren(left),
                         ArrayValue::GetChildren(right));
    default:
      throw InternalException("Unimplemented type for value comparison");
  }
}

std::optional<int> Compare(const Value& left, const Value& right) {
  const auto& type = left.type();
  if (type != right.type()) {
    const auto common =
      LogicalType::DefaultForceMaxLogicalType(type, right.type());
    const auto left_copy = left.DefaultTryCastAs(common);
    const auto right_copy = right.DefaultTryCastAs(common);
    if (!left_copy || !right_copy) {
      return std::nullopt;
    }
    D_ASSERT(left_copy->type() == right_copy->type());
    return Compare(*left_copy, *right_copy);
  }
  return irs::ResolveOr<FixedWidthTypes>(
    type.InternalType(),
    [&]<typename T> -> std::optional<int> {
      return CompareAs(left.GetValueUnsafe<T>(), right.GetValueUnsafe<T>());
    },
    [&] { return CompareVariableSize(left, right); });
}

}  // namespace

bool ValueOperations::Equals(const Value& left, const Value& right) {
  if (left.IsNull() || right.IsNull()) {
    throw InternalException("Comparison on NULL values");
  }
  return Compare(left, right) == 0;
}

bool ValueOperations::GreaterThan(const Value& left, const Value& right) {
  if (left.IsNull() || right.IsNull()) {
    throw InternalException("Comparison on NULL values");
  }
  return Compare(left, right) > 0;
}

bool ValueOperations::GreaterThanEquals(const Value& left, const Value& right) {
  return !ValueOperations::GreaterThan(right, left);
}

bool ValueOperations::LessThan(const Value& left, const Value& right) {
  return ValueOperations::GreaterThan(right, left);
}

bool ValueOperations::LessThanEquals(const Value& left, const Value& right) {
  return !ValueOperations::GreaterThan(left, right);
}

bool ValueOperations::NotDistinctFrom(const Value& left, const Value& right) {
  return CompareNullable(left, right) == 0;
}

bool ValueOperations::DistinctFrom(const Value& left, const Value& right) {
  return !ValueOperations::NotDistinctFrom(left, right);
}

bool ValueOperations::DistinctGreaterThan(const Value& left,
                                          const Value& right) {
  return CompareNullable(left, right) > 0;
}

bool ValueOperations::DistinctLessThan(const Value& left, const Value& right) {
  return ValueOperations::DistinctGreaterThan(right, left);
}

}  // namespace duckdb
