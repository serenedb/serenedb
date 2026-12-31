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

#include <magic_enum/magic_enum.hpp>

#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/uhugeint_t.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/vector/executor/binary.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/unified_format.hpp"

namespace duckdb {
namespace {

[[noreturn]] IRS_NO_INLINE void ThrowNoComparison(ExpressionType type) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG(magic_enum::enum_name(type), " is not a comparison"));
}

template<typename OP>
RowMask MatchValues(const Vector& left, const Vector& right, idx_t count) {
  return irs::Resolve<PrimitiveTypes::BoolAsByte>(
    left.GetType().InternalType(), [&]<typename T> {
      return BinaryExecutor::Match<T, T, OP>(left, right, count);
    });
}

RowMask MatchOrder(ExpressionType comparison, const Vector& order,
                   idx_t count) {
  const auto match = [&](auto matches) {
    return UnaryExecutor::Match<int8_t>(order, count, matches);
  };
  switch (comparison) {
    case ExpressionType::COMPARE_EQUAL:
      return match([](int8_t value) { return value == 0; });
    case ExpressionType::COMPARE_NOTEQUAL:
      return match([](int8_t value) { return value != 0; });
    case ExpressionType::COMPARE_GREATERTHAN:
      return match([](int8_t value) { return value > 0; });
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      return match([](int8_t value) { return value >= 0; });
    case ExpressionType::COMPARE_LESSTHAN:
      return match([](int8_t value) { return value < 0; });
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      return match([](int8_t value) { return value <= 0; });
    default:
      ThrowNoComparison(comparison);
  }
}

}  // namespace

void VectorOperations::Compare(ExpressionType comparison, const Vector& left,
                               const Vector& right, Vector& result) {
  switch (comparison) {
    case ExpressionType::COMPARE_EQUAL:
      return Equals(left, right, result);
    case ExpressionType::COMPARE_NOTEQUAL:
      return NotEquals(left, right, result);
    case ExpressionType::COMPARE_GREATERTHAN:
      return GreaterThan(left, right, result);
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      return GreaterThanEquals(left, right, result);
    case ExpressionType::COMPARE_LESSTHAN:
      return LessThan(left, right, result);
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      return LessThanEquals(left, right, result);
    case ExpressionType::COMPARE_DISTINCT_FROM:
      return DistinctFrom(left, right, result);
    case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
      return NotDistinctFrom(left, right, result);
    default:
      ThrowNoComparison(comparison);
  }
}

RowMask VectorOperations::Match(ExpressionType comparison, const Vector& left,
                                const Vector& right, idx_t count) {
  if (comparison == ExpressionType::COMPARE_DISTINCT_FROM) {
    return MatchDistinct(ExpressionType::COMPARE_NOTEQUAL, left, right, count);
  }
  if (comparison == ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
    return MatchDistinct(ExpressionType::COMPARE_EQUAL, left, right, count);
  }
  if (left.GetType().IsNested()) {
    Vector order(LogicalType::TINYINT, count);
    ComparatorFill(left, right, order, count, comparison);
    return MatchOrder(comparison, order, count);
  }
  switch (comparison) {
    case ExpressionType::COMPARE_EQUAL:
      return MatchValues<duckdb::Equals>(left, right, count);
    case ExpressionType::COMPARE_NOTEQUAL:
      return MatchValues<duckdb::NotEquals>(left, right, count);
    case ExpressionType::COMPARE_GREATERTHAN:
      return MatchValues<duckdb::GreaterThan>(left, right, count);
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      return MatchValues<duckdb::GreaterThanEquals>(left, right, count);
    case ExpressionType::COMPARE_LESSTHAN:
      return MatchValues<duckdb::GreaterThan>(right, left, count);
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      return MatchValues<duckdb::GreaterThanEquals>(right, left, count);
    default:
      ThrowNoComparison(comparison);
  }
}

RowMask VectorOperations::MatchDistinct(ExpressionType comparison,
                                        const Vector& left, const Vector& right,
                                        idx_t count) {
  const bool is_equality = comparison == ExpressionType::COMPARE_EQUAL ||
                           comparison == ExpressionType::COMPARE_NOTEQUAL;
  if (is_equality && !left.GetType().IsNested()) {
    auto not_null = RowMask::OfValid(left, count);
    not_null |= RowMask::OfValid(right, count);
    auto same = MatchValues<duckdb::Equals>(left, right, count);
    same |= ~not_null;
    return comparison == ExpressionType::COMPARE_EQUAL ? same : ~same;
  }
  Vector order(LogicalType::TINYINT, count);
  DistinctComparatorFill(left, right, order, count);
  return MatchOrder(comparison, order, count);
}

bool VectorOperations::IsSameValue(const Vector& left, idx_t left_row,
                                   const Vector& right, idx_t right_row) {
  if (left.GetType().IsNested()) {
    auto left_offset = UnsafeNumericCast<sel_t>(left_row);
    auto right_offset = UnsafeNumericCast<sel_t>(right_row);
    const Vector left_value(left, SelectionVector(&left_offset, 1), 1);
    const Vector right_value(right, SelectionVector(&right_offset, 1), 1);
    return MatchDistinct(ExpressionType::COMPARE_EQUAL, left_value, right_value,
                         1)
      .Any();
  }
  UnifiedVectorFormat left_format;
  UnifiedVectorFormat right_format;
  left.ToUnifiedFormat(left_format);
  right.ToUnifiedFormat(right_format);
  left_row = left_format.sel->get_index(left_row);
  right_row = right_format.sel->get_index(right_row);
  const bool is_valid = left_format.validity.RowIsValid(left_row);
  if (is_valid != right_format.validity.RowIsValid(right_row)) {
    return false;
  }
  return !is_valid ||
         irs::Resolve<PrimitiveTypes::BoolAsByte>(
           left.GetType().InternalType(), [&]<typename T> {
             return Equals::Operation(
               UnifiedVectorFormat::GetData<T>(left_format)[left_row],
               UnifiedVectorFormat::GetData<T>(right_format)[right_row]);
           });
}

}  // namespace duckdb
