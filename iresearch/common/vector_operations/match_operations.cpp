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

#include <magic_enum/magic_enum.hpp>
#include <type_traits>

#include "iresearch/common/operator/comparison_operators.hpp"
#include "iresearch/common/type_util.hpp"
#include "iresearch/common/uhugeint.hpp"
#include "iresearch/common/vector_operations/binary_executor.hpp"
#include "iresearch/common/vector_operations/unary_executor.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"

namespace duckdb {
namespace {

[[noreturn]] IRS_NO_INLINE void ThrowNoComparison(ExpressionType type) {
  throw InternalException("%s is not a comparison",
                          magic_enum::enum_name(type));
}

template<typename OP>
RowMask MatchValues(const Vector& left, const Vector& right, idx_t count) {
  return VisitPhysicalType<true>(
    left.GetType().InternalType(), [&]<typename T>() {
      using Stored = std::conditional_t<std::is_same_v<T, bool>, int8_t, T>;
      return BinaryExecutor::Match<Stored, Stored, OP>(left, right, count);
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

}  // namespace duckdb
