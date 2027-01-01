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

#include <type_traits>
#include <utility>

#include "iresearch/types/expression_type.hpp"
#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/type_util.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

template<typename T, typename FUNC>
auto DispatchComparison(ExpressionType comparison, FUNC& func) {
  switch (comparison) {
    case ExpressionType::COMPARE_EQUAL:
      return func.template operator()<T, Equals>();
    case ExpressionType::COMPARE_NOTEQUAL:
      return func.template operator()<T, NotEquals>();
    case ExpressionType::COMPARE_GREATERTHAN:
      return func.template operator()<T, GreaterThan>();
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      return func.template operator()<T, GreaterThanEquals>();
    case ExpressionType::COMPARE_LESSTHAN:
      return func.template operator()<T, LessThan>();
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      return func.template operator()<T, LessThanEquals>();
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Unsupported comparison type for comparison filter executor"));
  }
}

template<bool STRINGS = true, typename FUNC>
auto DispatchComparison(PhysicalType type, ExpressionType comparison,
                        FUNC&& func) {
  return irs::Resolve<
    std::conditional_t<STRINGS, PrimitiveTypes, FixedWidthTypes>>(
    type, [&]<typename T> { return DispatchComparison<T>(comparison, func); });
}

struct InlineComparison {
  template<typename T>
  static constexpr bool IS_WIDE =
    std::is_same_v<T, hugeint_t> || std::is_same_v<T, uhugeint_t>;

  template<typename T>
  static constexpr bool COMPARES_ANY_BITS =
    std::is_arithmetic_v<T> || IS_WIDE<T>;

  template<typename T>
  static bool EqualsInline(const T& left, const T& right) {
    if constexpr (IS_WIDE<T>) {
      return ((left.lower ^ right.lower) |
              (uint64_t(left.upper) ^ uint64_t(right.upper))) == 0;
    } else {
      return (left == right) | ((left != left) & (right != right));
    }
  }

  template<typename T>
  static bool GreaterThanInline(const T& left, const T& right) {
    if constexpr (IS_WIDE<T>) {
      return (left.upper > right.upper) |
             ((left.upper == right.upper) & (left.lower > right.lower));
    } else {
      return (right == right) & ((left != left) | (left > right));
    }
  }

  template<typename T>
  static bool GreaterThanEqualsInline(const T& left, const T& right) {
    if constexpr (IS_WIDE<T>) {
      return (left.upper > right.upper) |
             ((left.upper == right.upper) & (left.lower >= right.lower));
    } else {
      return !GreaterThanInline(right, left);
    }
  }

  template<typename T, typename OP>
  static bool CompareInline(const T& left, const T& right) {
    if constexpr (!IS_WIDE<T> && !std::is_floating_point_v<T>) {
      return OP::Operation(left, right);
    } else if constexpr (std::is_same_v<OP, Equals>) {
      return EqualsInline(left, right);
    } else if constexpr (std::is_same_v<OP, NotEquals>) {
      return !EqualsInline(left, right);
    } else if constexpr (std::is_same_v<OP, GreaterThan>) {
      return GreaterThanInline(left, right);
    } else if constexpr (std::is_same_v<OP, GreaterThanEquals>) {
      return GreaterThanEqualsInline(left, right);
    } else if constexpr (std::is_same_v<OP, LessThan>) {
      return GreaterThanInline(right, left);
    } else {
      static_assert(std::is_same_v<OP, LessThanEquals>);
      return GreaterThanEqualsInline(right, left);
    }
  }
};

}  // namespace duckdb
