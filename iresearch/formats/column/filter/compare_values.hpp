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

}  // namespace duckdb
