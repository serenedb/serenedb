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

#include "iresearch/formats/column/filter/dynamic_filter_data.hpp"

#include "iresearch/types/value_operations.hpp"
#include "iresearch/utils/debug/d_assert.hpp"

namespace duckdb {

DynamicFilterData::DynamicFilterData(ExpressionType comparison_type_p,
                                     LogicalType type_p)
  : comparison_type(comparison_type_p), type(std::move(type_p)) {}

void DynamicFilterData::SetValue(Value val) {
  if (val.IsNull()) {
    return;
  }
  D_ASSERT(val.type() == type);
  const auto keeps_smaller =
    comparison_type == ExpressionType::COMPARE_LESSTHAN ||
    comparison_type == ExpressionType::COMPARE_LESSTHANOREQUALTO;
  constant.SetIf(std::move(val), [&](const Value& value, const Value& current) {
    return keeps_smaller ? ValueOperations::LessThan(value, current)
                         : ValueOperations::GreaterThan(value, current);
  });
}

void DynamicFilterData::Reset() { constant.Reset(); }

}  // namespace duckdb
