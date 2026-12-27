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

#pragma once

#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/function/function_set.hpp"
#include "iresearch/function/scalar_function.hpp"

namespace duckdb {

class BoundFunctionExpression;
struct SortedAggregateStateOrder;

struct ConstantOrNull {
  static bool IsConstantOrNull(BoundFunctionExpression& expr, const Value& val);
};

struct ExportAggregateFunction {
  static std::unique_ptr<BoundAggregateExpression> Bind(
    std::unique_ptr<BoundAggregateExpression> child_aggregate);
  static void SetStateExport(BoundAggregateExpression& aggregate,
                             LogicalType state_layout);
  static std::unique_ptr<ParsedExpression> StateToSQL(
    const LogicalType& type, std::unique_ptr<ParsedExpression> value);
  static std::vector<SortedAggregateStateOrder> GetSortedStateOrders(
    const LogicalType& state_type);
};

}  // namespace duckdb
