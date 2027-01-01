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

#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/scalar_function.hpp"
#include "server/function/set.hpp"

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
  static void RegisterCasts(CastFunctionSet& casts);
  static std::unique_ptr<ParsedExpression> StateToSQL(
    const LogicalType& type, std::unique_ptr<ParsedExpression> value);
  static std::vector<SortedAggregateStateOrder> GetSortedStateOrders(
    const LogicalType& state_type);
};

}  // namespace duckdb
