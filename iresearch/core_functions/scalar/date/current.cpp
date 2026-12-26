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

#include "catalog/transaction.hpp"
#include "iresearch/core_functions/scalar/date_functions.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/main/client_context.hpp"

namespace duckdb {

static void CurrentTimestampFunction(DataChunk& input, ExpressionState& state,
                                     Vector& result) {
  D_ASSERT(input.ColumnCount() == 0);
  result.Reference(Value::TIMESTAMPTZ(state.GetContext().Transaction().Start()),
                   count_t(input.size()));
}

ScalarFunction GetCurrentTimestampFun::GetFunction() {
  ScalarFunction current_timestamp({}, LogicalType::TIMESTAMP_TZ,
                                   CurrentTimestampFunction);
  current_timestamp.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
  return current_timestamp;
}

}  // namespace duckdb
