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

#include "iresearch/runtime/client_context.hpp"
#include "server/catalog/transaction.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/date/functions.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {

static void CurrentTimestampFunction(DataChunk& input, ExpressionState& state,
                                     Vector& result) {
  D_ASSERT(input.ColumnCount() == 0);
  result.Reference(
    Value::TIMESTAMPTZ(
      sdb::ConnectionContext::Get(state.GetContext()).Transaction().Start()),
    count_t(input.size()));
}

ScalarFunction GetCurrentTimestampFun::GetFunction() {
  ScalarFunction current_timestamp({}, LogicalType::TIMESTAMP_TZ,
                                   CurrentTimestampFunction);
  current_timestamp.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
  return current_timestamp;
}

}  // namespace duckdb
