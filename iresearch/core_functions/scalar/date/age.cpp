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
#include "iresearch/common/types/interval.hpp"
#include "iresearch/common/types/time.hpp"
#include "iresearch/common/types/timestamp.hpp"
#include "iresearch/common/vector_operations/binary_executor.hpp"
#include "iresearch/common/vector_operations/unary_executor.hpp"
#include "iresearch/core_functions/scalar/date_functions.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/icu/icu_casts.hpp"
#include "iresearch/main/client_context.hpp"

namespace duckdb {

static void AgeFunctionStandard(DataChunk& input, ExpressionState& state,
                                Vector& result) {
  D_ASSERT(input.ColumnCount() == 1);
  // Subtract argument from current_date (at midnight)
  auto& context = state.GetContext();
  const auto now = context.Transaction().Start();
  const auto current_date =
    Timestamp::FromDatetime(ICUMakeDate::ToDate(context, now), dtime_t(0));

  UnaryExecutor::Execute<timestamp_t, interval_t>(
    input.data[0], result, [&](timestamp_t input) -> std::optional<interval_t> {
      if (input.IsFinite()) {
        return Interval::GetAge(current_date, input);
      } else {
        return std::nullopt;
      }
    });
}

static void AgeFunction(DataChunk& input, ExpressionState& state,
                        Vector& result) {
  D_ASSERT(input.ColumnCount() == 2);

  BinaryExecutor::Execute<timestamp_t, timestamp_t, interval_t>(
    input.data[0], input.data[1], result,
    [&](timestamp_t input1, timestamp_t input2) -> std::optional<interval_t> {
      if (input1.IsFinite() && input2.IsFinite()) {
        return Interval::GetAge(input1, input2);
      } else {
        return std::nullopt;
      }
    });
}

ScalarFunctionSet AgeFun::GetFunctions() {
  ScalarFunctionSet age("age");
  ScalarFunction standard_fun({}, LogicalType::INTERVAL, AgeFunctionStandard);
  standard_fun.GetSignature().AddParameter("timestamp", LogicalType::TIMESTAMP);
  standard_fun.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
  age.AddFunction(standard_fun);
  ScalarFunction binary_fun({}, LogicalType::INTERVAL, AgeFunction);
  binary_fun.GetSignature()
    .AddParameter("timestamp1", LogicalType::TIMESTAMP)
    .AddParameter("timestamp2", LogicalType::TIMESTAMP);
  age.AddFunction(binary_fun);
  return age;
}

}  // namespace duckdb
