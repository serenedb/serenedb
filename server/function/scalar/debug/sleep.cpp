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

#include <absl/time/time.h>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/vector/executor/generic.hpp"
#include "server/function/scalar/debug/functions.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

struct NullResultType {
  struct RESULT_STATE {
    Vector& result;
  };

  static void AssignResult(RESULT_STATE& state, idx_t i, NullResultType) {
    FlatVector::SetNull(state.result, i, true);
  }
};

static void SleepFunction(DataChunk& input, ExpressionState& state,
                          Vector& result) {
  input.Flatten();
  auto& context = state.GetContext();
  GenericExecutor::ExecuteUnary<PrimitiveType<int64_t>, NullResultType>(
    input.data[0], result, [&context](PrimitiveType<int64_t> input) {
      context.Sleep(absl::Milliseconds(input.val));
      return NullResultType();
    });
}

ScalarFunction SleepMsFun::GetFunction() {
  auto sleep_fun =
    ScalarFunction({}, LogicalType::SQLNULL, SleepFunction, nullptr);
  sleep_fun.GetSignature().AddParameter("milliseconds", LogicalType::BIGINT);
  sleep_fun.SetVolatile();
  sleep_fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return sleep_fun;
}

}  // namespace duckdb
