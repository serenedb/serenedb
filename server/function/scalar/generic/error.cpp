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

#include <iostream>

#include "server/function/scalar/generic/functions.hpp"

namespace duckdb {
namespace {

static void ErrorFunction(DataChunk& args, ExpressionState& state,
                          Vector& result) {
  for (auto entry : args.data[0].Values<string_t>()) {
    if (!entry.IsValid()) {
      FlatVector::SetNull(result, entry.GetIndex(), true);
      continue;
    }
    throw InvalidInputException(entry.GetValue().AsView());
  }
}

}  // namespace

bool ErrorFun::IsError(const BoundScalarFunction& function) {
  using error_callback_t = void (*)(DataChunk&, ExpressionState&, Vector&);
  const auto callback = function.GetFunctionCallback();
  const auto target = callback.target<error_callback_t>();
  return target && *target == ErrorFunction;
}

ScalarFunction ErrorFun::GetFunction() {
  auto fun = ScalarFunction("error", {}, LogicalType::SQLNULL, ErrorFunction);
  fun.GetSignature().AddParameter("message", LogicalType::VARCHAR);
  // Set the function with side effects to avoid the optimization.
  fun.SetVolatile();
  fun.SetFallible();
  return fun;
}

}  // namespace duckdb
