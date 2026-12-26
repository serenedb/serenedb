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

#include <iostream>

#include "iresearch/function/scalar/generic_functions.hpp"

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

ScalarFunction ErrorFun::GetFunction() {
  auto fun = ScalarFunction("error", {}, LogicalType::SQLNULL, ErrorFunction);
  fun.GetSignature().AddParameter("message", LogicalType::VARCHAR);
  // Set the function with side effects to avoid the optimization.
  fun.SetVolatile();
  fun.SetFallible();
  return fun;
}

}  // namespace duckdb
