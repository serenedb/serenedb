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

#include "iresearch/execution/expression_executor_state.hpp"
#include "iresearch/function/scalar/generic_functions.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

struct ErrorBindData final : FunctionData {
  explicit ErrorBindData(std::string subtype) : subtype(std::move(subtype)) {}

  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<ErrorBindData>(subtype);
  }
  bool Equals(const FunctionData& other) const override {
    return subtype == downCast<ErrorBindData>(other).subtype;
  }

  std::string subtype;
};

static void ErrorFunction(DataChunk& args, ExpressionState& state,
                          Vector& result) {
  for (auto entry : args.data[0].Values<string_t>()) {
    if (!entry.IsValid()) {
      FlatVector::SetNull(result, entry.GetIndex(), true);
      continue;
    }
    const auto& bind_info =
      downCast<BoundFunctionExpression>(state.expr).BindInfo();
    if (bind_info) {
      throw InvalidInputException(
        {{"error_subtype", downCast<ErrorBindData>(*bind_info).subtype}},
        entry.GetValue().AsView());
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

void ErrorFun::SetSubtype(BoundFunctionExpression& error, std::string subtype) {
  error.BindInfoMutable() = std::make_unique<ErrorBindData>(std::move(subtype));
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
