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

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/expression/state.hpp"
#include "server/function/scalar/generic/functions.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

struct ErrorBindData final : FunctionData {
  explicit ErrorBindData(int errcode) : errcode{errcode} {}

  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<ErrorBindData>(errcode);
  }
  bool Equals(const FunctionData& other) const override {
    return errcode == downCast<ErrorBindData>(other).errcode;
  }

  int errcode;
};

static void ErrorFunction(DataChunk& args, ExpressionState& state,
                          Vector& result) {
  for (auto entry : args.data[0].Values<string_t>()) {
    if (!entry.IsValid()) {
      FlatVector::SetNull(result, entry.GetIndex(), true);
      continue;
    }
    const auto errcode = [&] {
      if (args.ColumnCount() > 1) {
        const auto state = args.data[1].GetValue(entry.GetIndex()).ToString();
        if (const auto code = irs::pg::PackSqlState(state)) {
          return code;
        }
      }
      const auto& bind_info =
        downCast<BoundFunctionExpression>(state.expr).BindInfo();
      return bind_info ? downCast<ErrorBindData>(*bind_info).errcode
                       : ERRCODE_INVALID_PARAMETER_VALUE;
    }();
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG(entry.GetValue().AsView()));
  }
}

}  // namespace

bool ErrorFun::IsError(const BoundScalarFunction& function) {
  using error_callback_t = void (*)(DataChunk&, ExpressionState&, Vector&);
  const auto callback = function.GetFunctionCallback();
  const auto target = callback.target<error_callback_t>();
  return target && *target == ErrorFunction;
}

void ErrorFun::SetErrcode(BoundFunctionExpression& error, int errcode) {
  error.BindInfoMutable() = std::make_unique<ErrorBindData>(errcode);
}

ScalarFunction ErrorFun::GetFunction() {
  auto fun = ScalarFunction("error", {}, LogicalType::SQLNULL, ErrorFunction);
  fun.GetSignature().AddParameter("message", LogicalType::VARCHAR);
  // Set the function with side effects to avoid the optimization.
  fun.SetVolatile();
  fun.SetFallible();
  return fun;
}

ScalarFunction ErrorWithCodeFun::GetFunction() {
  auto fun = ErrorFun::GetFunction();
  fun.SetName(Identifier{Name});
  fun.GetSignature().AddParameter("sqlstate", LogicalType::VARCHAR);
  return fun;
}

}  // namespace duckdb
