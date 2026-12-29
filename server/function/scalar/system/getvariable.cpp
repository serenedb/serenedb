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
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/system/functions.hpp"
#include "server/planner/expression/constant.hpp"

namespace duckdb {
namespace {

struct GetVariableBindData : FunctionData {
  explicit GetVariableBindData(Value value_p) : value(std::move(value_p)) {}

  Value value;

  bool Equals(const FunctionData& other_p) const override {
    const auto& other = downCast<GetVariableBindData>(other_p);
    return Value::NotDistinctFrom(value, other.value);
  }

  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<GetVariableBindData>(value);
  }
};

std::unique_ptr<FunctionData> GetVariableBind(BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& arguments = input.GetArguments();
  auto& function = input.GetBoundFunction();

  if (arguments[0]->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
    throw irs::ParameterNotResolved{};
  }
  auto variable_name = input.GetConstant(0);
  Value value;
  if (!variable_name.IsNull()) {
    context.config.GetUserVariable(StringValue::Get(variable_name), value);
  }
  function.SetReturnType(value.type());
  return std::make_unique<GetVariableBindData>(std::move(value));
}

std::unique_ptr<Expression> BindGetVariableExpression(
  FunctionBindExpressionInput& input) {
  if (!input.bind_data) {
    // unknown type
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("input.bind_data should be set"));
  }
  auto& bind_data = downCast<GetVariableBindData>(*input.bind_data);
  // emit a constant expression
  return std::make_unique<BoundConstantExpression>(bind_data.value);
}

}  // namespace

ScalarFunction GetVariableFun::GetFunction() {
  ScalarFunction getvar("getvariable", {}, LogicalType::ANY, nullptr,
                        GetVariableBind, nullptr);
  getvar.GetSignature().AddParameter("variable_name", LogicalType::VARCHAR);
  getvar.SetBindExpressionCallback(BindGetVariableExpression);
  // the value of the variable can change between queries
  getvar.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
  return getvar;
}

}  // namespace duckdb
