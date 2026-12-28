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

#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/common/vector/map_vector.hpp"
#include "iresearch/common/vector/struct_vector.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/function/cast/vector_cast_helpers.hpp"
#include "iresearch/function/scalar/system_functions.hpp"
#include "iresearch/logging/log_manager.hpp"
#include "iresearch/logging/log_type.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

struct ParseLogMessageData : FunctionData {
  explicit ParseLogMessageData(const LogType& log_type_p)
    : log_type(log_type_p) {}
  const LogType& log_type;

  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<ParseLogMessageData>(log_type);
  }
  bool Equals(const FunctionData& other_p) const override {
    return log_type.name ==
           downCast<ParseLogMessageData>(other_p).log_type.name;
  }
};

std::unique_ptr<FunctionData> ParseLogMessageBind(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();

  if (arguments.size() != 2) {
    throw BinderException("structured_log_schema: expects 1 argument",
                          arguments[0]->GetAlias());
  }

  auto type_val = input.GetConstant(0);

  if (arguments[0]->GetReturnType().id() != LogicalTypeId::VARCHAR) {
    throw BinderException(
      "structured_log_schema: 'log_type' argument must be a string");
  }

  auto type = StringValue::Get(type_val);

  const auto* lookup = irs::Runtime::Get().Logs().LookupLogType(type);

  if (!lookup) {
    throw InvalidInputException("structured_log_schema: '%s' not found", type);
  }

  bound_function.SetReturnType(
    lookup->type.IsNested()
      ? lookup->type
      : LogicalType::STRUCT({{"message", LogicalType::VARCHAR}}));

  return std::make_unique<ParseLogMessageData>(*lookup);
}

void ParseLogMessageFunction(DataChunk& args, ExpressionState& state,
                             Vector& result) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  const auto& info = downCast<ParseLogMessageData>(*func_expr.BindInfo());

  if (info.log_type.type.IsNested()) {
    // TODO: allow more complex parsing operations than DefaultCast
    VectorOperations::DefaultCast(args.data[1], result, args.size(), true);
  } else {
    auto& struct_entries = StructVector::GetEntries(result);
    struct_entries[0].Reference(args.data[1]);
  }
}

}  // namespace

ScalarFunction ParseLogMessageFun::GetFunction() {
  ScalarFunction fun({}, LogicalType::ANY, ParseLogMessageFunction,
                     ParseLogMessageBind);
  fun.GetSignature()
    .AddParameter("type", LogicalType::VARCHAR)
    .AddParameter("message", LogicalType::VARCHAR);
  fun.SetErrorMode(FunctionErrors::CAN_THROW_RUNTIME_ERROR);
  return fun;
}

}  // namespace duckdb
