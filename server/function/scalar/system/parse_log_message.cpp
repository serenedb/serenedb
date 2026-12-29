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

#include "iresearch/runtime/log/manager.hpp"
#include "iresearch/runtime/log/type.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/types/cast/vector_helpers.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/system/functions.hpp"
#include "server/planner/expression/function.hpp"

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
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                    ERR_MSG("structured_log_schema: expects 1 argument"));
  }

  auto type_val = input.GetConstant(0);

  if (arguments[0]->GetReturnType().id() != LogicalTypeId::VARCHAR) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
      ERR_MSG("structured_log_schema: 'log_type' argument must be a string"));
  }

  auto type = StringValue::Get(type_val);

  const auto* lookup = irs::Runtime::Get().Logs().LookupLogType(type);

  if (!lookup) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("structured_log_schema: '", type, "' not found"));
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
