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

#include <absl/strings/str_cat.h>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/log/manager.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/system/functions.hpp"
#include "server/parser/expression/function.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

struct WriteLogBindData : FunctionData {
  //! Config
  bool disable_logging = false;
  LogLevel level = LogLevel::LOG_INFO;
  std::string scope;
  std::string type;

  //! Context
  optional_ptr<ClientContext> context;

  //! Output
  idx_t output_col = DConstants::INVALID_INDEX;
  LogicalType return_type;

  explicit WriteLogBindData() {}
  WriteLogBindData(const WriteLogBindData& other) = default;

 public:
  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<WriteLogBindData>(*this);
  }
  bool Equals(const FunctionData& other_p) const override { return true; }
};

std::unique_ptr<FunctionData> WriteLogBind(BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();

  if (arguments.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                    ERR_MSG("write_log takes at least one argument"));
  }

  if (arguments[0]->GetReturnType() != LogicalType::VARCHAR) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                    ERR_MSG("write_log first argument must be a VARCHAR"));
  }

  // Used to replace the actual log call with a nop: useful for benchmarking
  auto result = std::make_unique<WriteLogBindData>();

  // Default return type
  bound_function.SetReturnType(LogicalType::VARCHAR);

  for (idx_t i = 1; i < arguments.size(); i++) {
    auto& arg = arguments[i];
    if (arg->HasParameter()) {
      throw irs::ParameterNotResolved{};
    }
    const auto name = input.GetArgumentName(i);
    if (name == "disable_logging") {
      if (arg->GetReturnType().id() != LogicalTypeId::BOOLEAN) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
          ERR_MSG("write_log: 'disable_logging' argument must be a boolean"));
      }
      result->disable_logging = BooleanValue::Get(input.GetConstant(i));
    } else if (name == "scope") {
      if (arg->GetReturnType().id() != LogicalTypeId::VARCHAR) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
          ERR_MSG("write_log: 'scope' argument must be a string"));
      }
      result->scope = StringValue::Get(input.GetConstant(i));
    } else if (name == "level") {
      if (arg->GetReturnType().id() != LogicalTypeId::VARCHAR) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
          ERR_MSG("write_log: 'level' argument must be a string"));
      }
      result->level =
        EnumFromString<LogLevel>(StringValue::Get(input.GetConstant(i)));
    } else if (name == "log_type") {
      if (arg->GetReturnType().id() != LogicalTypeId::VARCHAR) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
          ERR_MSG("write_log: 'log_type' argument must be a string"));
      }
      result->type = StringValue::Get(input.GetConstant(i));
    } else if (name == "return_value") {
      result->return_type = arg->GetReturnType();
      result->output_col = i;
      bound_function.SetReturnType(result->return_type);
    } else {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                      ERR_MSG("write_log: Unknown argument ",
                              SQLQuotedIdentifier::ToString(name)));
    }
  }

  result->context = context;

  return std::move(result);
}

Logger& LoggerOf(const WriteLogBindData& info) {
  if (info.scope.empty() || info.scope == "connection" ||
      info.scope == "file_opener") {
    return info.context->GetLogger();
  }
  if (info.scope == "database") {
    return irs::Runtime::Get().Logs().GlobalLogger();
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("write_log: 'scope' argument unknown: '", info.scope,
            "'. Valid values are [connection, database, file_opener]"));
}

void WriteLogFunction(DataChunk& args, ExpressionState& state, Vector& result) {
  D_ASSERT(args.ColumnCount() >= 1);

  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  const auto& info = downCast<WriteLogBindData>(*func_expr.BindInfo());

  if (!info.disable_logging) {
    auto& logger = LoggerOf(info);
    if (logger.ShouldLog(info.type, info.level)) {
      for (auto message : args.data[0].Values<string_t>()) {
        if (message.IsValid()) {
          logger.WriteLog(info.type, info.level, message.GetValue().AsView());
        }
      }
    }
  }

  if (info.output_col != DConstants::INVALID_INDEX) {
    result.Reference(args.data[info.output_col]);
  } else {
    ConstantVector::SetNull(result, count_t(args.size()));
  }
}

//! write_log captures its named arguments as child aliases rather than as named
//! parameters, so they are reattached as names when the call is rendered
static std::unique_ptr<ParsedExpression> WriteLogUnbind(
  FunctionUnbindInput& input) {
  std::vector<FunctionArgument> arguments;
  for (idx_t i = 0; i < input.children.size(); i++) {
    auto name =
      i == 0 ? Identifier() : input.expression.GetChildren()[i]->GetAlias();
    if (i > 0 && name.empty()) {
      return nullptr;
    }
    arguments.emplace_back(std::move(name), std::move(input.children[i]));
  }
  return FunctionExpression::Builtin(
    input.expression.Function().GetDefinition()->name, std::move(arguments));
}

}  // namespace

ScalarFunctionSet WriteLogFun::GetFunctions() {
  ScalarFunctionSet set("write_log");

  ScalarFunction fun({{"string", LogicalType::VARCHAR}}, LogicalType::ANY,
                     WriteLogFunction, WriteLogBind, nullptr, nullptr,
                     LogicalType(LogicalTypeId::INVALID),
                     FunctionStability::VOLATILE);
  fun.GetSignature().AddKwargs("kwargs", LogicalType::ANY);
  fun.GetProperties().SetRequiresExpressionNames(true);
  fun.SetUnbindCallback(WriteLogUnbind);
  fun.SetFallible();
  fun.required_capability = RoleCapability::Superuser;
  set.AddFunction(std::move(fun));

  return set;
}

}  // namespace duckdb
