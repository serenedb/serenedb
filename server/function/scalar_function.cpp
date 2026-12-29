////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "server/function/scalar_function.hpp"

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/binder.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/function.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {

FunctionStatisticsInput::FunctionStatisticsInput(
  BoundFunctionExpression& expr, optional_ptr<FunctionData> bind_data,
  std::vector<BaseStatistics>& child_stats,
  std::unique_ptr<Expression>* expr_ptr)
  : expr(expr),
    bind_data(bind_data),
    child_stats(child_stats),
    expr_ptr(expr_ptr) {
  for (auto& stats : child_stats) {
    if (NumericStats::HoldsValuesBelowInfinity(stats)) {
      NumericStats::SetMin(stats, Value(stats.GetType()));
      NumericStats::SetMax(stats, Value(stats.GetType()));
    }
  }
}

Binder& BindScalarFunctionInput::GetBinder() const {
  SDB_ENSURE(_binder, "function ", _bound_function.GetName(),
             " can't be bound without a binder");
  return *_binder;
}

LogicalType BindScalarFunctionInput::GetNamedType(std::string_view name) const {
  return _binder ? _binder->GetNamedType(name)
                 : Binder::CreateBinder(GetClientContext())->GetNamedType(name);
}

const sdb::catalog::RoleAccess& BindScalarFunctionInput::Role() const {
  return _binder ? _binder->Role()
                 : sdb::ConnectionContext::Get(GetClientContext()).Role();
}

std::unique_ptr<Expression> BucketRewrite::UnbucketCore(
  std::unique_ptr<Expression> bucket) const {
  return Unbucket(std::move(bucket));
}

#ifdef SDB_DEV
void ThrowNonFallibleFunctionError(const Identifier& name,
                                   const irs::DataException& error) {
  if (error.Code() == ERRCODE_UNTRANSLATABLE_CHARACTER ||
      error.Code() == ERRCODE_INVALID_ESCAPE_SEQUENCE) {
    throw;
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INTERNAL_ERROR),
    ERR_MSG("Scalar function ", name,
            " threw an execution error, but the function is not marked as "
            "fallible - the function must call SetFallible(). Error: ",
            error.RawMessage()));
}
#endif

bool ScalarFunctionCallbacks::operator==(
  const ScalarFunctionCallbacks& other) const noexcept {
  return bind == other.bind && init_local_state == other.init_local_state &&
         statistics == other.statistics && bind_lambda == other.bind_lambda &&
         bind_expression == other.bind_expression && unbind == other.unbind &&
         serialize == other.serialize && deserialize == other.deserialize &&
         filter_prune == other.filter_prune &&
         bucket_rewrite == other.bucket_rewrite &&
         execution_rewrite == other.execution_rewrite;
}

ScalarFunction::ScalarFunction(Identifier name, FunctionSignature signature,
                               scalar_function_t function)
  : SimpleFunction{std::move(name), std::move(signature)} {
  callbacks.function = std::move(function);
}

ScalarFunction::ScalarFunction(
  Identifier name, std::vector<LogicalType> arguments, LogicalType return_type,
  scalar_function_t function, bind_scalar_function_t bind,
  function_statistics_t statistics, init_local_state_t init_local_state,
  LogicalType varargs, FunctionStability stability,
  FunctionNullHandling null_handling, bind_lambda_function_t bind_lambda)
  : ScalarFunction{
      std::move(name),
      FunctionSignature{std::move(arguments), std::move(return_type)},
      std::move(function)} {
  if (varargs.IsValid()) {
    signature.AddArgs("args", varargs).AddKwargs("kwargs", std::move(varargs));
  }
  properties.stability = stability;
  properties.null_handling = null_handling;
  callbacks.bind = bind;
  callbacks.init_local_state = init_local_state;
  callbacks.statistics = statistics;
  callbacks.bind_lambda = bind_lambda;
}

ScalarFunction::ScalarFunction(
  std::vector<LogicalType> arguments, LogicalType return_type,
  scalar_function_t function, bind_scalar_function_t bind,
  function_statistics_t statistics, init_local_state_t init_local_state,
  LogicalType varargs, FunctionStability stability,
  FunctionNullHandling null_handling, bind_lambda_function_t bind_lambda)
  : ScalarFunction{Identifier{},
                   std::move(arguments),
                   std::move(return_type),
                   std::move(function),
                   bind,
                   statistics,
                   init_local_state,
                   std::move(varargs),
                   stability,
                   null_handling,
                   bind_lambda} {}

ScalarFunction::ScalarFunction(
  Identifier name, std::initializer_list<FunctionParameter> parameters,
  LogicalType return_type, scalar_function_t function,
  bind_scalar_function_t bind, function_statistics_t statistics,
  init_local_state_t init_local_state, LogicalType varargs,
  FunctionStability stability, FunctionNullHandling null_handling,
  bind_lambda_function_t bind_lambda)
  : ScalarFunction{std::move(name),
                   std::vector<LogicalType>{},
                   LogicalTypeId::INVALID,
                   std::move(function),
                   bind,
                   statistics,
                   init_local_state,
                   LogicalTypeId::INVALID,
                   stability,
                   null_handling,
                   bind_lambda} {
  signature = FunctionSignature{std::vector<FunctionParameter>{parameters},
                                std::move(return_type)};
  if (varargs.IsValid()) {
    signature.AddArgs("args", varargs).AddKwargs("kwargs", std::move(varargs));
  }
}

ScalarFunction::ScalarFunction(
  std::initializer_list<FunctionParameter> parameters, LogicalType return_type,
  scalar_function_t function, bind_scalar_function_t bind,
  function_statistics_t statistics, init_local_state_t init_local_state,
  LogicalType varargs, FunctionStability stability,
  FunctionNullHandling null_handling, bind_lambda_function_t bind_lambda)
  : ScalarFunction{Identifier{},
                   parameters,
                   std::move(return_type),
                   std::move(function),
                   bind,
                   statistics,
                   init_local_state,
                   std::move(varargs),
                   stability,
                   null_handling,
                   bind_lambda} {}

void ScalarFunction::NopFunction(DataChunk& input, ExpressionState&,
                                 Vector& result) {
  SDB_ASSERT(input.ColumnCount() >= 1);
  result.Reference(input.data[0]);
}

std::unique_ptr<BoundFunctionExpression> ScalarFunction::Bind(
  ClientContext& context, std::vector<std::unique_ptr<Expression>> arguments,
  optional_ptr<Binder> binder) const {
  const auto function_binder =
    binder ? FunctionBinder{*binder} : FunctionBinder{context};
  auto bound = function_binder.BindScalarFunction(*this, std::move(arguments));
  SDB_ENSURE(bound->GetExpressionClass() == ExpressionClass::BOUND_FUNCTION,
             "binding ", name, " gave no call");
  return downCast<BoundFunctionExpression>(std::move(bound));
}

BoundScalarFunction::BoundScalarFunction(const ScalarFunction& function)
  : BoundScalarFunction{std::make_shared<const ScalarFunction>(function)} {}

BoundScalarFunction::BoundScalarFunction(
  std::shared_ptr<const ScalarFunction> function)
  : BaseScalarFunction{function->GetFunctionInfo().get()},
    BoundSimpleFunction{*function},
    _definition{std::move(function)},
    _arg_properties{_definition->GetAllArgProperties()} {
  properties = _definition->GetProperties();
  callbacks = _definition->GetCallbacks();
}

void BoundScalarFunction::SetDefinition(
  std::shared_ptr<const ScalarFunction> definition) {
  SDB_ASSERT(!function_info);
  _definition = std::move(definition);
  _arg_properties = _definition->GetAllArgProperties();
}

bool BoundScalarFunction::operator==(const BoundScalarFunction& other) const {
  return name == other.name && callbacks == other.callbacks &&
         properties == other.properties && HasSameCall(other);
}

}  // namespace duckdb
