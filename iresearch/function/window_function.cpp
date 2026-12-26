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

#include "iresearch/function/window_function.hpp"

#include "iresearch/function/function_binder.hpp"
#include "iresearch/planner/expression/bound_window_expression.hpp"

namespace duckdb {

BindWindowFunctionInput::BindWindowFunctionInput(
  ClientContext& context, BoundWindowFunction& bound_function,
  std::vector<std::unique_ptr<Expression>>& arguments,
  const std::vector<LogicalType>& order_types,
  const std::vector<LogicalType>& argument_order_types)
  : BindFunctionInput{context, bound_function, arguments,
                      &bound_function.GetDefinition()->GetSignature()},
    _bound_function{bound_function},
    _order_types{order_types},
    _argument_order_types{argument_order_types} {}

WindowFunction::WindowFunction(
  Identifier name, std::vector<LogicalType> arguments, LogicalType return_type,
  ExpressionType window_enum, window_bind_function_t bind,
  window_bounds_function_t bounds, window_sharing_function_t sharing,
  window_global_function_t global, window_local_function_t local,
  window_sink_function_t sink, window_finalize_function_t finalize,
  window_evaluate_function_t evaluate)
  : SimpleFunction{std::move(name),
                   FunctionSignature{std::move(arguments),
                                     std::move(return_type)}},
    window_enum{window_enum} {
  this->bind = bind;
  this->bounds = bounds;
  this->sharing = sharing;
  this->global = global;
  this->local = local;
  this->sink = sink;
  this->finalize = finalize;
  this->evaluate = evaluate;
}

WindowFunction::WindowFunction(
  std::vector<LogicalType> arguments, LogicalType return_type,
  ExpressionType window_enum, window_bind_function_t bind,
  window_bounds_function_t bounds, window_sharing_function_t sharing,
  window_global_function_t global, window_local_function_t local,
  window_sink_function_t sink, window_finalize_function_t finalize,
  window_evaluate_function_t evaluate)
  : WindowFunction{Identifier{},
                   std::move(arguments),
                   std::move(return_type),
                   window_enum,
                   bind,
                   bounds,
                   sharing,
                   global,
                   local,
                   sink,
                   finalize,
                   evaluate} {}

std::unique_ptr<BoundWindowExpression> WindowFunction::Bind(
  ClientContext& context,
  std::vector<std::unique_ptr<Expression>> arguments) const {
  return FunctionBinder{context}.BindWindowFunction(*this, std::move(arguments),
                                                    {}, {});
}

BoundWindowFunction::BoundWindowFunction(const WindowFunction& function)
  : BoundWindowFunction{std::make_shared<const WindowFunction>(function)} {}

BoundWindowFunction::BoundWindowFunction(
  std::shared_ptr<const WindowFunction> function)
  : BaseWindowFunction{*function},
    BoundSimpleFunction{*function},
    window_enum{function->window_enum},
    _definition{std::move(function)} {}

bool BoundWindowFunction::operator==(const BoundWindowFunction& other) const {
  return window_enum == other.window_enum && HasSameCall(other);
}

std::unique_ptr<GlobalSinkState> BoundWindowFunction::GetGlobalState(
  ClientContext& client, const WindowExecutor& executor, idx_t payload_count,
  const ValidityMask& partition_mask, const ValidityMask& order_mask) const {
  SDB_ASSERT(global);
  return global(client, executor, payload_count, partition_mask, order_mask);
}

std::unique_ptr<LocalSinkState> BoundWindowFunction::GetLocalState(
  ExecutionContext& context, const GlobalSinkState& gstate) const {
  SDB_ASSERT(local);
  return local(context, gstate);
}

}  // namespace duckdb
