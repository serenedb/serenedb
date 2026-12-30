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

#include "server/function/aggregate_function.hpp"

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/cast/statistics.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/execution/aggregate/object.hpp"
#include "server/function/binder.hpp"
#include "server/parser/expression/function.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {

BindAggregateFunctionInput::BindAggregateFunctionInput(
  ClientContext& context, BoundAggregateFunction& bound_function,
  std::vector<std::unique_ptr<Expression>>& arguments,
  optional_ptr<Binder> binder)
  : BindFunctionInput{context, bound_function, arguments,
                      &bound_function.GetDefinition()->GetSignature()},
    _bound_function{bound_function},
    _binder{binder} {}

const sdb::catalog::RoleAccess& BindAggregateFunctionInput::Role() const {
  return _binder ? _binder->Role()
                 : sdb::ConnectionContext::Get(GetClientContext()).Role();
}

AggregateInputData::AggregateInputData(const BoundAggregateExpression& expr,
                                       ArenaAllocator& allocator,
                                       AggregateCombineType combine_type)
  : AggregateInputData(expr.Function(), expr.BindInfo().get(), allocator,
                       combine_type) {}

AggregateInputData::AggregateInputData(const AggregateObject& aggregate,
                                       ArenaAllocator& allocator,
                                       AggregateCombineType combine_type)
  : AggregateInputData(aggregate.function,
                       aggregate.bind_data_wrapper
                         ? aggregate.bind_data_wrapper->function_data.get()
                         : nullptr,
                       allocator, combine_type) {}

AggregateFinalizeInputData::AggregateFinalizeInputData(
  const BoundAggregateFunction& function, optional_ptr<FunctionData> bind_data,
  ArenaAllocator& allocator, optional_ptr<FunctionLocalState> local_state)
  : AggregateInputData(function, bind_data, allocator),
    local_state(local_state) {
  InitializeLocalState();
}

AggregateFinalizeInputData::AggregateFinalizeInputData(
  const BoundAggregateExpression& expr, ArenaAllocator& allocator,
  optional_ptr<FunctionLocalState> local_state)
  : AggregateInputData(expr, allocator), local_state(local_state) {
  InitializeLocalState();
}

AggregateFinalizeInputData::AggregateFinalizeInputData(
  const AggregateObject& aggregate, ArenaAllocator& allocator,
  optional_ptr<FunctionLocalState> local_state)
  : AggregateInputData(aggregate, allocator), local_state(local_state) {
  InitializeLocalState();
}

void AggregateFinalizeInputData::InitializeLocalState() {
  if (!local_state && function.HasInitLocalStateFinalizeCallback()) {
    owned_state =
      function.GetInitLocalStateFinalizeCallback()(function, bind_data);
    local_state = owned_state.get();
  }
}

AggregateStateValueRead AggregateStateValueRead::FromField(
  const AggregateStateField& root, idx_t state_size) {
  AggregateStateValueRead result;
  // Optional wrappers share their parent's base, struct members are relative to
  // the struct's base
  idx_t base = 0;
  std::reference_wrapper<const AggregateStateField> field = root;
  while (field.get().kind != AggregateFieldKind::PRIMITIVE) {
    auto& current = field.get();
    if (current.children.size() != 1) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG(
          "AggregateStateValueRead: the state holds no single plain value"));
    }
    switch (current.kind) {
      case AggregateFieldKind::OPTIONAL_VALUE:
        if (result.flag_count == MAX_FLAGS) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INTERNAL_ERROR),
            ERR_MSG("AggregateStateValueRead: unsupported optional nesting"));
        }
        result.flag_offsets[result.flag_count++] = base + current.field_offset;
        break;
      case AggregateFieldKind::STRUCT:
        base += current.field_offset;
        break;
      default:
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG(
            "AggregateStateValueRead: the state holds no single plain value"));
    }
    field = current.children[0];
  }
  result.value_offset = base + field.get().field_offset;
  result.value_width = field.get().field_size;
  if (result.value_offset + result.value_width > state_size) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("AggregateStateValueRead: the value lies outside the state"));
  }
  for (idx_t flag_idx = 0; flag_idx < result.flag_count; flag_idx++) {
    if (result.flag_offsets[flag_idx] >= state_size) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("AggregateStateValueRead: a flag lies outside the state"));
    }
  }
  return result;
}

void SetStateAddresses(Vector& addresses, data_ptr_t states, idx_t state_size,
                       idx_t count) {
  auto writer = FlatVector::Writer<data_ptr_t>(addresses, count);
  for (idx_t i = 0; i < count; ++i) {
    writer.WriteValue(states + i * state_size);
  }
}

AggregateStates::AggregateStates(const BoundAggregateFunction& function,
                                 optional_ptr<FunctionData> bind_data,
                                 Vector& addresses, idx_t count,
                                 ArenaAllocator& allocator)
  : _function{function},
    _bind_data{bind_data},
    _addresses{addresses},
    _count{count},
    _allocator{allocator} {
  AggregateStateInput state_input{function, bind_data.get()};
  function.GetStateInitCallback()(
    state_input, FlatVector::GetDataMutable<data_ptr_t>(addresses), count);
}

AggregateStates::~AggregateStates() {
  if (_count == 0 || !_function.HasStateDestructorCallback()) {
    return;
  }
  AggregateInputData input{_function, _bind_data, _allocator};
  _function.GetStateDestructorCallback()(_addresses, input, _count);
}

AggregateFunction::AggregateFunction(
  Identifier name, std::vector<LogicalType> arguments, LogicalType return_type,
  aggregate_size_t state_size, aggregate_initialize_t initialize,
  aggregate_update_t update, aggregate_combine_t combine,
  aggregate_finalize_t finalize, FunctionNullHandling null_handling,
  aggregate_cluster_update_t cluster_update, bind_aggregate_function_t bind,
  aggregate_destructor_t destructor, aggregate_statistics_t statistics,
  aggregate_window_batch_t window_batch, aggregate_serialize_t serialize,
  aggregate_deserialize_t deserialize)
  : SimpleFunction{std::move(name), FunctionSignature{std::move(arguments),
                                                      std::move(return_type)}} {
  properties.null_handling = null_handling;
  this->state_size = state_size;
  this->initialize = initialize;
  this->update = update;
  this->combine = combine;
  this->finalize = finalize;
  this->cluster_update = cluster_update;
  this->bind = bind;
  this->destructor = destructor;
  this->statistics = statistics;
  this->window_batch = window_batch;
  this->serialize = serialize;
  this->deserialize = deserialize;
}

std::unique_ptr<BoundAggregateExpression> AggregateFunction::Bind(
  ClientContext& context,
  std::vector<std::unique_ptr<Expression>> arguments) const {
  return FunctionBinder{context}.BindAggregateFunction(*this,
                                                       std::move(arguments));
}

std::unique_ptr<BaseStatistics> AggregateFunction::PropagateInputValueStats(
  ClientContext&, BoundAggregateExpression& expr,
  AggregateStatisticsInput& input) {
  if (input.child_stats.empty() ||
      expr.StateExportMode() == AggregateStateExportMode::STATE_EXPORT) {
    return nullptr;
  }
  auto& child = input.child_stats[0];
  const auto& type = expr.GetReturnType();
  auto result = child.GetType() == type
                  ? child.ToUnique()
                  : CastStatistics::TryPropagate(child, child.GetType(), type);
  if (result) {
    result->ResetAdditiveStatistics();
    result->Set(StatsInfo::CAN_HAVE_NULL_VALUES);
  }
  return result;
}

BoundAggregateFunction::BoundAggregateFunction(
  const AggregateFunction& function)
  : BoundAggregateFunction{
      std::make_shared<const AggregateFunction>(function)} {}

bool BoundAggregateFunction::operator==(
  const BoundAggregateFunction& other) const {
  return GetCallbacks() == other.GetCallbacks() &&
         properties == other.properties && HasSameCall(other);
}

void BoundAggregateFunction::ReplaceImplementation(
  const BoundAggregateFunction& function) {
  auto types = std::move(logical_arguments);
  auto type = std::move(logical_return_type);
  static_cast<BaseAggregateFunction&>(*this) = function;
  static_cast<BoundSimpleFunction&>(*this) = function;
  logical_arguments = std::move(types);
  logical_return_type = std::move(type);
}

void BoundAggregateFunction::ReplaceImplementation(
  const AggregateFunction& function) {
  static_cast<BaseAggregateFunction&>(*this) = function;
  name = function.GetName();
  return_type = function.GetReturnType();
  arguments.clear();
  for (const auto& parameter : function.GetSignature().GetParameters()) {
    if (!parameter.IsVariadic()) {
      arguments.push_back(parameter.GetType());
    }
  }
}

std::vector<LogicalType> ArgumentsWithoutBindKeys(
  const BoundAggregateFunction& function) {
  auto arguments = function.GetArguments();
  const auto call_size = function.GetLogicalArguments().size();
  const auto replaced_by_bind =
    function.GetName() != function.GetDefinition()->GetName();
  if (!replaced_by_bind && arguments.size() > call_size) {
    arguments.resize(call_size);
  }
  return arguments;
}

}  // namespace duckdb
