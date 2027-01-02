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

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <optional>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/cast/fidelity.hpp"
#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/types/extension_type_info.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/operations/create_sort_key.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/types/builtin.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/aggregate/list_segment.hpp"
#include "server/function/aggregate_state_serialization.hpp"
#include "server/function/binder.hpp"
#include "server/function/scalar/generic/common.hpp"
#include "server/function/scalar/generic/functions.hpp"
#include "server/parser/expression/cast.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/type.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

// aggregate state export
struct ExportAggregateBindData : public FunctionData {
  BoundAggregateFunction aggr;
  std::unique_ptr<FunctionData> bind_data;
  idx_t state_size;

  explicit ExportAggregateBindData(BoundAggregateFunction aggr_p,
                                   std::unique_ptr<FunctionData> bind_data_p,
                                   idx_t state_size_p)
    : aggr(std::move(aggr_p)),
      bind_data(std::move(bind_data_p)),
      state_size(state_size_p) {}

  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<ExportAggregateBindData>(
      aggr, bind_data ? bind_data->Copy() : nullptr, state_size);
  }

  bool Equals(const FunctionData& other_p) const override {
    auto& other = downCast<ExportAggregateBindData>(other_p);
    if (bind_data.get() != other.bind_data.get()) {
      if (!bind_data || !other.bind_data) {
        return false;
      }
      if (!bind_data->Equals(*other.bind_data)) {
        return false;
      }
    }
    return aggr == other.aggr && state_size == other.state_size;
  }

  static ExportAggregateBindData& GetFrom(ExpressionState& state) {
    auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
    return downCast<ExportAggregateBindData>(*func_expr.BindInfo());
  }
};

AggregateStateLayout GetLayout(const BoundAggregateFunction& aggr,
                               optional_ptr<FunctionData> bind_data) {
  return aggr.GetStateType(bind_data);
}

struct CombineState : public FunctionLocalState {
  //! The state layout, including the segment functions when the state is a
  //! linked list
  AggregateStateLayout layout;

  std::unique_ptr<data_t[]> state_buffer0, state_buffer1;
  Vector addresses0, addresses1;

  ArenaAllocator allocator;

  explicit CombineState(const ExportAggregateBindData& bind_data)
    : layout(GetLayout(bind_data.aggr, bind_data.bind_data.get())),
      state_buffer0(std::make_unique_for_overwrite<data_t[]>(
        STANDARD_VECTOR_SIZE * layout.total_state_size)),
      state_buffer1(std::make_unique_for_overwrite<data_t[]>(
        STANDARD_VECTOR_SIZE * layout.total_state_size)),
      addresses0(LogicalType::POINTER),
      addresses1(LogicalType::POINTER),
      allocator(Allocator::DefaultAllocator()) {}
};

std::unique_ptr<FunctionLocalState> InitCombineState(
  ExpressionState& state, const BoundFunctionExpression& expr,
  FunctionData* bind_data_p) {
  auto& bind_data = downCast<ExportAggregateBindData>(*bind_data_p);
  return std::make_unique<CombineState>(bind_data);
}

struct FinalizeState : public FunctionLocalState {
  //! The state layout, including the segment functions when the state is a
  //! linked list
  AggregateStateLayout layout;

  std::unique_ptr<data_t[]> state_buffer;
  Vector addresses;

  ArenaAllocator allocator;

  explicit FinalizeState(const ExportAggregateBindData& bind_data)
    : layout(GetLayout(bind_data.aggr, bind_data.bind_data.get())),
      state_buffer(std::make_unique_for_overwrite<data_t[]>(
        STANDARD_VECTOR_SIZE * layout.total_state_size)),
      addresses(LogicalType::POINTER),
      allocator(Allocator::DefaultAllocator()) {}
};

std::unique_ptr<FunctionLocalState> InitFinalizeState(
  ExpressionState& state, const BoundFunctionExpression& expr,
  FunctionData* bind_data_p) {
  auto& bind_data = downCast<ExportAggregateBindData>(*bind_data_p);
  return std::make_unique<FinalizeState>(bind_data);
}

void AggregateStateFinalize(DataChunk& input, ExpressionState& state_p,
                            Vector& result) {
  auto& bind_data = ExportAggregateBindData::GetFrom(state_p);
  auto& local_state =
    downCast<FinalizeState>(*ExecuteFunctionState::GetFunctionState(state_p));
  local_state.allocator.Reset();

  D_ASSERT(bind_data.state_size ==
           bind_data.aggr.GetStateSize(bind_data.bind_data.get()));
  D_ASSERT(input.data.size() == 1);

  auto& layout = local_state.layout;

  auto count = input.size();
  SetStateAddresses(local_state.addresses, local_state.state_buffer.get(),
                    layout.total_state_size, count);
  const AggregateStates states(bind_data.aggr, bind_data.bind_data.get(),
                               local_state.addresses, count,
                               local_state.allocator);

  AggregateStateSerialization::DeserializeStates(
    bind_data.aggr, layout, input.data[0], count,
    local_state.state_buffer.get(), local_state.allocator,
    StateMemoryOwnership::BORROWED);

  AggregateFinalizeInputData aggr_input_data(
    bind_data.aggr, bind_data.bind_data.get(), local_state.allocator);
  bind_data.aggr.GetStateFinalizeCallback()(local_state.addresses,
                                            aggr_input_data, result, count, 0);

  ValidityMask valid(count);
  valid.Combine(input.data[0], count);
  FlatVector::SetNulls(result, valid, count);
}

void AggregateStateCombine(DataChunk& input, ExpressionState& state_p,
                           Vector& result) {
  auto& bind_data = ExportAggregateBindData::GetFrom(state_p);
  auto& local_state =
    downCast<CombineState>(*ExecuteFunctionState::GetFunctionState(state_p));
  local_state.allocator.Reset();

  D_ASSERT(bind_data.state_size ==
           bind_data.aggr.GetStateSize(bind_data.bind_data.get()));
  D_ASSERT(input.data.size() == 2);
  D_ASSERT(input.data[0].GetType() == result.GetType());

  if (input.data[0].GetType().InternalType() !=
      input.data[1].GetType().InternalType()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                    ERR_MSG("Aggregate state combine type mismatch, expect ",
                            input.data[0].GetType().ToString(), ", got ",
                            input.data[1].GetType().ToString()));
  }

  auto& layout = local_state.layout;
  auto count = input.size();

  result.Flatten();

  auto validity0 = input.data[0].Validity();
  auto validity1 = input.data[1].Validity();

  // Initialize both state buffers and build address vectors for all rows
  SetStateAddresses(local_state.addresses0, local_state.state_buffer0.get(),
                    layout.total_state_size, count);
  const AggregateStates states0(bind_data.aggr, bind_data.bind_data.get(),
                                local_state.addresses0, count,
                                local_state.allocator);
  SetStateAddresses(local_state.addresses1, local_state.state_buffer1.get(),
                    layout.total_state_size, count);
  const AggregateStates states1(bind_data.aggr, bind_data.bind_data.get(),
                                local_state.addresses1, count,
                                local_state.allocator);

  // Deserialize both inputs -- null rows are skipped by LoadOp, keeping the
  // initialized empty state
  AggregateStateSerialization::DeserializeStates(
    bind_data.aggr, layout, input.data[0], count,
    local_state.state_buffer0.get(), local_state.allocator,
    StateMemoryOwnership::BORROWED);
  AggregateStateSerialization::DeserializeStates(
    bind_data.aggr, layout, input.data[1], count,
    local_state.state_buffer1.get(), local_state.allocator,
    StateMemoryOwnership::BORROWED);

  AggregateInputData aggr_input_data(bind_data.aggr, bind_data.bind_data.get(),
                                     local_state.allocator,
                                     AggregateCombineType::ALLOW_DESTRUCTIVE);
  bind_data.aggr.GetStateCombineCallback()(
    local_state.addresses1, local_state.addresses0, aggr_input_data, count);
  AggregateStateSerialization::SerializeStates(
    bind_data.aggr, bind_data.bind_data.get(), layout, local_state.addresses0,
    count, result, local_state.allocator, 0);

  // Rows where both inputs were NULL produce no meaningful combined state --
  // mark result as NULL
  for (idx_t i = 0; i < count; i++) {
    if (!validity0.IsValid(i) && !validity1.IsValid(i)) {
      FlatVector::SetNull(result, i, true);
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

// looks up the aggregate function with the given name in the catalog and binds
// it with the given argument types constant_parameters holds the values of
// arguments that must be re-bound with a specific constant (e.g. string_agg's
// separator), keyed by argument index - all other arguments are bound with a
// NULL value
std::unique_ptr<ExportAggregateBindData> TryBindExportedAggregate(
  ClientContext& context, const std::string& function_name,
  std::span<const LogicalType> argument_types,
  const std::map<idx_t, Value>& constant_parameters,
  std::unique_ptr<irs::pg::SqlErrorData>& error) {
  const auto* aggregate = sdb::catalog::Builtins::Get().Find(
    sdb::catalog::Kind::Aggregate, function_name);
  if (!aggregate) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                    ERR_MSG("aggregate ", function_name, " does not exist"));
  }
  auto& functions =
    aggregate->As<sdb::catalog::AggregateDefinition>().functions;

  FunctionBinder function_binder(context);
  auto best_function = function_binder.BindFunction(functions.name, functions,
                                                    argument_types, error);
  if (!best_function.IsValid()) {
    return nullptr;
  }
  const auto& aggr = functions.GetFunctionByOffset(best_function.GetIndex());

  // FIXME: this is really hacky
  // but the aggregate state export needs a rework around how it handles more
  // complex aggregates anyway
  std::vector<std::unique_ptr<Expression>> args;
  args.reserve(argument_types.size());
  for (idx_t arg_idx = 0; arg_idx < argument_types.size(); arg_idx++) {
    auto constant_entry = constant_parameters.find(arg_idx);
    if (constant_entry != constant_parameters.end()) {
      args.push_back(
        std::make_unique<BoundConstantExpression>(constant_entry->second));
    } else {
      args.push_back(std::make_unique<BoundConstantExpression>(
        Value(argument_types[arg_idx])));
    }
  }

  auto [bound_aggr, bind_info] = function_binder.ResolveFunction(aggr, args);

  const auto bound_args = ArgumentsWithoutBindKeys(bound_aggr);
  bool signature_matches = bound_args.size() == argument_types.size();
  for (idx_t arg_idx = 0; signature_matches && arg_idx < bound_args.size();
       arg_idx++) {
    // an ANY argument in the function signature (e.g. string_agg's data
    // argument) matches any requested type
    if (bound_args[arg_idx].id() != LogicalTypeId::ANY &&
        bound_args[arg_idx] != argument_types[arg_idx]) {
      signature_matches = false;
    }
  }
  if (!signature_matches) {
    error = std::make_unique<irs::pg::SqlErrorData>(SQL_ERROR_DATA(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("bound=[", absl::StrJoin(bound_args, ", ", ToStringFormatter()),
              "] requested=[",
              absl::StrJoin(argument_types, ", ", ToStringFormatter()), "]")));
    return nullptr;
  }

  const auto state_size = bound_aggr.GetStateSize(bind_info.get());
  return std::make_unique<ExportAggregateBindData>(
    bound_aggr, std::move(bind_info), state_size);
}

std::unique_ptr<ExportAggregateBindData> BindExportedAggregate(
  ClientContext& context, const std::string& function_name,
  std::span<const LogicalType> argument_types,
  const std::map<idx_t, Value>& constant_parameters) {
  std::unique_ptr<irs::pg::SqlErrorData> error;
  auto bound = TryBindExportedAggregate(context, function_name, argument_types,
                                        constant_parameters, error);
  if (!bound) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Could not re-bind exported aggregate ",
                            function_name, ": ", error->errmsg));
  }
  return bound;
}

// parses the "parameters" property of an AGGREGATE_STATE type
// each parameter is either a plain type, or a (type, value) pair for parameters
// that were bound to a constant (e.g. string_agg's separator) - the latter are
// returned in constant_parameters, keyed by argument index
void ParseStateParameters(const Value& parameters,
                          std::vector<LogicalType>& argument_types,
                          std::map<idx_t, Value>& constant_parameters) {
  for (auto& val : ListValue::GetChildren(parameters)) {
    const idx_t arg_idx = argument_types.size();
    if (!val.IsNull() && val.type().id() == LogicalTypeId::TYPE) {
      // plain type
      argument_types.push_back(TypeValue::GetType(val));
      continue;
    }
    if (!val.IsNull() && val.type().id() == LogicalTypeId::STRUCT) {
      // (type, value) pair
      auto& children = StructValue::GetChildren(val);
      if (children.size() != 2 || children[0].IsNull() ||
          children[0].type().id() != LogicalTypeId::TYPE ||
          children[1].type().id() != LogicalTypeId::VARIANT) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG(
            "Aggregate state parameter entry should be a (type, value) pair"));
      }
      argument_types.push_back(TypeValue::GetType(children[0]));
      if (!children[1].IsNull()) {
        // the parameter is bound to a constant - decode it as-is, without
        // casting it to the declared argument type, so that re-binding sees the
        // same (pre-cast) constant as the original bind (e.g. a DECIMAL
        // quantile parameter must stay DECIMAL even though the signature says
        // DOUBLE)
        constant_parameters.emplace(arg_idx,
                                    VariantValue::GetValue(children[1]));
      }
      continue;
    }
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Aggregate state object should have a property "
                            "called parameters that is a list of types"));
  }
}

// parses an ORDER BY spec (a list of {column, order} structs) - shared by the
// re-bind path and to_aggregate_state
void ParseOrderBys(const Value& order_value, idx_t column_count,
                   std::vector<SortedAggregateStateOrder>& orders);

[[noreturn]] void InvalidStateArgument(const BoundSimpleFunction& function,
                                       idx_t position,
                                       const LogicalType& type) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
    ERR_MSG("Argument ", position, " of ",
            SQLQuotedIdentifier::ToString(function.GetName()),
            " must have type AGGREGATE_STATE, got ", type.ToString()));
}

std::unique_ptr<ExportAggregateBindData> BindAggregateStateInternal(
  ClientContext& context, BoundSimpleFunction& function,
  std::span<const std::unique_ptr<Expression>> arguments) {
  auto& arg_return_type = arguments[0]->GetReturnType();
  if (!arg_return_type.IsAggregateState()) {
    InvalidStateArgument(function, 1, arg_return_type);
  }
  //
  // now we can look up the function in the catalog again and bind it
  auto ext_info = arg_return_type.GetExtensionInfo();
  auto entry = ext_info->properties.find("function_name");
  if (entry == ext_info->properties.end() ||
      entry->second.type().id() != LogicalTypeId::VARCHAR ||
      entry->second.IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Aggregate state object should have a property "
                            "called function_name that is a string"));
  }
  auto& function_name = StringValue::Get(entry->second);

  entry = ext_info->properties.find("parameters");
  if (entry == ext_info->properties.end() ||
      entry->second.type().id() != LogicalTypeId::LIST ||
      entry->second.IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Aggregate state object should have a property "
                            "called parameters that is a list of types"));
  }
  std::vector<LogicalType> argument_types;
  std::map<idx_t, Value> constant_parameters;
  ParseStateParameters(entry->second, argument_types, constant_parameters);

  auto inner = BindExportedAggregate(context, function_name, argument_types,
                                     constant_parameters);

  const auto orders =
    ExportAggregateFunction::GetSortedStateOrders(arg_return_type);
  if (orders.empty()) {
    // a plain (non-ordered) aggregate state
    return inner;
  }
  // an ordered aggregate state: the value is the buffer (LIST<buffered_struct>)
  // - reconstruct the sorted wrapper around the inner aggregate so finalize
  // sorts the buffer and combine concatenates buffers
  const auto buffer_struct = ListType::GetChildType(arg_return_type);
  const idx_t column_count = StructType::GetChildTypes(buffer_struct).size();
  // the leading buffered columns are the inner aggregate's bound arguments
  // (post constant-erasure)
  const idx_t argument_count = inner->aggr.GetArguments().size();
  if (argument_count > column_count) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("to_aggregate_state: argument count ", argument_count,
              " exceeds the number of state columns (", column_count, ")"));
  }

  auto reconstructed = FunctionBinder::BindSortedAggregateState(
    context, inner->aggr, std::move(inner->bind_data), buffer_struct, orders,
    argument_count);
  BoundAggregateFunction wrapper(reconstructed.function);
  const auto state_size = wrapper.GetStateSize(reconstructed.bind_data.get());
  return std::make_unique<ExportAggregateBindData>(
    std::move(wrapper), std::move(reconstructed.bind_data), state_size);
}

std::unique_ptr<FunctionData> BindAggregateState(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  auto bind_data = BindAggregateStateInternal(
    input.GetClientContext(), input.GetBoundFunction(), input.GetArguments());

  // combine - both arguments must be aggregate states of the same function with
  // the same signature
  if (arguments.size() == 2 &&
      arguments[0]->GetReturnType() != arguments[1]->GetReturnType()) {
    auto& left_type = arguments[0]->GetReturnType();
    auto& right_type = arguments[1]->GetReturnType();
    if (right_type.IsAggregateState()) {
      // both are aggregate states but they are not equal - if the function and
      // signature match, the states were bound with different constant
      // parameters (e.g. string_agg states with different separators)
      auto& left_props = left_type.GetExtensionInfo()->properties;
      auto& right_props = right_type.GetExtensionInfo()->properties;
      auto left_name = left_props.find("function_name");
      auto right_name = right_props.find("function_name");
      if (left_name != left_props.end() && right_name != right_props.end() &&
          left_name->second == right_name->second) {
        auto left_params = left_props.find("parameters");
        auto right_params = right_props.find("parameters");
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
          ERR_MSG("Cannot COMBINE aggregate states of \"",
                  StringValue::Get(left_name->second),
                  "\" that were created with different parameters: ",
                  left_params == left_props.end()
                    ? "?"
                    : left_params->second.ToString(),
                  " <> ",
                  right_params == right_props.end()
                    ? "?"
                    : right_params->second.ToString()));
      }
    } else {
      InvalidStateArgument(bound_function, 2, right_type);
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
      ERR_MSG("Cannot COMBINE aggregate states from different functions, ",
              left_type.ToString(), " <> ", right_type.ToString()));
  }

  if (bound_function.GetName() == "finalize") {
    bound_function.SetReturnType(bind_data->aggr.GetReturnType());
  } else {
    D_ASSERT(bound_function.GetName() == "combine");
    bound_function.SetReturnType(arguments[0]->GetReturnType());
  }
  // these run the finalize/combine of the underlying aggregate, which can
  // throw, e.g. skewness of a large sum
  bound_function.SetFallible();

  return std::move(bind_data);
}

void ExportAggregateFinalize(Vector& state,
                             AggregateFinalizeInputData& aggr_input_data,
                             Vector& result, idx_t count, idx_t offset) {
  const data_ptr_t* addresses_ptrs;
  if (state.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    if (count != 1) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG(
          "Finalize with a constant vector only supported with count of 1"));
    }
    addresses_ptrs = ConstantVector::GetData<data_ptr_t>(state);
  } else {
    addresses_ptrs = FlatVector::GetData<data_ptr_t>(state);
  }

  auto layout = GetLayout(aggr_input_data.function, aggr_input_data.bind_data);

  // only flatten the result the first time it is written - ordered aggregates
  // finalize one group at a time at increasing offsets, appending into the
  // (already flat) result
  if (offset == 0) {
    result.Flatten();
  }
  AggregateStateSerialization::SerializeStates(layout, result, count,
                                               addresses_ptrs, offset);
}

// the executor invokes this callback with combine_aggr's own bind data
// (ExportAggregateBindData) - the underlying aggregate's combine expects its
// own bind data, so we forward it here
void CombineAggrStateCombine(Vector& source, Vector& target,
                             AggregateInputData& aggr_input_data, idx_t count) {
  auto& bind_data =
    downCast<ExportAggregateBindData>(*aggr_input_data.bind_data);
  AggregateInputData combine_input(bind_data.aggr, bind_data.bind_data.get(),
                                   aggr_input_data.allocator,
                                   aggr_input_data.combine_type);
  combine_input.combine_multiplicities = aggr_input_data.combine_multiplicities;
  bind_data.aggr.GetStateCombineCallback()(source, target, combine_input,
                                           count);
}

// destroys combine_aggr's accumulator states by forwarding to the underlying
// aggregate's destructor (with its own bind data) - otherwise states that own
// heap (e.g. approx_top_k's hash map, approx_quantile's t-digest) would leak
void CombineAggrStateDestroy(Vector& state, AggregateInputData& aggr_input_data,
                             idx_t count) {
  auto& bind_data =
    downCast<ExportAggregateBindData>(*aggr_input_data.bind_data);
  AggregateInputData destroy_input(bind_data.aggr, bind_data.bind_data.get(),
                                   aggr_input_data.allocator);
  bind_data.aggr.GetStateDestructorCallback()(state, destroy_input, count);
}

std::unique_ptr<FunctionData> CombineAggrBind(
  BindAggregateFunctionInput& input) {
  auto& function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();

  D_ASSERT(arguments.size() == 1 || arguments.size() == 2);
  auto bind_data =
    BindAggregateStateInternal(input.GetClientContext(), function, arguments);

  // Copy underlying aggregate's callbacks into this function (same pattern as
  // `ExportAggregateFunction::Bind`)
  function.SetStateSizeCallback(bind_data->aggr.GetStateSizeCallback());
  function.SetStateInitCallback(bind_data->aggr.GetStateInitCallback());
  function.SetStateCombineCallback(CombineAggrStateCombine);
  if (bind_data->aggr.HasStateDestructorCallback()) {
    function.SetStateDestructorCallback(CombineAggrStateDestroy);
  }

  function.SetReturnType(arguments[0]->GetReturnType());

  return std::move(bind_data);
}

void CombineAggrUpdate(Vector inputs[], AggregateInputData& aggr_input_data,
                       idx_t input_count, Vector& states, idx_t count) {
  D_ASSERT(input_count == 1 || input_count == 2);

  auto& bind_data =
    downCast<ExportAggregateBindData>(*aggr_input_data.bind_data);
  auto& underlying_aggr = bind_data.aggr;

  auto layout = GetLayout(underlying_aggr, bind_data.bind_data.get());

  auto aligned_size = layout.total_state_size;
  std::unique_ptr<data_t[]> temp_state_buf =
    std::make_unique_for_overwrite<data_t[]>(count * aligned_size);

  auto state_values = states.Values<data_ptr_t>();

  // source_vec holds pointers to the binary states buffer (temp_state_buf)
  // deserialized from the input states
  Vector source_vec(LogicalType::POINTER);
  SetStateAddresses(source_vec, temp_state_buf.get(), aligned_size, count);
  const AggregateStates sources(underlying_aggr, bind_data.bind_data.get(),
                                source_vec, count, aggr_input_data.allocator);

  // target_vec will hold pointers to the binary state buffer where the combined
  // states should be stored, built by the underlying aggregate function's
  // combine callback
  Vector target_vec(LogicalType::POINTER);
  {
    auto target_data = FlatVector::Writer<data_ptr_t>(target_vec, count);
    for (idx_t i = 0; i < count; i++) {
      target_data.WriteValue(state_values[i].GetValue());
    }
  }

  AggregateStateSerialization::DeserializeStates(
    underlying_aggr, layout, inputs[0], count, temp_state_buf.get(),
    aggr_input_data.allocator, StateMemoryOwnership::BORROWED);
  AggregateInputData combine_input(bind_data.aggr, bind_data.bind_data.get(),
                                   aggr_input_data.allocator,
                                   AggregateCombineType::ALLOW_DESTRUCTIVE);
  if (input_count == 2) {
    combine_input.combine_multiplicities = inputs[1];
  }
  underlying_aggr.GetStateCombineCallback()(source_vec, target_vec,
                                            combine_input, count);
}

void CombineAggrFinalize(Vector& state,
                         AggregateFinalizeInputData& aggr_input_data,
                         Vector& result, idx_t count, idx_t offset) {
  auto& bind_data =
    downCast<ExportAggregateBindData>(*aggr_input_data.bind_data);
  auto& underlying_aggr = bind_data.aggr;

  auto layout = GetLayout(underlying_aggr, bind_data.bind_data.get());

  // only flatten the result the first time it is written - ordered aggregates
  // finalize one group at a time at increasing offsets, appending into the
  // (already flat) result
  if (offset == 0) {
    result.Flatten();
  }
  AggregateStateSerialization::SerializeStates(
    underlying_aggr, bind_data.bind_data.get(), layout, state, count, result,
    aggr_input_data.allocator, offset);
}

// stores the function name and signature (with any constant parameters) into
// the extension type info, so that the aggregate can be re-bound later (e.g. by
// FINALIZE/COMBINE)
void EncodeStateParameters(ExtensionTypeInfo& ext_info,
                           const BoundAggregateFunction& bound_function,
                           const AggregateStateLayout& layout) {
  ext_info.properties.emplace("function_name", bound_function.GetName());
  const auto call_arguments = ArgumentsWithoutBindKeys(bound_function);
  std::vector<Value> arguments;
  if (layout.constant_parameters.empty()) {
    // all parameters are plain types - store the parameters as a list of types
    for (auto& arg : call_arguments) {
      arguments.push_back(Value::TYPE(arg));
    }
    ext_info.properties.emplace(
      "parameters", Value::LIST(LogicalType::TYPE(), std::move(arguments)));
  } else {
    // some parameters were bound to a constant (e.g. string_agg's separator) -
    // store the parameters as a list of (type, value) pairs, where the value
    // holds the constant the parameter must be re-bound with
    for (idx_t arg_idx = 0; arg_idx < call_arguments.size(); arg_idx++) {
      child_list_t<Value> children;
      children.emplace_back("type", Value::TYPE(call_arguments[arg_idx]));
      auto constant_entry = layout.constant_parameters.find(arg_idx);
      if (constant_entry == layout.constant_parameters.end()) {
        children.emplace_back("value", Value(LogicalType::VARIANT()));
      } else {
        children.emplace_back("value", constant_entry->second.DefaultCastAs(
                                         LogicalType::VARIANT()));
      }
      arguments.push_back(Value::STRUCT(std::move(children)));
    }
    auto entry_type = LogicalType::STRUCT(
      {{"type", LogicalType::TYPE()}, {"value", LogicalType::VARIANT()}});
    ext_info.properties.emplace("parameters",
                                Value::LIST(entry_type, std::move(arguments)));
  }
}

// the STRUCT type of a single ORDER BY entry encoded into an ordered aggregate
// state's extension info. It matches the shape of to_aggregate_state's ORDER BY
// argument: the buffered column the key sorts on, and the modifier string.
LogicalType OrderByEntryType() {
  return LogicalType::STRUCT(
    {{"column", LogicalType::UINTEGER}, {"order", LogicalType::VARCHAR}});
}

// renders an order modifier (e.g. ASC NULLS LAST) into the string form parsed
// by OrderModifiers::Parse
std::string OrderModifierToString(OrderType order_type,
                                  OrderByNullType null_order) {
  return absl::StrCat(magic_enum::enum_name(order_type), " ",
                      magic_enum::enum_name(null_order));
}

// constructs the AGGREGATE_STATE type for the given bound aggregate function
LogicalType CreateAggregateStateType(
  const BoundAggregateFunction& bound_function,
  optional_ptr<FunctionData> bind_data) {
  auto layout = bound_function.GetStateType(bind_data);
  auto ext_info = std::make_unique<ExtensionTypeInfo>();
  EncodeStateParameters(*ext_info, bound_function, layout);
  return layout.type.WithOid(irs::pg::kSdbAggregateState, "AGGREGATE_STATE")
    .WithExtensionInfo(std::move(ext_info));
}

// constructs the AGGREGATE_STATE type for an ordered aggregate - the state is
// the buffer of values (LIST<buffered_struct>), with the inner signature and
// the ORDER BY spec stored in the extension info
LogicalType CreateSortedAggregateStateType(
  const BoundAggregateFunction& inner_function,
  optional_ptr<FunctionData> inner_bind_data, const LogicalType& buffer_struct,
  std::span<const SortedAggregateStateOrder> orders) {
  LogicalType state_layout = LogicalType::LIST(buffer_struct);
  auto ext_info = std::make_unique<ExtensionTypeInfo>();
  EncodeStateParameters(*ext_info, inner_function,
                        inner_function.GetStateType(inner_bind_data));
  // per key: the buffered column it sorts on and the modifier string (the
  // argument count is re-derived on re-bind)
  std::vector<Value> order_values;
  std::vector<Value> key_types;
  const auto& columns = StructType::GetChildTypes(buffer_struct);
  for (auto& order : orders) {
    child_list_t<Value> children;
    children.emplace_back(
      "column", Value::UINTEGER(UnsafeNumericCast<uint32_t>(order.column)));
    children.emplace_back("order", Value(OrderModifierToString(
                                     order.order_type, order.null_order)));
    order_values.push_back(Value::STRUCT(std::move(children)));
    key_types.push_back(Value::TYPE(columns[order.column].second));
  }
  ext_info->properties.emplace(
    "order_bys", Value::LIST(OrderByEntryType(), std::move(order_values)));
  ext_info->properties.emplace(
    "key_types", Value::LIST(LogicalType::TYPE(), std::move(key_types)));
  return state_layout.WithOid(irs::pg::kSdbAggregateState, "AGGREGATE_STATE")
    .WithExtensionInfo(std::move(ext_info));
}

// parses a single entry of the to_aggregate_state signature list - either a
// TYPE value (e.g. make_type('VARCHAR')) or a string naming a type (e.g.
// 'VARCHAR')
LogicalType ParseSignatureType(BindScalarFunctionInput& input,
                               const Value& arg) {
  if (arg.IsNull()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
      ERR_MSG("to_aggregate_state: the signature cannot contain NULL values"));
  }
  if (arg.type().id() == LogicalTypeId::TYPE) {
    return TypeValue::GetType(arg);
  }
  if (arg.type().id() == LogicalTypeId::VARCHAR) {
    return input.GetNamedType(StringValue::Get(arg));
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("to_aggregate_state: the signature must be a list of types"));
}

// parses the optional fourth argument of to_aggregate_state: the constant
// values for arguments that must be bound to a specific constant rather than a
// NULL value of the argument type (e.g. string_agg's separator). It is supplied
// as a LIST with one entry per argument (i.e. the same length as the
// signature): NULL for arguments that are not bound to a constant, and the
// constant value for arguments that are, e.g. [NULL, '|'] to bind argument 1 to
// the constant '|'
void ParseConstantParameters(const Value& constants, idx_t argument_count,
                             std::map<idx_t, Value>& constant_parameters) {
  if (constants.IsNull()) {
    return;
  }
  if (constants.type().id() != LogicalTypeId::LIST) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("to_aggregate_state: the constant parameters must be a list with "
              "one entry per argument (use NULL for arguments that are not "
              "bound to a constant), e.g. [NULL, '|']"));
  }
  auto& children = ListValue::GetChildren(constants);
  if (children.size() != argument_count) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("to_aggregate_state: the constant parameters list has ",
              children.size(), " entries but the aggregate has ",
              argument_count,
              " arguments - it must have exactly one entry per argument (use "
              "NULL for arguments that are not bound to a constant)"));
  }
  for (idx_t i = 0; i < children.size(); i++) {
    if (children[i].IsNull()) {
      continue;
    }
    constant_parameters[i] = children[i];
  }
}

// parses the optional fifth argument of to_aggregate_state: the ORDER BY
// specification of an ordered aggregate, as a list of {column, order} structs,
// e.g. [{'column': 1, 'order': 'DESC NULLS LAST'}]. 'column' is the buffered
// struct column the key sorts on, 'order' is the modifier string (parsed with
// the same rules as create_sort_key).
void ParseOrderBys(const Value& order_value, idx_t column_count,
                   std::vector<SortedAggregateStateOrder>& orders) {
  if (order_value.IsNull()) {
    return;
  }
  if (order_value.type().id() != LogicalTypeId::LIST) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(
        "to_aggregate_state: the ORDER BY argument must be a list of {column, "
        "order} structs, e.g. [{'column': 1, 'order': 'DESC NULLS LAST'}]"));
  }
  for (auto& entry : ListValue::GetChildren(order_value)) {
    if (entry.IsNull() || entry.type().id() != LogicalTypeId::STRUCT) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("to_aggregate_state: each ORDER BY entry must be "
                              "a {column, order} struct"));
    }
    auto& field_types = StructType::GetChildTypes(entry.type());
    auto& field_values = StructValue::GetChildren(entry);
    Value column, order;
    for (idx_t f = 0; f < field_types.size(); f++) {
      if (field_types[f].first == "column") {
        column = field_values[f];
      } else if (field_types[f].first == "order") {
        order = field_values[f];
      }
    }
    if (column.IsNull() || order.IsNull()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                      ERR_MSG("to_aggregate_state: each ORDER BY entry must "
                              "have a non-NULL 'column' and 'order'"));
    }
    if (order.type().id() != LogicalTypeId::VARCHAR) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("to_aggregate_state: the 'order' of an ORDER BY entry must be "
                "a string, e.g. 'DESC NULLS LAST'"));
    }
    SortedAggregateStateOrder state_order;
    state_order.column = column.GetValue<uint32_t>();
    if (state_order.column >= column_count) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("to_aggregate_state: ORDER BY column ", state_order.column,
                " is out of range (the state has ", column_count, " columns)"));
    }
    auto modifiers = OrderModifiers::Parse(StringValue::Get(order));
    state_order.order_type = modifiers.order_type;
    state_order.null_order = modifiers.null_type;
    orders.push_back(state_order);
  }
}

std::unique_ptr<FunctionData> ToAggregateStateBind(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  auto& context = input.GetClientContext();
  for (idx_t i = 1; i < arguments.size(); i++) {
    if (arguments[i]->HasParameter()) {
      throw irs::ParameterNotResolved{};
    }
    if (!arguments[i]->IsFoldable()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
        ERR_MSG("to_aggregate_state: the aggregate name, signature and "
                "constant parameters must be constant"));
    }
  }
  auto function_name_val =
    input.GetNonNullConstant(1).DefaultCastAs(LogicalType::VARCHAR);
  auto function_name = StringValue::Get(function_name_val);

  auto signature_val = input.GetNonNullConstant(2);
  if (signature_val.type().id() != LogicalTypeId::LIST) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("to_aggregate_state: the signature must be a list of types"));
  }
  // the signature lists all of the argument types in order
  std::vector<LogicalType> argument_types;
  for (auto& arg : ListValue::GetChildren(signature_val)) {
    argument_types.push_back(ParseSignatureType(input, arg));
  }

  // constant_parameters holds the values of arguments that must be re-bound
  // with a specific constant rather than a NULL value of the argument type
  // (e.g. string_agg's separator), keyed by the argument's index
  std::map<idx_t, Value> constant_parameters;
  if (arguments.size() > 3) {
    auto constants_val = input.GetConstant(3);
    ParseConstantParameters(constants_val, argument_types.size(),
                            constant_parameters);
  }
  for (auto& entry : constant_parameters) {
    // cast each constant to the argument type declared in the signature
    entry.second = entry.second.DefaultCastAs(argument_types[entry.first]);
  }

  auto bind_data = BindExportedAggregate(context, function_name, argument_types,
                                         constant_parameters);
  auto& aggr = bind_data->aggr;
  if (!aggr.HasGetStateTypeCallback()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Aggregate function \"", function_name,
                            "\" does not have a state type callback defined - "
                            "cannot convert to its state"));
  }

  if (arguments.size() > 4) {
    // an ordered aggregate state: the value is the buffer
    // (LIST<buffered_struct>), the fifth argument the ORDER BY
    auto& state_type = arguments[0]->GetReturnType();
    if (state_type.id() != LogicalTypeId::LIST ||
        ListType::GetChildType(state_type).id() != LogicalTypeId::STRUCT) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
        ERR_MSG(
          "to_aggregate_state: an ordered aggregate state value must be a LIST "
          "of STRUCTs (the buffer of values), e.g. [{'v0': ...}, ...]"));
    }
    const auto& buffer_columns =
      StructType::GetChildTypes(ListType::GetChildType(state_type));
    const idx_t column_count = buffer_columns.size();
    // the leading buffered columns are the aggregate's arguments - cast them to
    // the argument types
    auto& aggr_arguments = aggr.GetArguments();
    if (aggr_arguments.size() > column_count) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("to_aggregate_state: argument count ", aggr_arguments.size(),
                " exceeds the number of state columns (", column_count, ")"));
    }
    std::vector<LogicalType> column_types;
    column_types.reserve(column_count);
    for (idx_t i = 0; i < column_count; i++) {
      column_types.push_back(i < aggr_arguments.size() &&
                                 aggr_arguments[i].IsComplete()
                               ? aggr_arguments[i]
                               : buffer_columns[i].second);
    }
    const auto buffer_struct =
      FunctionBinder::SortedAggregateBufferType(column_types);
    std::vector<SortedAggregateStateOrder> orders;
    auto order_value = input.GetConstant(4);
    ParseOrderBys(order_value, column_count, orders);
    if (orders.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("to_aggregate_state: an ordered aggregate state "
                              "must have at least one ORDER BY key"));
    }
    auto& buffer = bound_function.GetArguments()[0];
    buffer = LogicalType::LIST(buffer_struct);
    if (state_type != buffer) {
      arguments[0] = BoundCastExpression::AddCastToType(
        context, std::move(arguments[0]),
        LogicalType::LIST(LogicalType::TUPLE(std::move(column_types))));
    }
    bound_function.SetReturnType(CreateSortedAggregateStateType(
      aggr, bind_data->bind_data.get(), buffer_struct, orders));
    return std::move(bind_data);
  }

  auto state_layout = aggr.GetStateType(bind_data->bind_data.get()).type;
  bound_function.GetArguments()[0] = std::move(state_layout);
  bound_function.SetReturnType(
    CreateAggregateStateType(aggr, bind_data->bind_data.get()));
  return std::move(bind_data);
}

void ToAggregateStateFunction(DataChunk& input, ExpressionState& state,
                              Vector& result) {
  // the input type is verified to match the state layout at bind time - we only
  // need to reinterpret the vector
  result.Reinterpret(input.data[0]);
}

enum class StateCast : uint8_t {
  Refused,
  MayFail,
  Succeeds,
};

enum class ArgumentUse : uint8_t {
  Kept,
  Collated,
  Ranked,
};

std::optional<uint8_t> NumberScale(const LogicalType& type) {
  if (type.id() == LogicalTypeId::DECIMAL) {
    return DecimalType::GetScale(type);
  }
  return type.IsNumeric() || type.id() == LogicalTypeId::BOOLEAN
           ? std::optional<uint8_t>{0}
           : std::nullopt;
}

bool NeedsSameText(const LogicalType& type, ArgumentUse use) {
  return use != ArgumentUse::Kept &&
         TypeVisitor::Contains(type, [&](const LogicalType& part) {
           return part.id() == LogicalTypeId::VARCHAR &&
                  (use == ArgumentUse::Ranked ||
                   !StringType::GetCollation(part).empty());
         });
}

StateCast CastOfValues(const LogicalType& from, const LogicalType& to,
                       ArgumentUse use) {
  if ((NeedsSameText(from, use) || NeedsSameText(to, use)) &&
      !from.EqualsIncludingCollation(to)) {
    return StateCast::Refused;
  }
  if (LogicalType::DefaultForceMaxLogicalType(from, to) == to) {
    return StateCast::Succeeds;
  }
  switch (GetCastFidelity(from, to)) {
    case CastFidelity::Value:
      return StateCast::Succeeds;
    case CastFidelity::ValueOrError:
      return StateCast::MayFail;
    default:
      return StateCast::Refused;
  }
}

std::string PrimaryName(const std::string& aggregate) {
  const auto* found = sdb::catalog::Builtins::Get().Find(
    sdb::catalog::Kind::Aggregate, aggregate);
  if (!found) {
    return aggregate;
  }
  const auto& functions =
    found->As<sdb::catalog::AggregateDefinition>().functions;
  const auto primary_name = functions.GetFunctionByOffset(0)->alias_of;
  return primary_name.empty() ? aggregate : std::string{primary_name};
}

class StateSource {
 public:
  explicit StateSource(const LogicalType& state)
    : _layout{state.WithoutName()} {
    const auto& properties = state.GetExtensionInfo()->properties;
    _name = StringValue::Get(properties.at("function_name"));
    _aggregate = PrimaryName(_name);
    ParseStateParameters(properties.at("parameters"), _arguments, _constants);
    if (const auto orders = properties.find("order_bys");
        orders != properties.end()) {
      ParseOrderBys(orders->second, Columns().size(), _orders);
      for (idx_t at = 0; at < _arguments.size(); at++) {
        if (!_arguments[at].IsComplete()) {
          _arguments[at] = Columns()[at].second;
        }
      }
    }
  }

  bool IsSameAggregate(const StateSource& other) const {
    return _aggregate == other._aggregate && _orders == other._orders &&
           Separator() == other.Separator() &&
           (_orders.empty() || Columns().size() == other.Columns().size());
  }

  StateCast CastTo(const StateSource& target) const {
    if (IsCount() && target.IsCount() && _orders.empty() &&
        target._orders.empty()) {
      return StateCast::Succeeds;
    }
    if (!IsSameAggregate(target)) {
      return StateCast::Refused;
    }
    auto cast = StateCast::Succeeds;
    const auto argument_count =
      std::min(_arguments.size(), target._arguments.size());
    for (idx_t at = 0; at < argument_count; at++) {
      if (!_constants.contains(at)) {
        cast = std::min(cast, CastOfArgument(target, at));
      }
    }
    for (const auto& order : _orders) {
      cast = std::min(cast, CastOfValues(Columns()[order.column].second,
                                         target.Columns()[order.column].second,
                                         ArgumentUse::Collated));
    }
    return cast;
  }

  std::optional<LogicalType> Widened(ClientContext& context,
                                     const StateSource& other) const {
    const auto widen = [&](LogicalType& type, const LogicalType& other_type) {
      type = LogicalType::ForceMaxLogicalType(context, type, other_type);
    };
    auto arguments = _arguments;
    const auto argument_count =
      std::min(arguments.size(), other._arguments.size());
    for (idx_t at = 0; at < argument_count; at++) {
      if (!_constants.contains(at)) {
        widen(arguments[at], other._arguments[at]);
      }
    }
    std::unique_ptr<irs::pg::SqlErrorData> error;
    const auto bound =
      TryBindExportedAggregate(context, _name, arguments, _constants, error);
    if (!bound) {
      return std::nullopt;
    }
    if (_orders.empty()) {
      return CreateAggregateStateType(bound->aggr, bound->bind_data.get());
    }
    auto columns = Columns();
    for (idx_t at = 0; at < columns.size(); at++) {
      widen(columns[at].second, other.Columns()[at].second);
    }
    return CreateSortedAggregateStateType(
      bound->aggr, bound->bind_data.get(),
      LogicalType::STRUCT(std::move(columns)), _orders);
  }

  std::string ToString() const {
    std::vector<std::string> arguments;
    for (idx_t at = 0; at < _arguments.size(); at++) {
      const auto constant = _constants.find(at);
      arguments.push_back(constant == _constants.end()
                            ? TypeName(_arguments[at])
                            : constant->second.ToSQLString());
    }
    std::vector<std::string> orders;
    for (const auto& [column, order_type, null_order] : _orders) {
      orders.push_back(absl::StrCat(
        TypeName(Columns()[column].second),
        order_type == OrderType::DESCENDING ? " DESC" : "",
        null_order == OrderByNullType::NULLS_FIRST ? " NULLS FIRST"
                                                   : " NULLS LAST"));
    }
    return absl::StrCat(_name, "(", absl::StrJoin(arguments, ", "),
                        orders.empty() ? "" : " ORDER BY ",
                        absl::StrJoin(orders, ", "), ")");
  }

 private:
  static constexpr std::string_view kKeepFirstArgument[] = {
    "any_value",
    "arg_max",
    "arg_max_null",
    "arg_max_nulls_last",
    "arg_min",
    "arg_min_null",
    "arg_min_nulls_last",
    "count",
    "first",
    "last",
    "list",
    "median",
    "quantile_disc",
    "string_agg",
  };

  static std::string TypeName(const LogicalType& type) {
    return TypeExpression::CanRepresent(type)
             ? TypeExpression::FromLogicalType(type)->ToString()
             : absl::AsciiStrToLower(type.ToString());
  }

  const child_list_t<LogicalType>& Columns() const {
    return StructType::GetChildTypes(ListType::GetChildType(_layout));
  }

  bool IsCount() const {
    return _aggregate == "count" || _aggregate == "count_star";
  }

  std::string_view Separator() const {
    if (_aggregate != "string_agg") {
      return {};
    }
    const auto separator = _constants.find(1);
    return separator == _constants.end()
             ? std::string_view{","}
             : std::string_view{StringValue::Get(separator->second)};
  }

  ArgumentUse UseOf(idx_t at) const {
    if (at == 0 && absl::c_contains(kKeepFirstArgument, _aggregate)) {
      return ArgumentUse::Kept;
    }
    return _aggregate == "approx_top_k" ? ArgumentUse::Collated
                                        : ArgumentUse::Ranked;
  }

  bool Holds(const LogicalType& argument) const {
    return TypeVisitor::Contains(
      _layout, [&](const LogicalType& part) { return part == argument; });
  }

  StateCast CastOfArgument(const StateSource& target, idx_t at) const {
    const auto& from = _arguments[at];
    const auto& to = target._arguments[at];
    const auto scale = NumberScale(from);
    const bool same_unit = from == to || (scale && scale == NumberScale(to)) ||
                           (Holds(from) && target.Holds(to));
    return same_unit ? CastOfValues(from, to, UseOf(at)) : StateCast::Refused;
  }

  LogicalType _layout;
  std::string _name;
  std::string _aggregate;
  std::vector<LogicalType> _arguments;
  std::map<idx_t, Value> _constants;
  std::vector<SortedAggregateStateOrder> _orders;
};

bool AreStates(const LogicalType& left, const LogicalType& right) {
  return left.IsAggregateState() && right.IsAggregateState();
}

BoundCastInfo BindStateCast(BindCastInput& input, const LogicalType& source,
                            const LogicalType& target) {
  if (!AreStates(source, target)) {
    return nullptr;
  }
  const StateSource from{source};
  const StateSource to{target};
  if (from.CastTo(to) == StateCast::Refused) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_CANNOT_COERCE),
                    ERR_MSG("cannot cast the state of ", from.ToString(),
                            " to the state of ", to.ToString()),
                    CURSOR_POS(input.query_location));
  }
  return DefaultCasts::Reinterpreting(
    input.GetCastFunction(source.WithoutName(), target.WithoutName()));
}

bool PickState(LogicalTypeResolver& resolver, const LogicalType& left,
               const LogicalType& right, LogicalType& result) {
  const StateSource first{left};
  const StateSource second{right};
  auto best = StateCast::Refused;
  const auto consider = [&](const LogicalType& state) {
    const StateSource target{state};
    const auto cast = std::min(first.CastTo(target), second.CastTo(target));
    if (cast > best) {
      best = cast;
      result = state;
    }
  };
  result = left;
  consider(left);
  consider(right);
  if (best != StateCast::Succeeds && resolver.context &&
      first.IsSameAggregate(second)) {
    if (const auto widened = first.Widened(*resolver.context, second)) {
      consider(*widened);
    }
  }
  return true;
}

}  // namespace

void ExportAggregateFunction::RegisterCasts(CastFunctionSet& casts) {
  casts.RegisterBindCastFunction(BindStateCast);
  casts.RegisterCombineTypesRule({AreStates, PickState});
}

static bool HoldsTypeOfUser(const LogicalType& type) {
  return TypeVisitor::Contains(type, [](const LogicalType& part) {
    return part.IsNamed() && !sdb::catalog::IsBuiltin(part.Oid());
  });
}

//! Names a type by a cast, whose reference gets the schema when the statement
//! is printed. A text has none
static std::unique_ptr<ParsedExpression> TypeOfNull(const LogicalType& type) {
  std::vector<std::unique_ptr<ParsedExpression>> arguments;
  arguments.push_back(std::make_unique<CastExpression>(
    type, ConstantExpression::FromValue(Value())));
  return FunctionExpression::Builtin("get_type", std::move(arguments));
}

std::unique_ptr<ParsedExpression> ExportAggregateFunction::StateToSQL(
  const LogicalType& type, std::unique_ptr<ParsedExpression> value) {
  auto info = type.GetExtensionInfo();
  if (!type.IsAggregateState() || !info) {
    return nullptr;
  }
  auto name = info->properties.find("function_name");
  auto parameters = info->properties.find("parameters");
  const bool has_function_name =
    name != info->properties.end() && !name->second.IsNull() &&
    name->second.type().id() == LogicalTypeId::VARCHAR;
  const bool has_parameters =
    parameters != info->properties.end() && !parameters->second.IsNull() &&
    parameters->second.type().id() == LogicalTypeId::LIST;
  if (!has_function_name || !has_parameters) {
    return nullptr;
  }
  std::vector<LogicalType> types;
  std::map<idx_t, Value> constants;
  ParseStateParameters(parameters->second, types, constants);
  const bool refers_to_types = absl::c_any_of(types, HoldsTypeOfUser);
  std::vector<Value> type_texts;
  std::vector<std::unique_ptr<ParsedExpression>> type_references;
  std::vector<std::unique_ptr<ParsedExpression>> constant_arguments;
  for (idx_t i = 0; i < types.size(); i++) {
    if (!TypeExpression::CanRepresent(types[i]) ||
        TypeVisitor::Contains(types[i], [](const LogicalType& child) {
          return child.id() == LogicalTypeId::VARCHAR &&
                 !StringType::GetCollation(child).empty();
        })) {
      return nullptr;
    }
    if (refers_to_types) {
      type_references.push_back(TypeOfNull(types[i]));
    } else {
      type_texts.emplace_back(types[i].ToString());
    }
    auto entry = constants.find(i);
    std::unique_ptr<ParsedExpression> constant;
    try {
      constant = ConstantExpression::FromValue(
        entry == constants.end() ? Value() : entry->second);
    } catch (const irs::FeatureNotSupported&) {
      return nullptr;
    }
    constant_arguments.push_back(std::make_unique<CastExpression>(
      LogicalType::VARIANT(), std::move(constant)));
  }
  std::vector<std::unique_ptr<ParsedExpression>> arguments;
  arguments.push_back(std::move(value));
  arguments.push_back(ConstantExpression::FromValue(name->second));
  arguments.push_back(
    refers_to_types
      ? FunctionExpression::Builtin("list_value", std::move(type_references))
      : ConstantExpression::FromValue(
          Value::LIST(LogicalType::VARCHAR, std::move(type_texts))));
  arguments.push_back(
    FunctionExpression::Builtin("list_value", std::move(constant_arguments)));
  auto orders = info->properties.find("order_bys");
  if (orders != info->properties.end()) {
    arguments.push_back(ConstantExpression::FromValue(orders->second));
  }
  return FunctionExpression::Builtin("to_aggregate_state",
                                     std::move(arguments));
}

void ExportAggregateFunction::SetStateExport(
  BoundAggregateExpression& aggregate, LogicalType state_layout) {
  auto& bound_function = aggregate.FunctionMutable();
  // functions with an explicit export callback use it as the finalize; others
  // use the field-based serialization
  bound_function.SetStateFinalizeCallback(
    bound_function.HasExportAggregateStateCallback()
      ? bound_function.GetExportAggregateStateCallback()
      : ExportAggregateFinalize);
  // statistics propagation is no longer correct post
  bound_function.SetStatisticsCallback(nullptr);
  bound_function.SetReturnType(state_layout);
  // exported state always produces a valid (non-NULL) struct even for empty
  // inputs
  bound_function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  aggregate.StateExportModeMutable() = AggregateStateExportMode::STATE_EXPORT;
  aggregate.SetReturnType(std::move(state_layout));
}

std::unique_ptr<BoundAggregateExpression> ExportAggregateFunction::Bind(
  std::unique_ptr<BoundAggregateExpression> child_aggregate) {
  auto& bound_function = child_aggregate->Function();
  if (!bound_function.HasStateCombineCallback()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Cannot use EXPORT_STATE for non-combinable function ",
              SQLQuotedIdentifier::ToString(bound_function.GetName())));
  }
  if (bound_function.HasExportAggregateStateCallback() !=
      bound_function.HasImportAggregateStateCallback()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Aggregate function ",
              SQLQuotedIdentifier::ToString(bound_function.GetName()),
              " must define either both or neither of the "
              "export_aggregate_state/import_aggregate_state callbacks"));
  }
  if (!bound_function.HasGetStateTypeCallback()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG(
        "Aggregate function ",
        SQLQuotedIdentifier::ToString(bound_function.GetName()),
        " does not have a state type callback defined - cannot export state"));
  }
  D_ASSERT(bound_function.HasStateSizeCallback());
  D_ASSERT(bound_function.HasStateFinalizeCallback());
  D_ASSERT(child_aggregate->Function().GetReturnType().id() !=
           LogicalTypeId::INVALID);
  if (child_aggregate->SortsItsInput()) {
    // ordered aggregate: export the buffer of values. The sorted wrapper is
    // built later (physical planning); here we only fix the AGGREGATE_STATE
    // type so downstream binding (finalize/combine) sees it
    LogicalType buffer_struct;
    std::vector<SortedAggregateStateOrder> orders;
    idx_t argument_count;  // re-derived from the inner aggregate on re-bind
    FunctionBinder::GetSortedAggregateStateLayout(
      *child_aggregate, buffer_struct, orders, argument_count);
    SetStateExport(*child_aggregate,
                   CreateSortedAggregateStateType(
                     bound_function, child_aggregate->BindInfo().get(),
                     buffer_struct, orders));
    return child_aggregate;
  }
  child_aggregate->GetOrderBysMutable().reset();
  SetStateExport(*child_aggregate,
                 CreateAggregateStateType(bound_function,
                                          child_aggregate->BindInfo().get()));
  return child_aggregate;
}

std::vector<SortedAggregateStateOrder>
ExportAggregateFunction::GetSortedStateOrders(const LogicalType& state_type) {
  std::vector<SortedAggregateStateOrder> orders;
  const auto info = state_type.GetExtensionInfo();
  const auto found = info->properties.find("order_bys");
  if (found != info->properties.end()) {
    const auto& buffer = ListType::GetChildType(state_type);
    ParseOrderBys(found->second, StructType::GetChildCount(buffer), orders);
  }
  return orders;
}

ScalarFunction FinalizeFun::GetFunction() {
  auto function = ScalarFunction("finalize", {}, LogicalTypeId::INVALID,
                                 AggregateStateFinalize, BindAggregateState,
                                 nullptr, InitFinalizeState);
  function.GetSignature().AddParameter("state", LogicalTypeId::ANY);
  function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);

  return function;
}

ScalarFunction CombineFun::GetFunction() {
  auto function =
    ScalarFunction("combine", {}, LogicalTypeId::ANY, AggregateStateCombine,
                   BindAggregateState, nullptr, InitCombineState);
  function.GetSignature()
    .AddParameter("state1", LogicalTypeId::ANY)
    .AddParameter("state2", LogicalTypeId::ANY);
  function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return function;
}

ScalarFunctionSet ToAggregateStateFun::GetFunctions() {
  ScalarFunctionSet set("to_aggregate_state");
  std::vector<LogicalType> arguments{LogicalTypeId::ANY, LogicalType::VARCHAR,
                                     LogicalType::LIST(LogicalType::ANY)};
  for (idx_t optional_args = 0; optional_args < 3; optional_args++) {
    if (optional_args == 1) {
      // optional fourth argument: constant parameter values as a list with one
      // entry per argument (e.g. [NULL, ','])
      arguments.emplace_back(LogicalTypeId::ANY);
    } else if (optional_args == 2) {
      // optional fifth argument: the ORDER BY of an ordered aggregate, as a
      // list of {column, order} structs (e.g. [{'column': 1, 'order': 'DESC
      // NULLS LAST'}])
      arguments.emplace_back(LogicalTypeId::ANY);
    }
    ScalarFunction function("to_aggregate_state", arguments, LogicalTypeId::ANY,
                            ToAggregateStateFunction, ToAggregateStateBind);
    auto& sig = function.GetSignature();
    sig.GetParameter(0).SetName("data");
    sig.GetParameter(1).SetName("name");
    sig.GetParameter(2).SetName("signature");
    if (sig.GetParameterCount() > 3) {
      sig.GetParameter(3).SetName("constant_parameters");
    }
    if (sig.GetParameterCount() > 4) {
      sig.GetParameter(4).SetName("order_by");
    }
    function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
    set.AddFunction(std::move(function));
  }
  return set;
}

AggregateFunction CombineAggrFun::GetFunction() {
  auto function = AggregateFunction(
    "combine_aggr", {}, LogicalTypeId::ANY, nullptr, nullptr, CombineAggrUpdate,
    nullptr, CombineAggrFinalize, FunctionNullHandling::SPECIAL_HANDLING,
    nullptr, CombineAggrBind, nullptr, nullptr, nullptr);
  function.GetSignature().AddParameter("arg", LogicalTypeId::ANY);
  function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return function;
}

AggregateFunctionSet CombineAggrFun::GetFunctions() {
  AggregateFunctionSet set("combine_aggr");
  set.AddFunction(GetFunction());
  auto repeated = AggregateFunction(
    "combine_aggr", {}, LogicalTypeId::ANY, nullptr, nullptr, CombineAggrUpdate,
    nullptr, CombineAggrFinalize, FunctionNullHandling::SPECIAL_HANDLING,
    nullptr, CombineAggrBind, nullptr, nullptr, nullptr);
  repeated.GetSignature()
    .AddParameter("arg", LogicalTypeId::ANY)
    .AddParameter("multiplicities", LogicalType::BIGINT);
  repeated.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  set.AddFunction(std::move(repeated));
  return set;
}

}  // namespace duckdb
