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

#pragma once

#include <array>
#include <cstdint>
#include <cstring>
#include <memory>
#include <type_traits>
#include <utility>
#include <vector>

#include "server/execution/context.hpp"
#include "server/function/aggregate/executor.hpp"
#include "server/function/aggregate_frame_kernels.hpp"
#include "server/function/aggregate_state.hpp"
#include "server/function/aggregate_state_layout.hpp"
#include "server/function/function.hpp"
#include "server/optimizer/type.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/result_modifier.hpp"

namespace duckdb {

class Binder;
class BoundAggregateFunction;
class ColumnDataCollection;
class Deserializer;
class FunctionExpression;
class InterruptState;
class Serializer;
struct AggregateRewriteCostInput;
struct AggregateRewriteInput;
struct AggregateRewritePlan;

struct FrameDelta {
  int64_t begin = 0;
  int64_t end = 0;
};

using FrameStats = std::array<FrameDelta, 2>;

struct WindowPartitionInput {
  ExecutionContext& context;
  const ColumnDataCollection* inputs;
  const idx_t count;
  const std::vector<column_t> column_ids;
  const std::vector<bool>& all_valid;
  const ValidityMask& filter_mask;
  const FrameStats stats;
  InterruptState& interrupt_state;
};

class BindAggregateFunctionInput : public BindFunctionInput {
 public:
  BindAggregateFunctionInput(
    ClientContext& context, BoundAggregateFunction& bound_function,
    std::vector<std::unique_ptr<Expression>>& arguments,
    optional_ptr<Binder> binder = nullptr);

  BoundAggregateFunction& GetBoundFunction() const noexcept {
    return _bound_function;
  }
  optional_ptr<Binder> GetBinder() const noexcept { return _binder; }
  const sdb::catalog::RoleAccess& Role() const;

 private:
  BoundAggregateFunction& _bound_function;
  optional_ptr<Binder> _binder;
};

struct AggregateFunctionUnbindInput {
  const BoundAggregateExpression& expression;
  std::vector<std::unique_ptr<ParsedExpression>> children;
};

struct AggregateImportInputData {
  const AggregateStateLayout& layout;
  const Vector& input_vec;
  data_ptr_t dest_buffer;
  ArenaAllocator& allocator;
};

using aggregate_function_unbind_t =
  std::unique_ptr<FunctionExpression> (*)(AggregateFunctionUnbindInput& input);
using aggregate_size_t = idx_t (*)(AggregateStateInput& input);
using aggregate_initialize_t = void (*)(AggregateStateInput& input,
                                        data_ptr_t* states, idx_t count);
using aggregate_update_t = void (*)(Vector inputs[],
                                    AggregateInputData& aggr_input_data,
                                    idx_t input_count, Vector& state,
                                    idx_t count);
using aggregate_combine_t = void (*)(Vector& state, Vector& combined,
                                     AggregateInputData& aggr_input_data,
                                     idx_t count);
using aggregate_combine_exported_t =
  void (*)(const data_ptr_t* states, const data_ptr_t* combined,
           const idx_t* multiplicities, AggregateInputData& aggr_input_data,
           idx_t count);
using aggregate_finalize_t =
  void (*)(Vector& state, AggregateFinalizeInputData& finalize_input_data,
           Vector& result, idx_t count, idx_t offset);
using aggregate_init_local_state_finalize_t =
  std::unique_ptr<FunctionLocalState> (*)(
    const BoundAggregateFunction& function,
    optional_ptr<FunctionData> bind_data);
using aggregate_statistics_t = std::unique_ptr<BaseStatistics> (*)(
  ClientContext& context, BoundAggregateExpression& expr,
  AggregateStatisticsInput& input);
using bind_aggregate_function_t =
  std::unique_ptr<FunctionData> (*)(BindAggregateFunctionInput& input);
using aggregate_destructor_t = void (*)(Vector& state,
                                        AggregateInputData& aggr_input_data,
                                        idx_t count);
using aggregate_cluster_update_t = void (*)(Vector inputs[],
                                            AggregateInputData& aggr_input_data,
                                            idx_t input_count,
                                            const ClusteredAggr& clustered,
                                            idx_t count);
using aggregate_window_batch_t = void (*)(AggregateInputData& aggr_input_data,
                                          const WindowPartitionInput& partition,
                                          const_data_ptr_t g_state,
                                          data_ptr_t l_state,
                                          const SubFrames* subframes_per_row,
                                          idx_t count, Vector& result,
                                          idx_t row_idx);
using aggregate_wininit_t = void (*)(AggregateInputData& aggr_input_data,
                                     const WindowPartitionInput& partition,
                                     data_ptr_t g_state);
using aggregate_serialize_t =
  void (*)(Serializer& serializer, const optional_ptr<FunctionData> bind_data,
           const BoundAggregateFunction& function);
using aggregate_deserialize_t = std::unique_ptr<FunctionData> (*)(
  Deserializer& deserializer, BoundAggregateFunction& function);
using aggregate_get_state_type_t =
  AggregateStateLayout (*)(AggregateLayoutInput& input);
using aggregate_direct_rewrite_t =
  std::unique_ptr<Expression> (*)(AggregateRewriteInput& input);
using aggregate_rewrite_t =
  std::unique_ptr<AggregateRewritePlan> (*)(AggregateRewriteInput& input);
using aggregate_rewrite_cost_t = bool (*)(AggregateRewriteCostInput& input);
using aggregate_import_state_t = void (*)(AggregateImportInputData& input);

enum class AggregateRewritePolicy : uint8_t {
  MANDATORY,
  UNCONDITIONAL,
  COST_BASED,
};

enum class AggregateDestructorType : uint8_t {
  STANDARD,
  LEGACY,
};

class AggregateFunctionCallbacks {
 public:
  bool operator==(const AggregateFunctionCallbacks&) const = default;

  bool HasBindCallback() const noexcept { return bind; }
  bind_aggregate_function_t GetBindCallback() const noexcept { return bind; }
  void SetBindCallback(bind_aggregate_function_t callback) noexcept {
    bind = callback;
  }

  bool HasUnbindCallback() const noexcept { return unbind; }
  aggregate_function_unbind_t GetUnbindCallback() const noexcept {
    return unbind;
  }
  void SetUnbindCallback(aggregate_function_unbind_t callback) noexcept {
    unbind = callback;
  }

  bool HasStateSizeCallback() const noexcept { return state_size; }
  aggregate_size_t GetStateSizeCallback() const noexcept { return state_size; }
  void SetStateSizeCallback(aggregate_size_t callback) noexcept {
    state_size = callback;
  }

  aggregate_initialize_t GetStateInitCallback() const noexcept {
    return initialize;
  }
  void SetStateInitCallback(aggregate_initialize_t callback) noexcept {
    initialize = callback;
    frame_kernels = nullptr;
  }

  bool HasStateUpdateCallback() const noexcept { return update; }
  aggregate_update_t GetStateUpdateCallback() const noexcept { return update; }
  void SetStateUpdateCallback(aggregate_update_t callback) noexcept {
    update = callback;
    frame_kernels = nullptr;
  }

  aggregate_cluster_update_t GetStateClusterUpdateCallback() const noexcept {
    return cluster_update;
  }
  void SetStateClusterUpdateCallback(
    aggregate_cluster_update_t callback) noexcept {
    cluster_update = callback;
  }

  bool HasStateCombineCallback() const noexcept { return combine; }
  aggregate_combine_t GetStateCombineCallback() const noexcept {
    return combine;
  }
  void SetStateCombineCallback(aggregate_combine_t callback) noexcept {
    combine = callback;
    frame_kernels = nullptr;
    combine_exported = nullptr;
  }

  aggregate_combine_exported_t GetCombineExportedCallback() const noexcept {
    return combine_exported;
  }
  void SetCombineExportedCallback(
    aggregate_combine_exported_t callback) noexcept {
    combine_exported = callback;
  }

  bool HasStateFinalizeCallback() const noexcept { return finalize; }
  aggregate_finalize_t GetStateFinalizeCallback() const noexcept {
    return finalize;
  }
  void SetStateFinalizeCallback(aggregate_finalize_t callback) noexcept {
    finalize = callback;
    frame_kernels = nullptr;
    state_value_read = nullptr;
  }

  const AggregateStateValueRead* GetStateValueRead() const noexcept {
    return state_value_read;
  }

  bool HasInitLocalStateFinalizeCallback() const noexcept {
    return init_local_state_finalize;
  }
  aggregate_init_local_state_finalize_t GetInitLocalStateFinalizeCallback()
    const noexcept {
    return init_local_state_finalize;
  }
  void SetInitLocalStateFinalizeCallback(
    aggregate_init_local_state_finalize_t callback) noexcept {
    init_local_state_finalize = callback;
  }

  bool HasStateDestructorCallback() const noexcept { return destructor; }
  aggregate_destructor_t GetStateDestructorCallback() const noexcept {
    return destructor;
  }
  void SetStateDestructorCallback(aggregate_destructor_t callback) noexcept {
    destructor = callback;
  }

  bool HasWindowInitCallback() const noexcept { return window_init; }
  aggregate_wininit_t GetWindowInitCallback() const noexcept {
    return window_init;
  }
  void SetWindowInitCallback(aggregate_wininit_t callback) noexcept {
    window_init = callback;
  }
  aggregate_window_batch_t GetWindowBatchCallback() const noexcept {
    return window_batch;
  }
  void SetWindowBatchCallback(aggregate_window_batch_t callback) noexcept {
    window_batch = callback;
  }

  optional_ptr<const AggregateFrameKernels> GetFrameKernels() const noexcept {
    return frame_kernels;
  }
  void SetFrameKernels(const AggregateFrameKernels& kernels) noexcept {
    frame_kernels = &kernels;
  }

  bool HasStatisticsCallback() const noexcept { return statistics; }
  aggregate_statistics_t GetStatisticsCallback() const noexcept {
    return statistics;
  }
  void SetStatisticsCallback(aggregate_statistics_t callback) noexcept {
    statistics = callback;
  }

  aggregate_serialize_t GetSerializeCallback() const noexcept {
    return serialize;
  }
  void SetSerializeCallback(aggregate_serialize_t callback) noexcept {
    serialize = callback;
  }
  aggregate_deserialize_t GetDeserializeCallback() const noexcept {
    return deserialize;
  }
  void SetDeserializeCallback(aggregate_deserialize_t callback) noexcept {
    deserialize = callback;
  }

  bool HasDirectRewriteCallback() const noexcept { return direct_rewrite; }
  aggregate_direct_rewrite_t GetDirectRewriteCallback() const noexcept {
    return direct_rewrite;
  }
  void SetDirectRewriteCallback(aggregate_direct_rewrite_t callback) noexcept {
    direct_rewrite = callback;
  }

  bool HasRewriteCallback() const noexcept { return rewrite; }
  aggregate_rewrite_t GetRewriteCallback() const noexcept { return rewrite; }
  AggregateRewritePolicy GetRewritePolicy() const noexcept {
    return rewrite_policy;
  }
  OptimizerType GetRewriteOptimizerType() const noexcept {
    return rewrite_optimizer_type;
  }
  aggregate_rewrite_cost_t GetRewriteCostCallback() const noexcept {
    return rewrite_cost;
  }
  void SetRewriteCallback(aggregate_rewrite_t callback,
                          AggregateRewritePolicy policy,
                          OptimizerType optimizer_type = OptimizerType::INVALID,
                          aggregate_rewrite_cost_t cost = nullptr) noexcept {
    SDB_ASSERT(callback);
    SDB_ASSERT((policy == AggregateRewritePolicy::MANDATORY) ==
               (optimizer_type == OptimizerType::INVALID));
    SDB_ASSERT((policy == AggregateRewritePolicy::COST_BASED) ==
               static_cast<bool>(cost));
    rewrite = callback;
    rewrite_policy = policy;
    rewrite_optimizer_type = optimizer_type;
    rewrite_cost = cost;
  }

  bool HasGetStateTypeCallback() const noexcept { return get_state_type; }
  aggregate_get_state_type_t GetStateTypeCallback() const noexcept {
    return get_state_type;
  }

  bool HasExportAggregateStateCallback() const noexcept {
    return export_aggregate_state;
  }
  aggregate_finalize_t GetExportAggregateStateCallback() const noexcept {
    return export_aggregate_state;
  }
  void SetExportAggregateStateCallback(aggregate_finalize_t callback) noexcept {
    export_aggregate_state = callback;
  }

  bool HasImportAggregateStateCallback() const noexcept {
    return import_aggregate_state;
  }
  aggregate_import_state_t GetImportAggregateStateCallback() const noexcept {
    return import_aggregate_state;
  }
  void SetImportAggregateStateCallback(
    aggregate_import_state_t callback) noexcept {
    import_aggregate_state = callback;
  }

  bool CanAggregate() const noexcept { return update || combine || finalize; }
  bool CanWindow() const noexcept { return window_batch; }

 protected:
  aggregate_size_t state_size = nullptr;
  aggregate_initialize_t initialize = nullptr;
  aggregate_update_t update = nullptr;
  aggregate_combine_t combine = nullptr;
  aggregate_finalize_t finalize = nullptr;
  aggregate_init_local_state_finalize_t init_local_state_finalize = nullptr;
  aggregate_cluster_update_t cluster_update = nullptr;
  aggregate_wininit_t window_init = nullptr;
  aggregate_window_batch_t window_batch = nullptr;
  const AggregateFrameKernels* frame_kernels = nullptr;
  bind_aggregate_function_t bind = nullptr;
  aggregate_function_unbind_t unbind = nullptr;
  aggregate_destructor_t destructor = nullptr;
  aggregate_statistics_t statistics = nullptr;
  aggregate_serialize_t serialize = nullptr;
  aggregate_deserialize_t deserialize = nullptr;
  aggregate_direct_rewrite_t direct_rewrite = nullptr;
  aggregate_rewrite_t rewrite = nullptr;
  aggregate_rewrite_cost_t rewrite_cost = nullptr;
  aggregate_get_state_type_t get_state_type = nullptr;
  const AggregateStateValueRead* state_value_read = nullptr;
  aggregate_finalize_t export_aggregate_state = nullptr;
  aggregate_import_state_t import_aggregate_state = nullptr;
  aggregate_combine_exported_t combine_exported = nullptr;
  AggregateRewritePolicy rewrite_policy = AggregateRewritePolicy::UNCONDITIONAL;
  OptimizerType rewrite_optimizer_type = OptimizerType::INVALID;
};

struct AggregateFunctionProperties : FunctionProperties {
  bool operator==(const AggregateFunctionProperties&) const = default;

  AggregateOrderDependent order_dependent =
    AggregateOrderDependent::ORDER_DEPENDENT;
  AggregateDistinctDependent distinct_dependent =
    AggregateDistinctDependent::DISTINCT_DEPENDENT;
  bool single_value_identity = false;
  bool is_holistic = false;
  bool sorts_to_finalize = false;
  bool keeps_null_rows = false;
  bool gathers_rows = true;
  AggregateConcatenation concatenation = AggregateConcatenation::NONE;
};

class BaseAggregateFunction
  : public WithProperties<AggregateFunctionProperties>,
    public AggregateFunctionCallbacks {
 public:
  const AggregateFunctionCallbacks& GetCallbacks() const noexcept {
    return *this;
  }
  AggregateFunctionCallbacks& GetCallbacks() noexcept { return *this; }

  AggregateOrderDependent GetOrderDependent() const noexcept {
    return properties.order_dependent;
  }
  void SetOrderDependent(AggregateOrderDependent value) noexcept {
    properties.order_dependent = value;
  }
  AggregateDistinctDependent GetDistinctDependent() const noexcept {
    return properties.distinct_dependent;
  }
  void SetDistinctDependent(AggregateDistinctDependent value) noexcept {
    properties.distinct_dependent = value;
  }
  bool HasSingleValueIdentity() const noexcept {
    return properties.single_value_identity;
  }
  void SetSingleValueIdentity(bool value) noexcept {
    properties.single_value_identity = value;
  }
  bool IsHolistic() const noexcept { return properties.is_holistic; }
  void SetIsHolistic(bool value) noexcept { properties.is_holistic = value; }
  bool SortsToFinalize() const noexcept { return properties.sorts_to_finalize; }
  void SetSortsToFinalize(bool value) noexcept {
    properties.sorts_to_finalize = value;
  }
  bool KeepsNullRows() const noexcept { return properties.keeps_null_rows; }
  void SetKeepsNullRows(bool value) noexcept {
    properties.keeps_null_rows = value;
  }
  bool GathersRows() const noexcept { return properties.gathers_rows; }
  void SetGathersRows(bool value) noexcept { properties.gathers_rows = value; }
  AggregateConcatenation GetConcatenation() const noexcept {
    return properties.concatenation;
  }
  void SetConcatenation(AggregateConcatenation value) noexcept {
    properties.concatenation = value;
  }
};

class AggregateFunction : public BaseAggregateFunction, public SimpleFunction {
 public:
  AggregateFunction(Identifier name, std::vector<LogicalType> arguments,
                    LogicalType return_type, aggregate_size_t state_size,
                    aggregate_initialize_t initialize,
                    aggregate_update_t update, aggregate_combine_t combine,
                    aggregate_finalize_t finalize,
                    FunctionNullHandling null_handling =
                      FunctionNullHandling::DEFAULT_NULL_HANDLING,
                    aggregate_cluster_update_t cluster_update = nullptr,
                    bind_aggregate_function_t bind = nullptr,
                    aggregate_destructor_t destructor = nullptr,
                    aggregate_statistics_t statistics = nullptr,
                    aggregate_window_batch_t window_batch = nullptr,
                    aggregate_serialize_t serialize = nullptr,
                    aggregate_deserialize_t deserialize = nullptr);

  AggregateFunction(Identifier name, std::vector<LogicalType> arguments,
                    LogicalType return_type, aggregate_size_t state_size,
                    aggregate_initialize_t initialize,
                    aggregate_update_t update, aggregate_combine_t combine,
                    aggregate_finalize_t finalize,
                    aggregate_cluster_update_t cluster_update,
                    bind_aggregate_function_t bind = nullptr,
                    aggregate_destructor_t destructor = nullptr,
                    aggregate_statistics_t statistics = nullptr,
                    aggregate_window_batch_t window_batch = nullptr,
                    aggregate_serialize_t serialize = nullptr,
                    aggregate_deserialize_t deserialize = nullptr)
    : AggregateFunction{std::move(name),
                        std::move(arguments),
                        std::move(return_type),
                        state_size,
                        initialize,
                        update,
                        combine,
                        finalize,
                        FunctionNullHandling::DEFAULT_NULL_HANDLING,
                        cluster_update,
                        bind,
                        destructor,
                        statistics,
                        window_batch,
                        serialize,
                        deserialize} {}

  AggregateFunction(std::vector<LogicalType> arguments, LogicalType return_type,
                    aggregate_size_t state_size,
                    aggregate_initialize_t initialize,
                    aggregate_update_t update, aggregate_combine_t combine,
                    aggregate_finalize_t finalize,
                    FunctionNullHandling null_handling =
                      FunctionNullHandling::DEFAULT_NULL_HANDLING,
                    aggregate_cluster_update_t cluster_update = nullptr,
                    bind_aggregate_function_t bind = nullptr,
                    aggregate_destructor_t destructor = nullptr,
                    aggregate_statistics_t statistics = nullptr,
                    aggregate_window_batch_t window_batch = nullptr,
                    aggregate_serialize_t serialize = nullptr,
                    aggregate_deserialize_t deserialize = nullptr)
    : AggregateFunction{Identifier{},
                        std::move(arguments),
                        std::move(return_type),
                        state_size,
                        initialize,
                        update,
                        combine,
                        finalize,
                        null_handling,
                        cluster_update,
                        bind,
                        destructor,
                        statistics,
                        window_batch,
                        serialize,
                        deserialize} {}

  AggregateFunction(std::vector<LogicalType> arguments, LogicalType return_type,
                    aggregate_size_t state_size,
                    aggregate_initialize_t initialize,
                    aggregate_update_t update, aggregate_combine_t combine,
                    aggregate_finalize_t finalize,
                    aggregate_cluster_update_t cluster_update,
                    bind_aggregate_function_t bind = nullptr,
                    aggregate_destructor_t destructor = nullptr,
                    aggregate_statistics_t statistics = nullptr,
                    aggregate_window_batch_t window_batch = nullptr,
                    aggregate_serialize_t serialize = nullptr,
                    aggregate_deserialize_t deserialize = nullptr)
    : AggregateFunction{Identifier{},
                        std::move(arguments),
                        std::move(return_type),
                        state_size,
                        initialize,
                        update,
                        combine,
                        finalize,
                        FunctionNullHandling::DEFAULT_NULL_HANDLING,
                        cluster_update,
                        bind,
                        destructor,
                        statistics,
                        window_batch,
                        serialize,
                        deserialize} {}

  AggregateFunction(std::vector<LogicalType> arguments, LogicalType return_type,
                    aggregate_size_t state_size,
                    aggregate_initialize_t initialize,
                    aggregate_wininit_t window_init,
                    aggregate_window_batch_t window_batch,
                    bind_aggregate_function_t bind = nullptr,
                    aggregate_destructor_t destructor = nullptr,
                    aggregate_statistics_t statistics = nullptr,
                    aggregate_serialize_t serialize = nullptr,
                    aggregate_deserialize_t deserialize = nullptr)
    : AggregateFunction{Identifier{},
                        std::move(arguments),
                        std::move(return_type),
                        state_size,
                        initialize,
                        nullptr,
                        nullptr,
                        nullptr,
                        FunctionNullHandling::DEFAULT_NULL_HANDLING,
                        nullptr,
                        bind,
                        destructor,
                        statistics,
                        window_batch,
                        serialize,
                        deserialize} {
    this->window_init = window_init;
  }

  std::unique_ptr<BoundAggregateExpression> Bind(
    ClientContext& context,
    std::vector<std::unique_ptr<Expression>> arguments) const;

  static std::unique_ptr<BaseStatistics> PropagateInputValueStats(
    ClientContext& context, BoundAggregateExpression& expr,
    AggregateStatisticsInput& input);

  AggregateFunction& SetStructStateExport(
    aggregate_get_state_type_t callback) noexcept {
    get_state_type = callback;
    return *this;
  }
  AggregateFunction& SetStateExportCallbacks(
    aggregate_get_state_type_t state_type, aggregate_finalize_t export_state,
    aggregate_import_state_t import_state) noexcept {
    get_state_type = state_type;
    export_aggregate_state = export_state;
    import_aggregate_state = import_state;
    return *this;
  }

  template<typename State, typename Result, typename Op>
  static AggregateFunction NullaryAggregate(const LogicalType& return_type) {
    AggregateFunction result{{},
                             return_type,
                             StateSize<State>,
                             StateInitialize<State, Op>,
                             NullaryScatterUpdate<State, Op>,
                             StateCombine<State, Op>,
                             StateFinalize<State, Result, Op>,
                             NullaryClusterUpdate<State, Op>};
    WireCombineExported<State, Op>(result);
    WireStructStateType<State>(result);
    return result;
  }

  template<
    typename State, typename Input, typename Result, typename Op,
    AggregateDestructorType Destructor = AggregateDestructorType::STANDARD>
  static AggregateFunction UnaryAggregate(const LogicalType& input_type,
                                          const LogicalType& return_type,
                                          const char* name = nullptr) {
    AggregateFunction result{{input_type},
                             return_type,
                             StateSize<State>,
                             StateInitialize<State, Op, Destructor>,
                             UnaryScatterUpdate<State, Input, Op>,
                             StateCombine<State, Op>,
                             StateFinalize<State, Result, Op>};
    if (name) {
      result.GetSignature().GetParameter(0).SetName(name);
    }
    if constexpr (AggregateExecutor::HasClusteredLocalState<Op, State> ||
                  AggregateExecutor::HasClusteredOperation<Op, Input, State>) {
      result.cluster_update = UnaryClusterUpdate<State, Input, Op>;
    }
    if constexpr (requires(State& state, AggregateInputData& data) {
                    Op::template Destroy<State>(state, data);
                  }) {
      result.destructor = StateDestroy<State, Op>;
    }
    WireFrameKernels<AggregateUnaryFrameReader<State, Input, Op>, State, Result,
                     Op>(result);
    WireCombineExported<State, Op>(result);
    WireStructStateType<State>(result);
    return result;
  }

  template<
    typename State, typename A, typename B, typename Result, typename Op,
    AggregateDestructorType Destructor = AggregateDestructorType::STANDARD>
  static AggregateFunction BinaryAggregate(const LogicalType& a_type,
                                           const LogicalType& b_type,
                                           const LogicalType& return_type) {
    AggregateFunction result{{a_type, b_type},
                             return_type,
                             StateSize<State>,
                             StateInitialize<State, Op, Destructor>,
                             BinaryScatterUpdate<State, A, B, Op>,
                             StateCombine<State, Op>,
                             StateFinalize<State, Result, Op>};
    WireFrameKernels<AggregateBinaryFrameReader<State, A, B, Op>, State, Result,
                     Op>(result);
    WireCombineExported<State, Op>(result);
    WireStructStateType<State>(result);
    return result;
  }

  template<typename Reader, typename State, typename Result, typename Op>
  static void WireFrameKernels(AggregateFunction& result) {
    if constexpr (AggregateHasPlainState<Op>) {
      result.SetFrameKernels(
        AggregateFrameKernel<State, Result, Op, Reader>::KERNELS);
    }
  }

  template<typename State, typename Op>
  static void WireCombineExported(AggregateFunction& result) {
    if constexpr (requires(const State& source, State& target,
                           AggregateInputData& data) {
                    Op::template RepeatedCombine<State, Op>(source, target,
                                                            data, idx_t{1});
                  }) {
      result.SetCombineExportedCallback(
        AggregateExecutor::CombineExported<State, Op>);
    }
  }

  template<typename Source, typename State>
  static LogicalType BuildStateLogical(
    const BoundAggregateFunction& bound_function);

  template<typename State>
  static void WireStructStateType(AggregateFunction& result);

  template<typename State>
  AggregateFunction& SetPlainStateValue() {
    static_assert(HasScalarStateLayoutValue<State>,
                  "The layout of the state must hold a single plain value");
    static const auto kRead = AggregateStateValueRead::FromField(
      [] {
        if constexpr (HasStructStateType<State>) {
          return BuildStateField<typename State::STATE_TYPE>();
        } else {
          return BuildStateField<State>();
        }
      }(),
      sizeof(State));
    state_value_read = &kRead;
    return *this;
  }

  template<typename State>
  static idx_t StateSize(AggregateStateInput&) {
    return sizeof(State);
  }

  template<
    typename State, typename Op,
    AggregateDestructorType Destructor = AggregateDestructorType::STANDARD>
  static void StateInitialize(AggregateStateInput&, data_ptr_t* states,
                              idx_t count) {
    static_assert(std::is_trivially_move_constructible_v<State> ||
                    Destructor == AggregateDestructorType::LEGACY,
                  "Aggregate state must be trivially move constructible");
    for (idx_t i = 0; i < count; ++i) {
      if constexpr (requires(State& state) { Op::Initialize(state); }) {
        Op::Initialize(*reinterpret_cast<State*>(states[i]));
      } else {
        std::memset(states[i], 0, sizeof(State));
      }
    }
  }

  template<typename State, typename Op>
  static void NullaryScatterUpdate(Vector[], AggregateInputData& data,
                                   [[maybe_unused]] idx_t input_count,
                                   Vector& states, idx_t count) {
    SDB_ASSERT(input_count == 0);
    AggregateExecutor::NullaryScatter<State, Op>(states, data, count);
  }

  template<typename State, typename Op>
  static void NullaryClusterUpdate(Vector[], AggregateInputData& data,
                                   [[maybe_unused]] idx_t input_count,
                                   const ClusteredAggr& clustered,
                                   idx_t count) {
    SDB_ASSERT(input_count == 0);
    AggregateExecutor::NullaryClustUpdate<State, Op>(data, clustered, count);
  }

  template<typename State, typename Input, typename Op>
  static void UnaryScatterUpdate(Vector inputs[], AggregateInputData& data,
                                 [[maybe_unused]] idx_t input_count,
                                 Vector& states, idx_t count) {
    SDB_ASSERT(input_count >= 1);
    AggregateExecutor::UnaryScatter<State, Input, Op>(inputs[0], states, data,
                                                      count);
  }

  template<typename State, typename Input, typename Op>
  static void UnaryClusterUpdate(Vector inputs[], AggregateInputData& data,
                                 [[maybe_unused]] idx_t input_count,
                                 const ClusteredAggr& clustered, idx_t count) {
    SDB_ASSERT(input_count >= 1);
    AggregateExecutor::ExecuteUnaryClustered<State, Input, Op>(
      inputs[0], data, clustered, count);
  }

  template<typename State, typename A, typename B, typename Op>
  static void BinaryScatterUpdate(Vector inputs[], AggregateInputData& data,
                                  [[maybe_unused]] idx_t input_count,
                                  Vector& states, idx_t count) {
    SDB_ASSERT(input_count >= 2);
    AggregateExecutor::BinaryScatter<State, A, B, Op>(data, inputs[0],
                                                      inputs[1], states, count);
  }

  template<typename State, typename Op>
  static void StateCombine(Vector& source, Vector& target,
                           AggregateInputData& data, idx_t count) {
    AggregateExecutor::Combine<State, Op>(source, target, data, count);
  }

  template<typename State, typename Result, typename Op>
  static void StateFinalize(Vector& states, AggregateFinalizeInputData& data,
                            Vector& result, idx_t count, idx_t offset) {
    AggregateExecutor::Finalize<State, Result, Op>(states, data, result, count,
                                                   offset);
  }

  template<typename State, typename Op>
  static void StateVoidFinalize(Vector& states,
                                AggregateFinalizeInputData& data,
                                Vector& result, idx_t count, idx_t offset) {
    AggregateExecutor::VoidFinalize<State, Op>(states, data, result, count,
                                               offset);
  }

  template<typename State, typename Op>
  static void StateDestroy(Vector& states, AggregateInputData& data,
                           idx_t count) {
    AggregateExecutor::Destroy<State, Op>(states, data, count);
  }
};

class BoundAggregateFunction : public BaseAggregateFunction,
                               public BoundSimpleFunction {
 public:
  explicit BoundAggregateFunction(const AggregateFunction& function);
  explicit BoundAggregateFunction(
    std::shared_ptr<const AggregateFunction> function)
    : BaseAggregateFunction{*function},
      BoundSimpleFunction{*function},
      _definition{std::move(function)} {}

  bool operator==(const BoundAggregateFunction& other) const;

  void ReplaceImplementation(const AggregateFunction& function);
  void ReplaceImplementation(const BoundAggregateFunction& function);

  const std::shared_ptr<const AggregateFunction>& GetDefinition()
    const noexcept {
    return _definition;
  }

  AggregateStateLayout GetStateType(
    optional_ptr<FunctionData> bind_data) const {
    SDB_ASSERT(get_state_type);
    AggregateLayoutInput input(*this, bind_data);
    return get_state_type(input);
  }
  idx_t GetStateSize(optional_ptr<const FunctionData> bind_data) const {
    SDB_ASSERT(state_size);
    AggregateStateInput input(*this, bind_data);
    return state_size(input);
  }

 private:
  std::shared_ptr<const AggregateFunction> _definition;
};

std::vector<LogicalType> ArgumentsWithoutBindKeys(
  const BoundAggregateFunction& function);

template<typename State>
void AggregateFunction::WireStructStateType(AggregateFunction& result) {
  if constexpr (HasStructStateType<State>) {
    using Source = State::STATE_TYPE;
    result.SetStructStateExport([](AggregateLayoutInput& input) {
      const auto& bound = input.function;
      AggregateStateLayout layout;
      layout.type = bound.GetReturnType().IsAggregateState()
                      ? bound.GetReturnType()
                      : BuildStateLogical<Source, State>(bound);
      layout.total_state_size = AlignValue<idx_t>(sizeof(State));
      layout.field = BuildStateField<Source>();
      AggregateStateField::PopulateListFunctions(layout.type, layout.field);
      return layout;
    });
  } else if constexpr (HasPrimitiveLogicalType<State>) {
    result.SetStructStateExport([](AggregateLayoutInput&) {
      return AggregateStateLayout(PrimitiveToLogicalType<State>(),
                                  AlignValue<idx_t>(sizeof(State)));
    });
  }
}

template<typename Source, typename State>
LogicalType AggregateFunction::BuildStateLogical(
  const BoundAggregateFunction& bound_function) {
  StateLayoutTypeInfo info{bound_function.GetReturnType(),
                           bound_function.GetArguments()};
  if constexpr (IsStateListType<Source>) {
    using Element = Source::SOURCE_TYPE;
    if constexpr (IsStateTypeSource<Element>) {
      return ResolveStateSourceType<Element>(info);
    } else {
      return LogicalType::LIST(FieldToLogicalType<Element>(info));
    }
  } else if constexpr (IsOptionalStateType<Source>) {
    using Inner = Source::value_type;
    if constexpr (IsStructStateType<Inner>) {
      return Inner::GetLogicalType(State::STATE_NAMES, info);
    } else {
      return FieldToLogicalType<Inner>(info);
    }
  } else {
    return Source::GetLogicalType(State::STATE_NAMES, info);
  }
}

}  // namespace duckdb
