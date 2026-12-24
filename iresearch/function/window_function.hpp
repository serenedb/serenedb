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

#include <bit>
#include <cstdint>
#include <memory>
#include <utility>
#include <vector>

#include "iresearch/execution/physical_operator_states.hpp"
#include "iresearch/function/function.hpp"
#include "iresearch/parser/result_modifier.hpp"

namespace duckdb {

class BoundWindowExpression;
class BoundWindowFunction;
class Deserializer;
class GlobalSinkState;
class LocalSinkState;
class Serializer;
class WindowCollection;
class WindowExecutor;
struct WindowSharedExpressions;

class WindowExecutorStreamingState : public LocalSourceState {
 public:
  int64_t offset = 0;
};

enum WindowBounds : uint8_t {
  PARTITION_BEGIN,
  PARTITION_END,
  PEER_BEGIN,
  PEER_END,
  VALID_BEGIN,
  VALID_END,
  FRAME_BEGIN,
  FRAME_END,
};

class WindowBoundsSet {
 public:
  void insert(WindowBounds bound) noexcept { _members |= 1U << bound; }
  idx_t count(WindowBounds bound) const noexcept {
    return (_members >> bound) & 1;
  }
  idx_t size() const noexcept {
    return static_cast<idx_t>(std::popcount(_members));
  }

 private:
  uint32_t _members = 0;
};

class BindWindowFunctionInput : public BindFunctionInput {
 public:
  BindWindowFunctionInput(ClientContext& context,
                          BoundWindowFunction& bound_function,
                          std::vector<std::unique_ptr<Expression>>& arguments,
                          const std::vector<LogicalType>& order_types,
                          const std::vector<LogicalType>& argument_order_types);

  BoundWindowFunction& GetBoundFunction() const noexcept {
    return _bound_function;
  }
  const std::vector<LogicalType>& GetOrderTypes() const noexcept {
    return _order_types;
  }
  const std::vector<LogicalType>& GetArgumentOrderTypes() const noexcept {
    return _argument_order_types;
  }

 private:
  BoundWindowFunction& _bound_function;
  const std::vector<LogicalType>& _order_types;
  const std::vector<LogicalType>& _argument_order_types;
};

using window_bind_function_t =
  std::unique_ptr<FunctionData> (*)(BindWindowFunctionInput& input);
using window_bounds_function_t = void (*)(WindowBoundsSet& bounds,
                                          const BoundWindowExpression& wexpr);
using window_sharing_function_t = void (*)(WindowExecutor& executor,
                                           WindowSharedExpressions& sharing);
using window_global_function_t = std::unique_ptr<GlobalSinkState> (*)(
  ClientContext& client, const WindowExecutor& executor,
  const idx_t payload_count, const ValidityMask& partition_mask,
  const ValidityMask& order_mask);
using window_local_function_t = std::unique_ptr<LocalSinkState> (*)(
  ExecutionContext& context, const GlobalSinkState& gstate);
using window_sink_function_t = void (*)(ExecutionContext& context,
                                        DataChunk& sink_chunk,
                                        DataChunk& coll_chunk, idx_t input_idx,
                                        OperatorSinkInput& sink);
using window_finalize_function_t =
  void (*)(ExecutionContext& context, optional_ptr<WindowCollection> collection,
           OperatorSinkInput& sink);
using window_evaluate_function_t =
  void (*)(ExecutionContext& context, DataChunk& eval_chunk, DataChunk& bounds,
           Vector& result, idx_t row_idx, OperatorSinkInput& sink);
using window_canstream_function_t = bool (*)(ClientContext& client,
                                             const BoundWindowExpression& wexpr,
                                             idx_t max_delta);
using window_streaming_state_function_t =
  std::unique_ptr<WindowExecutorStreamingState> (*)(
    ClientContext& client, DataChunk& input,
    const BoundWindowExpression& wexpr);
using window_stream_function_t = void (*)(ExecutionContext& context,
                                          DataChunk& input, DataChunk& delayed,
                                          idx_t delayed_capacity,
                                          Vector& result,
                                          WindowExecutorStreamingState& lstate);
using window_serialize_t = void (*)(Serializer& serializer,
                                    const optional_ptr<FunctionData> bind_data,
                                    const BoundWindowFunction& function);
using window_deserialize_t = std::unique_ptr<FunctionData> (*)(
  Deserializer& deserializer, BoundWindowFunction& function);

class WindowFunctionCallbacks {
 public:
  bool HasBindCallback() const noexcept { return bind; }
  window_bind_function_t GetBindCallback() const noexcept { return bind; }
  void SetBindCallback(window_bind_function_t callback) noexcept {
    bind = callback;
  }

  bool HasBoundsCallback() const noexcept { return bounds; }
  window_bounds_function_t GetBoundsCallback() const noexcept { return bounds; }
  void SetBoundsCallback(window_bounds_function_t callback) noexcept {
    bounds = callback;
  }

  bool HasSharingCallback() const noexcept { return sharing; }
  window_sharing_function_t GetSharingCallback() const noexcept {
    return sharing;
  }
  void SetSharingCallback(window_sharing_function_t callback) noexcept {
    sharing = callback;
  }

  bool HasGlobalCallback() const noexcept { return global; }
  window_global_function_t GetGlobalCallback() const noexcept { return global; }
  void SetGlobalCallback(window_global_function_t callback) noexcept {
    global = callback;
  }

  bool HasLocalCallback() const noexcept { return local; }
  window_local_function_t GetLocalCallback() const noexcept { return local; }
  void SetLocalCallback(window_local_function_t callback) noexcept {
    local = callback;
  }

  bool HasSinkCallback() const noexcept { return sink; }
  window_sink_function_t GetSinkCallback() const noexcept { return sink; }
  void SetSinkCallback(window_sink_function_t callback) noexcept {
    sink = callback;
  }

  bool HasFinalizeCallback() const noexcept { return finalize; }
  window_finalize_function_t GetFinalizeCallback() const noexcept {
    return finalize;
  }
  void SetFinalizeCallback(window_finalize_function_t callback) noexcept {
    finalize = callback;
  }

  bool HasEvaluateCallback() const noexcept { return evaluate; }
  window_evaluate_function_t GetEvaluateCallback() const noexcept {
    return evaluate;
  }
  void SetEvaluateCallback(window_evaluate_function_t callback) noexcept {
    evaluate = callback;
  }

  bool HasCanStreamCallback() const noexcept { return can_stream; }
  window_canstream_function_t GetCanStreamCallback() const noexcept {
    return can_stream;
  }
  void SetCanStreamCallback(window_canstream_function_t callback) noexcept {
    can_stream = callback;
  }

  bool HasStreamingStateCallback() const noexcept { return streaming_state; }
  window_streaming_state_function_t GetStreamingStateCallback() const noexcept {
    return streaming_state;
  }
  void SetStreamingStateCallback(
    window_streaming_state_function_t callback) noexcept {
    streaming_state = callback;
  }

  bool HasStreamingDataCallback() const noexcept { return stream; }
  window_stream_function_t GetStreamingDataCallback() const noexcept {
    return stream;
  }
  void SetStreamingDataCallback(window_stream_function_t callback) noexcept {
    stream = callback;
  }

  bool HasSerializationCallbacks() const noexcept {
    return serialize && deserialize;
  }
  window_serialize_t GetSerializeCallback() const noexcept { return serialize; }
  void SetSerializeCallback(window_serialize_t callback) noexcept {
    serialize = callback;
  }
  window_deserialize_t GetDeserializeCallback() const noexcept {
    return deserialize;
  }
  void SetDeserializeCallback(window_deserialize_t callback) noexcept {
    deserialize = callback;
  }

  window_bind_function_t bind = nullptr;
  window_bounds_function_t bounds = nullptr;
  window_sharing_function_t sharing = nullptr;
  window_global_function_t global = nullptr;
  window_local_function_t local = nullptr;
  window_sink_function_t sink = nullptr;
  window_finalize_function_t finalize = nullptr;
  window_evaluate_function_t evaluate = nullptr;
  window_canstream_function_t can_stream = nullptr;
  window_streaming_state_function_t streaming_state = nullptr;
  window_stream_function_t stream = nullptr;
  window_serialize_t serialize = nullptr;
  window_deserialize_t deserialize = nullptr;
};

struct WindowFunctionProperties : FunctionProperties {
  bool can_distinct = false;
  bool can_filter = false;
  bool can_order_by = true;
  bool can_exclude = false;
  bool can_ignore_nulls = true;
};

class BaseWindowFunction : public WithProperties<WindowFunctionProperties>,
                           public WindowFunctionCallbacks {
 public:
  bool CanDistinct() const noexcept { return properties.can_distinct; }
  bool CanFilter() const noexcept { return properties.can_filter; }
  bool CanOrderBy() const noexcept { return properties.can_order_by; }
  bool CanExclude() const noexcept { return properties.can_exclude; }
  bool CanIgnoreNulls() const noexcept { return properties.can_ignore_nulls; }

  void SetCanDistinct(bool value) noexcept { properties.can_distinct = value; }
  void SetCanFilter(bool value) noexcept { properties.can_filter = value; }
  void SetCanOrderBy(bool value) noexcept { properties.can_order_by = value; }
  void SetCanExclude(bool value) noexcept { properties.can_exclude = value; }
  void SetCanIgnoreNulls(bool value) noexcept {
    properties.can_ignore_nulls = value;
  }
};

class WindowFunction : public BaseWindowFunction, public SimpleFunction {
 public:
  WindowFunction(Identifier name, std::vector<LogicalType> arguments,
                 LogicalType return_type, ExpressionType window_enum,
                 window_bind_function_t bind = nullptr,
                 window_bounds_function_t bounds = nullptr,
                 window_sharing_function_t sharing = nullptr,
                 window_global_function_t global = nullptr,
                 window_local_function_t local = nullptr,
                 window_sink_function_t sink = nullptr,
                 window_finalize_function_t finalize = nullptr,
                 window_evaluate_function_t evaluate = nullptr);
  WindowFunction(std::vector<LogicalType> arguments, LogicalType return_type,
                 ExpressionType window_enum,
                 window_bind_function_t bind = nullptr,
                 window_bounds_function_t bounds = nullptr,
                 window_sharing_function_t sharing = nullptr,
                 window_global_function_t global = nullptr,
                 window_local_function_t local = nullptr,
                 window_sink_function_t sink = nullptr,
                 window_finalize_function_t finalize = nullptr,
                 window_evaluate_function_t evaluate = nullptr);

  std::unique_ptr<BoundWindowExpression> Bind(
    ClientContext& context,
    std::vector<std::unique_ptr<Expression>> arguments = {}) const;

  const ExpressionType window_enum;
};

class BoundWindowFunction : public BaseWindowFunction,
                            public BoundSimpleFunction {
 public:
  explicit BoundWindowFunction(const WindowFunction& function);
  explicit BoundWindowFunction(std::shared_ptr<const WindowFunction> function);

  bool operator==(const BoundWindowFunction& other) const;

  const std::shared_ptr<const WindowFunction>& GetDefinition() const noexcept {
    return _definition;
  }

  void GetBounds(WindowBoundsSet& set,
                 const BoundWindowExpression& wexpr) const {
    SDB_ASSERT(bounds);
    bounds(set, wexpr);
  }
  void GetSharing(WindowExecutor& executor,
                  WindowSharedExpressions& shared) const {
    SDB_ASSERT(sharing);
    sharing(executor, shared);
  }
  std::unique_ptr<GlobalSinkState> GetGlobalState(
    ClientContext& client, const WindowExecutor& executor, idx_t payload_count,
    const ValidityMask& partition_mask, const ValidityMask& order_mask) const;
  std::unique_ptr<LocalSinkState> GetLocalState(
    ExecutionContext& context, const GlobalSinkState& gstate) const;
  void Sink(ExecutionContext& context, DataChunk& sink_chunk,
            DataChunk& coll_chunk, idx_t input_idx,
            OperatorSinkInput& input) const {
    SDB_ASSERT(sink);
    sink(context, sink_chunk, coll_chunk, input_idx, input);
  }
  void Finalize(ExecutionContext& context,
                optional_ptr<WindowCollection> collection,
                OperatorSinkInput& input) const {
    SDB_ASSERT(finalize);
    finalize(context, collection, input);
  }
  void Evaluate(ExecutionContext& context, DataChunk& eval_chunk,
                DataChunk& frame, Vector& result, idx_t row_idx,
                OperatorSinkInput& input) const {
    SDB_ASSERT(evaluate);
    evaluate(context, eval_chunk, frame, result, row_idx, input);
  }
  bool CanStream(ClientContext& client, const BoundWindowExpression& wexpr,
                 idx_t max_delta) const {
    SDB_ASSERT(can_stream);
    return can_stream(client, wexpr, max_delta);
  }
  std::unique_ptr<WindowExecutorStreamingState> GetStreamingState(
    ClientContext& client, DataChunk& input,
    const BoundWindowExpression& wexpr) const {
    SDB_ASSERT(streaming_state);
    return streaming_state(client, input, wexpr);
  }
  void GetStreamingData(ExecutionContext& context, DataChunk& input,
                        DataChunk& delayed, idx_t delayed_capacity,
                        Vector& result,
                        WindowExecutorStreamingState& state) const {
    SDB_ASSERT(stream);
    stream(context, input, delayed, delayed_capacity, result, state);
  }

  const ExpressionType window_enum;

 private:
  std::shared_ptr<const WindowFunction> _definition;
};

}  // namespace duckdb
