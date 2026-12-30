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

#include <absl/container/btree_map.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <iterator>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <type_traits>

#include "iresearch/types/operator/add.hpp"
#include "iresearch/types/operator/subtract.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/math/lower_bound.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/binder.hpp"
#include "server/function/scalar/operator/interpolate.hpp"
#include "server/function/window/aggregator/aggregator.hpp"
#include "server/function/window/collection.hpp"
#include "server/function/window/executor.hpp"
#include "server/function/window/functions.hpp"
#include "server/function/window/order_index.hpp"
#include "server/function/window/shared_expressions.hpp"
#include "server/planner/expression/window.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// WindowValueGlobalState
//===--------------------------------------------------------------------===//
class WindowValueGlobalState : public WindowExecutorGlobalState {
 public:
  WindowValueGlobalState(
    ClientContext& client, const WindowExecutor& executor,
    const idx_t payload_count, const ValidityMask& partition_mask,
    const ValidityMask& order_mask,
    const WindowOrderIndex::Use use = WindowOrderIndex::Use::SELECT_ROWS)
    : WindowExecutorGlobalState(client, executor, payload_count, partition_mask,
                                order_mask),
      value_idx(executor.child_idx[0]) {
    if (!executor.arg_order_idx.empty()) {
      arg_order = std::make_unique<WindowOrderIndex>(
        client, executor.wexpr.ArgOrders(), executor.arg_order_idx,
        payload_count, use, executor.wexpr.IgnoreNulls());
    }
  }

  //! The index of the value collection
  const column_t value_idx;

  //! The rows in the order of the ORDER BY arguments
  std::unique_ptr<WindowOrderIndex> arg_order;
};

//===--------------------------------------------------------------------===//
// WindowValueLocalState
//===--------------------------------------------------------------------===//

//! A class representing the state of the first_value, last_value and nth_value
//! functions
class WindowValueLocalState : public WindowExecutorLocalState {
 public:
  WindowValueLocalState(ExecutionContext& context,
                        const WindowValueGlobalState& gvstate)
    : WindowExecutorLocalState(context, gvstate),
      gvstate(gvstate),
      ignore_nulls(&all_valid) {
    WindowAggregatorLocalState::InitSubFrames(
      frames, gvstate.executor.wexpr.WindowExclude());

    if (gvstate.arg_order) {
      local_order.emplace(context, *gvstate.arg_order);
    }
  }

  //! Accumulate the secondary sort values
  static void Sinker(ExecutionContext& context, DataChunk& sink_chunk,
                     DataChunk& coll_chunk, idx_t input_idx,
                     OperatorSinkInput& sink);
  //! Finish the sinking and prepare to scan
  static void Finalizer(ExecutionContext& context, CollectionPtr collection,
                        OperatorSinkInput& sink);

  //! The corresponding global value state
  const WindowValueGlobalState& gvstate;
  //! The optional sorting state for secondary sorts
  std::optional<WindowOrderIndex::Local> local_order;
  //! The frame boundaries, used for EXCLUDE
  SubFrames frames;

  //! The state used for reading the collection
  std::unique_ptr<WindowCursor> cursor;
  std::array<idx_t, STANDARD_VECTOR_SIZE> rows;

  // IGNORE NULLS
  ValidityMask all_valid;
  optional_ptr<ValidityMask> ignore_nulls;
};

void WindowValueLocalState::Sinker(ExecutionContext& context,
                                   DataChunk& sink_chunk, DataChunk& coll_chunk,
                                   idx_t input_idx, OperatorSinkInput& sink) {
  auto& local_order =
    downCast<WindowValueLocalState>(sink.local_state).local_order;
  if (local_order) {
    const auto& gvstate = downCast<WindowValueGlobalState>(sink.global_state);
    local_order->SinkValues(context, sink_chunk,
                            coll_chunk.data[gvstate.value_idx], input_idx,
                            sink.interrupt_state);
  }
}

void WindowValueLocalState::Finalizer(ExecutionContext& context,
                                      CollectionPtr collection,
                                      OperatorSinkInput& sink) {
  auto& gvstate = downCast<WindowValueGlobalState>(sink.global_state);
  auto& executor = gvstate.executor;
  const auto& value_idx = gvstate.value_idx;

  auto& lvstate = downCast<WindowValueLocalState>(sink.local_state);
  if (value_idx != DConstants::INVALID_INDEX && executor.wexpr.IgnoreNulls()) {
    lvstate.ignore_nulls = &collection->validities[value_idx];
  }

  if (gvstate.arg_order) {
    gvstate.arg_order->Build(context, sink.interrupt_state);
  }

  // Prepare to scan
  if (!lvstate.cursor && gvstate.value_idx != DConstants::INVALID_INDEX) {
    lvstate.cursor =
      std::make_unique<WindowCursor>(*collection, gvstate.value_idx);
  }
}

//===--------------------------------------------------------------------===//
// WindowValueStreamingState
//===--------------------------------------------------------------------===//
class WindowValueStreamingState : public WindowExecutorStreamingState {
 public:
  static Value GetFirstValue(ClientContext& client, DataChunk& input,
                             const BoundWindowExpression& wexpr) {
    // Just execute the expression once
    ExpressionExecutor executor(client);
    executor.AddExpression(*wexpr.GetChildren()[0]);
    DataChunk result;
    result.Initialize(client, {wexpr.GetChildren()[0]->GetReturnType()});
    executor.Execute(input, result);

    return result.GetValue(0, 0);
  }

  WindowValueStreamingState(ClientContext& client, DataChunk& input,
                            const BoundWindowExpression& wexpr)
    : wexpr(wexpr),
      vec(GetFirstValue(client, input, wexpr), count_t(STANDARD_VECTOR_SIZE)),
      sel(STANDARD_VECTOR_SIZE),
      eval(client) {
    eval.AddExpression(*wexpr.GetChildren()[0]);
    arg_chunk.Initialize(client, {wexpr.GetChildren()[0]->GetReturnType()});
  }

  Vector& EvalArg(DataChunk& input) {
    arg_chunk.Reset();
    eval.Execute(input, arg_chunk);
    return arg_chunk.data[0];
  }

  const BoundWindowExpression& wexpr;
  //! A constant vector holding the repeated value
  Vector vec;
  //! A reusable selection vector
  SelectionVector sel;
  //! An executor for computing the argument
  ExpressionExecutor eval;
  //! A reusable argument chunk
  DataChunk arg_chunk;
};

//===--------------------------------------------------------------------===//
// WindowValueExecutor
//===--------------------------------------------------------------------===//
struct WindowValueExecutor {
  //! Blocking APIs
  static std::unique_ptr<FunctionData> Bind(BindWindowFunctionInput& input);
  static void GetBounds(WindowBoundsSet& required,
                        const BoundWindowExpression& wexpr);
  static void GetSharing(WindowExecutor& executor,
                         WindowSharedExpressions& shared);

  static std::unique_ptr<GlobalSinkState> GetGlobal(
    ClientContext& client, const WindowExecutor& executor,
    const idx_t payload_count, const ValidityMask& partition_mask,
    const ValidityMask& order_mask);
  static std::unique_ptr<LocalSinkState> GetLocal(
    ExecutionContext& context, const GlobalSinkState& gstate);

  //! Streaming APIs
  static bool ArgumentIsStreamable(const BoundWindowExpression& wexpr) {
    return !wexpr.IsVolatile();
  }
  static std::unique_ptr<WindowExecutorStreamingState> GetStreamingState(
    ClientContext& client, DataChunk& input,
    const BoundWindowExpression& wexpr) {
    return std::make_unique<WindowValueStreamingState>(client, input, wexpr);
  }
};

std::unique_ptr<FunctionData> WindowValueExecutor::Bind(
  BindWindowFunctionInput& input) {
  auto& function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();

  function.SetReturnType(arguments[0]->GetReturnType());

  return nullptr;
}

void WindowValueExecutor::GetBounds(WindowBoundsSet& required,
                                    const BoundWindowExpression& wexpr) {
  required.insert(FRAME_BEGIN);
  required.insert(FRAME_END);
}

void WindowValueExecutor::GetSharing(WindowExecutor& executor,
                                     WindowSharedExpressions& shared) {
  // The children have to be handled separately because only the first one is
  // global
  const auto& wexpr = executor.wexpr;
  D_ASSERT(!wexpr.GetChildren().empty());

  auto& child_idx = executor.child_idx;
  child_idx.emplace_back(
    shared.RegisterCollection(wexpr.GetChildren()[0], wexpr.IgnoreNulls()));

  if (wexpr.GetChildren().size() > 1) {
    child_idx.emplace_back(shared.RegisterEvaluate(wexpr.GetChildren()[1]));
  }
  if (wexpr.GetChildren().size() > 2) {
    child_idx.emplace_back(shared.RegisterEvaluate(wexpr.GetChildren()[2]));
  }
  auto& arg_order_idx = executor.arg_order_idx;
  for (const auto& order : wexpr.ArgOrders()) {
    arg_order_idx.emplace_back(shared.RegisterSink(order.expression));
  }
}

std::unique_ptr<GlobalSinkState> WindowValueExecutor::GetGlobal(
  ClientContext& client, const WindowExecutor& executor,
  const idx_t payload_count, const ValidityMask& partition_mask,
  const ValidityMask& order_mask) {
  return std::make_unique<WindowValueGlobalState>(
    client, executor, payload_count, partition_mask, order_mask);
}

std::unique_ptr<LocalSinkState> WindowValueExecutor::GetLocal(
  ExecutionContext& context, const GlobalSinkState& gstate) {
  const auto& gvstate = downCast<WindowValueGlobalState>(gstate);
  return std::make_unique<WindowValueLocalState>(context, gvstate);
}

//===--------------------------------------------------------------------===//
// WindowLeadLagGlobalState
//===--------------------------------------------------------------------===//
// The functions LEAD and LAG can be extended to a windowed version with
// two independent ORDER BY clauses just like first_value and other value
// functions.
// To evaluate a windowed LEAD/LAG, one has to (1) compute the ROW_NUMBER
// of the own row, (2) adjust the row number by adding or subtracting an
// offset, (3) find the row at that offset, and (4) evaluate the expression
// provided to LEAD/LAG on this row. One can use the algorithm from Section
// 4.4 to determine the row number of the own row (step 1) and the
// algorithm from Section 4.5 to find the row with the adjusted position
// (step 3). Both algorithms are in O(𝑛 log𝑛), so the overall algorithm
// for LEAD/LAG is also O(𝑛 log𝑛).
//
// 4.4 and 4.5: WindowOrderIndex

class WindowLeadLagGlobalState : public WindowValueGlobalState {
 public:
  WindowLeadLagGlobalState(ClientContext& client,
                           const WindowExecutor& executor,
                           const idx_t payload_count,
                           const ValidityMask& partition_mask,
                           const ValidityMask& order_mask)
    : WindowValueGlobalState(client, executor, payload_count, partition_mask,
                             order_mask,
                             WindowOrderIndex::Use::RANK_AND_SELECT_ROWS) {
    if (arg_order) {
      use_framing = true;

      // If the argument order is prefix of the partition ordering,
      // then we can just use the partition ordering.
      auto& wexpr = executor.wexpr;
      auto& arg_orders = executor.wexpr.ArgOrders();
      const auto optimize = Settings::Get<EnableOptimizerSetting>(client);
      if (optimize && BoundWindowExpression::GetSharedOrders(
                        wexpr.OrderBy(), arg_orders) == arg_orders.size()) {
        arg_order.reset();
      }
    }
  }

  //! Flag that we are using framing, even if we don't need the index
  bool use_framing = false;
};

//===--------------------------------------------------------------------===//
// WindowLeadLagLocalState
//===--------------------------------------------------------------------===//
class WindowLeadLagLocalState : public WindowValueLocalState {
 public:
  WindowLeadLagLocalState(ExecutionContext& context,
                          const WindowLeadLagGlobalState& gstate)
    : WindowValueLocalState(context, gstate) {}

  static void GetBounds(WindowBoundsSet& required,
                        const BoundWindowExpression& wexpr) {
    if (wexpr.ArgOrders().empty()) {
      required.insert(PARTITION_BEGIN);
      required.insert(PARTITION_END);
    } else {
      // Secondary orders need to know where the frame is
      required.insert(FRAME_BEGIN);
      required.insert(FRAME_END);
    }
  }
};

//===--------------------------------------------------------------------===//
// WindowLeadLagStreamingState
//===--------------------------------------------------------------------===//
class WindowLeadLagStreamingState : public WindowExecutorStreamingState {
 public:
  static bool ComputeOffset(ClientContext& client,
                            const BoundWindowExpression& wexpr,
                            int64_t& offset) {
    offset = 1;
    if (wexpr.GetChildren().size() > 1) {
      auto& offset_expr = wexpr.GetChildren()[1];
      if (offset_expr->HasParameter() || !offset_expr->IsFoldable()) {
        return false;
      }
      Value offset_value;
      if (!ExpressionExecutor::TryEvaluateFoldable(client, *offset_expr,
                                                   offset_value) ||
          offset_value.IsNull()) {
        return false;
      }
      auto bigint_value = offset_value.DefaultTryCastAs(LogicalType::BIGINT);
      if (!bigint_value) {
        return false;
      }
      offset = bigint_value->GetValue<int64_t>();
      if (offset == std::numeric_limits<int64_t>::min()) {
        return false;
      }
    }

    // We can only support LEAD and LAG values within one standard vector
    if (wexpr.GetExpressionType() == ExpressionType::WINDOW_LEAD) {
      offset = -offset;
    }
    return true;
  }

  static bool ComputeDefault(ClientContext& client,
                             const BoundWindowExpression& wexpr,
                             Value& result) {
    if (wexpr.GetChildren().size() < 3) {
      result = Value(wexpr.GetReturnType());
      return true;
    }

    auto& default_expr = wexpr.GetChildren()[2];
    if (default_expr &&
        (default_expr->HasParameter() || !default_expr->IsFoldable())) {
      return false;
    }
    Value dflt_value;
    if (!ExpressionExecutor::TryEvaluateFoldable(client, *default_expr,
                                                 dflt_value)) {
      return false;
    }
    auto cast_value = dflt_value.DefaultTryCastAs(wexpr.GetReturnType());
    if (!cast_value) {
      return false;
    }
    result = std::move(*cast_value);
    return true;
  }

  WindowLeadLagStreamingState(ClientContext& context,
                              const BoundWindowExpression& wexpr)
    : wexpr(wexpr),
      executor(context, *wexpr.GetChildren()[0]),
      prev(wexpr.GetReturnType()),
      temp(wexpr.GetReturnType()),
      sel(STANDARD_VECTOR_SIZE) {
    ComputeOffset(context, wexpr, offset);
    ComputeDefault(context, wexpr, dflt);

    buffered = idx_t(std::abs(offset));
    prev.Reference(dflt, count_t(buffered));
    prev.Flatten();
    temp.Initialize(VectorDataInitialization::UNINITIALIZED, buffered);
  }

  void Execute(ExecutionContext& context, DataChunk& input, DataChunk& delayed,
               Vector& result) {
    if (!curr_chunk.ColumnCount()) {
      curr_chunk.Initialize(context.client, {result.GetType()});
    }

    if (offset >= 0) {
      ExecuteLag(context, input, result);
    } else {
      ExecuteLead(context, input, delayed, result);
    }
  }

  void ExecuteLag(ExecutionContext& context, DataChunk& input, Vector& result) {
    D_ASSERT(offset >= 0);
    const auto& curr = curr_chunk.data[0];
    curr_chunk.Reset();
    executor.Execute(input, curr_chunk);
    const idx_t count = input.size();
    // Copy prev[0, buffered] => result[0, buffered]
    idx_t source_count = std::min<idx_t>(buffered, count);
    VectorOperations::Copy(prev, result, source_count, 0, 0);
    // Special case when we have buffered enough values for the output
    if (count < buffered) {
      // Shift down incomplete buffers
      // Copy prev[count, buffered] => temp[0, buffered-count]
      source_count = buffered - count;
      FlatVector::ValidityMutable(temp).Reset();
      VectorOperations::Copy(prev, temp, buffered, count, 0);

      // Copy temp[0, buffered-count] => prev[0, buffered-count]
      FlatVector::ValidityMutable(prev).Reset();
      VectorOperations::Copy(temp, prev, source_count, 0, 0);
      // Copy curr[0, count] => prev[buffered-count, buffered]
      VectorOperations::Copy(curr, prev, count, 0, source_count);
    } else {
      // Copy input values beyond what we have buffered
      source_count = count - buffered;
      // Copy curr[0, count-buffered] => result[buffered, count]
      VectorOperations::Copy(curr, result, source_count, 0, buffered);
      // Copy curr[count-buffered, count] => prev[0, buffered]
      FlatVector::ValidityMutable(prev).Reset();
      VectorOperations::Copy(curr, prev, count, source_count, 0);
    }
  }

  void ExecuteLead(ExecutionContext& context, DataChunk& input,
                   DataChunk& delayed, Vector& result) {
    // We treat input || delayed as a logical unified buffer
    D_ASSERT(offset < 0);
    // Input has been set up with the number of rows we CAN produce.
    const idx_t count = input.size();
    const auto& curr = curr_chunk.data[0];
    // Copy unified[buffered:count] => result[pos:]
    idx_t pos = 0;
    idx_t unified_offset = buffered;
    if (unified_offset < count) {
      curr_chunk.Reset();
      executor.Execute(input, curr_chunk);
      VectorOperations::Copy(curr, result, count, unified_offset, pos);
      pos += count - unified_offset;
      unified_offset = count;
    }
    // Copy unified[unified_offset:] => result[pos:]
    idx_t unified_count = count + delayed.size();
    if (unified_offset < unified_count) {
      const idx_t delayed_offset = unified_offset - count;
      const idx_t delayed_end =
        std::min<idx_t>(delayed.size(), delayed_offset + (count - pos));
      if (!needed.ColumnCount()) {
        needed.InitializeEmpty(delayed.GetTypes());
      }
      needed.Slice(delayed, delayed_offset, delayed_end);
      curr_chunk.Reset();
      executor.Execute(needed, curr_chunk);
      VectorOperations::Copy(curr, result, needed.size(), 0, pos);
      pos += needed.size();
    }
    // Copy default[:count-pos] => result[pos:]
    if (pos < count) {
      const idx_t defaulted = count - pos;
      VectorOperations::Copy(prev, result, defaulted, 0, pos);
    }
  }

  //! The aggregate expression
  const BoundWindowExpression& wexpr;
  //! Cache the executor to cut down on memory allocation
  ExpressionExecutor executor;
  //! The number of rows we have buffered
  idx_t buffered;
  //! The constant default value
  Value dflt;
  //! The current set of values
  DataChunk curr_chunk;
  DataChunk needed;
  //! The previous set of values
  Vector prev;
  //! The copy buffer
  Vector temp;
  //! A temporary selection vector
  SelectionVector sel;
};

//===--------------------------------------------------------------------===//
// WindowLeadLagExecutor
//===--------------------------------------------------------------------===//
struct WindowLeadLagExecutor : public WindowValueExecutor {
 public:
  //! Blocking APIs
  static std::unique_ptr<FunctionData> Bind(BindWindowFunctionInput& input);

  static std::unique_ptr<GlobalSinkState> GetGlobal(
    ClientContext& client, const WindowExecutor& executor,
    const idx_t payload_count, const ValidityMask& partition_mask,
    const ValidityMask& order_mask);
  static std::unique_ptr<LocalSinkState> GetLocal(
    ExecutionContext& context, const GlobalSinkState& gstate);

  static void GetData(ExecutionContext& context, DataChunk& eval_chunk,
                      DataChunk& bounds, Vector& result, idx_t row_idx,
                      OperatorSinkInput& sink);

  //! Streaming APIs
  static bool CanStream(ClientContext& client,
                        const BoundWindowExpression& wexpr, idx_t max_delta) {
    // We can stream LEAD/LAG if the arguments are constant and the delta is
    // less than a block behind
    if (!wexpr.IgnoreNulls()) {
      Value dflt;
      if (!WindowLeadLagStreamingState::ComputeDefault(client, wexpr, dflt)) {
        return false;
      }
      int64_t offset;
      if (!WindowLeadLagStreamingState::ComputeOffset(client, wexpr, offset)) {
        return false;
      }
      if (offset < 0 && !ArgumentIsStreamable(wexpr)) {
        return false;
      }

      return UnsafeNumericCast<idx_t>(std::abs(offset)) < max_delta;
    }
    return false;
  }
  static std::unique_ptr<WindowExecutorStreamingState> GetStreamingState(
    ClientContext& client, DataChunk& input,
    const BoundWindowExpression& wexpr) {
    return std::make_unique<WindowLeadLagStreamingState>(client, wexpr);
  }
  static void StreamData(ExecutionContext& context, DataChunk& input,
                         DataChunk& delayed, Vector& result,
                         WindowExecutorStreamingState& state) {
    downCast<WindowLeadLagStreamingState>(state).Execute(context, input,
                                                         delayed, result);
  }
};

std::unique_ptr<FunctionData> WindowLeadLagExecutor::Bind(
  BindWindowFunctionInput& input) {
  auto& function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();

  if (arguments.size() > 2) {
    const auto& type = arguments[0]->GetReturnType();
    const auto& default_type = arguments[2]->GetReturnType();
    if (type.IsDomain() && type != default_type &&
        default_type.id() != LogicalTypeId::SQLNULL) {
      FunctionBinder::DropDomain(input.GetClientContext(), arguments[0]);
      function.GetArguments()[0] = arguments[0]->GetReturnType();
    }
  }
  WindowValueExecutor::Bind(input);

  if (arguments.size() > 2) {
    function.GetArguments()[2] = function.GetReturnType();
  }

  return nullptr;
}

static WindowFunction GetLeadLagFunction(const char* name,
                                         const ExpressionType& type) {
  const auto bind = WindowLeadLagExecutor::Bind;
  const auto bounds = WindowLeadLagLocalState::GetBounds;
  const auto sharing = WindowLeadLagExecutor::GetSharing;
  const auto global = WindowLeadLagExecutor::GetGlobal;
  const auto local = WindowLeadLagExecutor::GetLocal;
  const auto sink = WindowLeadLagLocalState::Sinker;
  const auto finalize = WindowLeadLagLocalState::Finalizer;
  const auto evaluate = WindowLeadLagExecutor::GetData;

  WindowFunction func(name, {}, LogicalType::ANY, type, bind, bounds, sharing,
                      global, local, sink, finalize, evaluate);
  auto& sig = func.GetSignature();

  // Type of the default value is not actually T, as it is force-cast to the
  // return type - not unified.
  sig.AddParameter("col", LogicalType::TEMPLATE("T"));
  sig.AddParameter("offset", LogicalType::BIGINT, Value::BIGINT(1));
  sig.AddParameter("default", LogicalTypeId::ANY,
                   Value(LogicalTypeId::SQLNULL));
  sig.SetReturnType(LogicalType::TEMPLATE("T"));

  func.SetCanStreamCallback(WindowLeadLagExecutor::CanStream);
  func.SetStreamingStateCallback(WindowLeadLagExecutor::GetStreamingState);
  func.SetStreamingDataCallback(WindowLeadLagExecutor::StreamData);

  return func;
}

WindowFunction LeadFun::GetFunction() {
  return GetLeadLagFunction(Name, ExpressionType::WINDOW_LEAD);
}

WindowFunction LeadFun::GetTypedFunction(const LogicalType& type, idx_t nargs) {
  auto func = GetLeadLagFunction(Name, ExpressionType::WINDOW_LEAD);
  func.GetSignature().GetParameter(0).SetType(type);
  if (nargs > 2) {
    func.GetSignature().GetParameter(2).SetType(type);
  }
  return func;
}

WindowFunction LagFun::GetFunction() {
  return GetLeadLagFunction(Name, ExpressionType::WINDOW_LAG);
}

std::unique_ptr<GlobalSinkState> WindowLeadLagExecutor::GetGlobal(
  ClientContext& client, const WindowExecutor& executor,
  const idx_t payload_count, const ValidityMask& partition_mask,
  const ValidityMask& order_mask) {
  return std::make_unique<WindowLeadLagGlobalState>(
    client, executor, payload_count, partition_mask, order_mask);
}

std::unique_ptr<LocalSinkState> WindowLeadLagExecutor::GetLocal(
  ExecutionContext& context, const GlobalSinkState& gstate) {
  const auto& glstate = downCast<WindowLeadLagGlobalState>(gstate);
  return std::make_unique<WindowLeadLagLocalState>(context, glstate);
}

void WindowLeadLagExecutor::GetData(ExecutionContext& context,
                                    DataChunk& eval_chunk, DataChunk& bounds,
                                    Vector& result, idx_t row_idx,
                                    OperatorSinkInput& sink) {
  auto& glstate = downCast<WindowLeadLagGlobalState>(sink.global_state);
  auto& llstate = downCast<WindowLeadLagLocalState>(sink.local_state);
  const auto count = bounds.size();
  auto& cursor = *llstate.cursor;
  auto& rows = llstate.rows;

  auto& wexpr = glstate.executor.wexpr;
  auto& child_idx = glstate.executor.child_idx;
  const bool has_offset = (child_idx.size() > 1);
  const bool has_default = (child_idx.size() > 2);

  const idx_t offset_idx =
    has_offset ? child_idx[1] : DConstants::INVALID_INDEX;
  const idx_t default_idx =
    has_default ? child_idx[2] : DConstants::INVALID_INDEX;

  WindowInputExpression leadlag_offset(eval_chunk, offset_idx);
  WindowInputExpression leadlag_default(eval_chunk, default_idx);

  auto frame_begin = FlatVector::GetData<const idx_t>(bounds.data[FRAME_BEGIN]);
  auto frame_end = FlatVector::GetData<const idx_t>(bounds.data[FRAME_END]);

  if (glstate.arg_order) {
    // TODO: Handle subframes
    const auto& arg_order = *glstate.arg_order;
    const bool is_lead =
      wexpr.GetExpressionType() == ExpressionType::WINDOW_LEAD;
    for (idx_t i = 0; i < count; ++i, ++row_idx) {
      rows[i] = DConstants::INVALID_INDEX;
      int64_t offset = 1;
      if (has_offset) {
        if (leadlag_offset.CellIsNull(i)) {
          FlatVector::SetNull(result, i, true);
          continue;
        }
        offset = leadlag_offset.GetCell<int64_t>(i);
        if (offset == 0) {
          rows[i] = row_idx;
          continue;
        }
      }

      if (!is_lead) {
        offset =
          SubtractOperatorOverflowCheck::Operation<int64_t, int64_t, int64_t>(
            0, offset);
      }
      const auto found = arg_order.SelectFrom(
        FrameBounds(frame_begin[i], frame_end[i]), row_idx, offset);
      if (found) {
        rows[i] = *found;
      } else if (has_default) {
        leadlag_default.CopyCell(result, i);
      } else {
        FlatVector::SetNull(result, i, true);
      }
    }
    cursor.CopyRows(0, rows.data(), count, result);
    return;
  }

  auto partition_begin =
    FlatVector::GetData<const idx_t>(bounds.data[PARTITION_BEGIN]);
  auto partition_end =
    FlatVector::GetData<const idx_t>(bounds.data[PARTITION_END]);

  // Only shift within the frame if we are using a shared ordering clause.
  if (glstate.use_framing) {
    partition_begin = frame_begin;
    partition_end = frame_end;
  }

  // We can't shift if we are ignoring NULLs (the rows may not be contiguous)
  // or if we are using framing (the frame may change on each row)
  auto& ignore_nulls = llstate.ignore_nulls;
  bool can_shift = ignore_nulls->CannotHaveNull() && !glstate.use_framing;
  if (has_offset) {
    can_shift = can_shift && wexpr.GetChildren()[1]->IsFoldable();
  }
  if (has_default) {
    can_shift = can_shift && wexpr.GetChildren()[2]->IsFoldable();
  }

  const auto row_end = row_idx + count;
  for (idx_t i = 0; i < count;) {
    rows[i] = DConstants::INVALID_INDEX;
    int64_t offset = 1;
    if (offset_idx != DConstants::INVALID_INDEX) {
      if (leadlag_offset.CellIsNull(i)) {
        FlatVector::SetNull(result, i, true);
        ++i;
        ++row_idx;
        continue;
      }
      offset = leadlag_offset.GetCell<int64_t>(i);
    }
    int64_t val_idx = (int64_t)row_idx;
    if (wexpr.GetExpressionType() == ExpressionType::WINDOW_LEAD) {
      val_idx = AddOperatorOverflowCheck::Operation<int64_t, int64_t, int64_t>(
        val_idx, offset);
    } else {
      val_idx =
        SubtractOperatorOverflowCheck::Operation<int64_t, int64_t, int64_t>(
          val_idx, offset);
    }

    idx_t delta = 0;
    if (val_idx < (int64_t)row_idx) {
      // Count backwards
      delta = idx_t(row_idx - idx_t(val_idx));
      const auto end =
        std::max(partition_begin[i], std::min(row_idx, partition_end[i]));
      val_idx = int64_t(WindowBoundariesState::FindPrevStart(
        *ignore_nulls, partition_begin[i], end, delta));
    } else if (val_idx > (int64_t)row_idx) {
      delta = idx_t(idx_t(val_idx) - row_idx);
      const auto begin =
        std::min(std::max(row_idx + 1, partition_begin[i]), partition_end[i]);
      val_idx = int64_t(WindowBoundariesState::FindNextStart(
        *ignore_nulls, begin, partition_end[i], delta));
    }
    // else offset is zero, so don't move.

    if (can_shift) {
      const auto target_limit = std::min(partition_end[i], row_end) - row_idx;
      if (!delta) {
        // Copy source[index:index+width] => result[i:]
        auto index = NumericCast<idx_t>(val_idx);
        const auto source_limit = partition_end[i] - index;
        auto width = std::min(source_limit, target_limit);
        // We may have to scan multiple blocks here, so loop until we have
        // copied everything
        const idx_t col_idx = 0;
        while (width) {
          const auto source_offset = cursor.Seek(index);
          const auto& source = cursor.chunk.data[col_idx];
          const auto copied =
            std::min<idx_t>(cursor.chunk.size() - source_offset, width);
          VectorOperations::Copy(source, result, source_offset + copied,
                                 source_offset, i);
          i += copied;
          row_idx += copied;
          index += copied;
          width -= copied;
        }
      } else if (has_default) {
        const auto width = std::min(delta, target_limit);
        leadlag_default.CopyCell(result, i, width);
        i += width;
        row_idx += width;
      } else {
        const auto width = std::min(delta, target_limit);
        FlatVector::SetNulls(result, i, i + width);
        i += width;
        row_idx += width;
      }
    } else {
      if (!delta) {
        rows[i] = NumericCast<idx_t>(val_idx);
      } else if (has_default) {
        leadlag_default.CopyCell(result, i);
      } else {
        FlatVector::SetNull(result, i, true);
      }
      ++i;
      ++row_idx;
    }
  }
  if (!can_shift) {
    cursor.CopyRows(0, rows.data(), count, result);
  }
}

//===--------------------------------------------------------------------===//
// WindowFirstValueExecutor
//===--------------------------------------------------------------------===//
struct WindowFirstValueExecutor : public WindowValueExecutor {
  //! Blocking APIs
  static void GetData(ExecutionContext& context, DataChunk& eval_chunk,
                      DataChunk& bounds, Vector& result, idx_t row_idx,
                      OperatorSinkInput& sink);

  //! Streaming APIs
  static bool CanStream(ClientContext& client,
                        const BoundWindowExpression& wexpr, idx_t max_delta) {
    if (!ArgumentIsStreamable(wexpr)) {
      return false;
    }
    if (wexpr.IgnoreNulls()) {
      // We can stream first values ignoring NULLs if they are "running totals"
      return wexpr.WindowStart() == WindowBoundary::UNBOUNDED_PRECEDING &&
             wexpr.WindowEnd() == WindowBoundary::CURRENT_ROW_ROWS;
    }
    // We can stream first values if the frame start is fixed at the partition
    // start
    return wexpr.WindowStart() == WindowBoundary::UNBOUNDED_PRECEDING &&
           (wexpr.WindowEnd() == WindowBoundary::CURRENT_ROW_ROWS ||
            wexpr.WindowEnd() == WindowBoundary::CURRENT_ROW_RANGE ||
            wexpr.WindowEnd() == WindowBoundary::CURRENT_ROW_GROUPS ||
            wexpr.WindowEnd() == WindowBoundary::UNBOUNDED_FOLLOWING);
  }
  static void StreamData(ExecutionContext& context, DataChunk& input,
                         DataChunk& delayed, Vector& result,
                         WindowExecutorStreamingState& state);
};

void WindowFirstValueExecutor::StreamData(ExecutionContext& context,
                                          DataChunk& input, DataChunk& delayed,
                                          Vector& result,
                                          WindowExecutorStreamingState& state) {
  auto& sstate = downCast<WindowValueStreamingState>(state);
  auto& wexpr = sstate.wexpr;
  const auto count = input.size();

  // If we are ignoring NULLs and we started with a NULL,
  // then look for a non-NULL value and update it
  if (wexpr.IgnoreNulls() && ConstantVector::IsNull(sstate.vec)) {
    // Find the first non-NULL value
    auto& arg = sstate.EvalArg(input);
    UnifiedVectorFormat unified;
    arg.ToUnifiedFormat(unified);
    const auto& validity = unified.validity;
    auto& prev = sstate.vec;
    if (validity.CannotHaveNull()) {
      prev.Reference(arg.GetValue(0), count_t(count));
      result.Reference(prev);
    } else {
      auto& sel = sstate.sel;
      Vector split(wexpr.GetChildren()[0]->GetReturnType());
      split.SetValue(0, prev.GetValue(0));
      sel_t s = 0;
      for (sel_t i = 0; i < count; ++i) {
        if (!s && validity.RowIsValidUnsafe(unified.sel->get_index(i))) {
          auto v = arg.GetValue(i);
          prev.Reference(v, count_t(count));
          s = 1;
          split.SetValue(s, v);
        }
        sel.set_index(i, s);
      }
      result.Slice(split, sel, count);
    }
  } else {
    // Reference constant vector
    result.Reference(sstate.vec);
  }
}

WindowFunction FirstValueFun::GetFunction() {
  WindowFunction fun(
    Name, {}, LogicalType::ANY, ExpressionType::WINDOW_FIRST_VALUE,
    WindowFirstValueExecutor::Bind, WindowFirstValueExecutor::GetBounds,
    WindowFirstValueExecutor::GetSharing, WindowFirstValueExecutor::GetGlobal,
    WindowFirstValueExecutor::GetLocal, WindowValueLocalState::Sinker,
    WindowValueLocalState::Finalizer, WindowFirstValueExecutor::GetData);
  fun.GetSignature().AddParameter("expr", LogicalTypeId::ANY);
  fun.SetCanStreamCallback(WindowFirstValueExecutor::CanStream);
  fun.SetStreamingStateCallback(WindowFirstValueExecutor::GetStreamingState);
  fun.SetStreamingDataCallback(WindowFirstValueExecutor::StreamData);
  fun.SetCanExclude(true);
  return fun;
}

void WindowFirstValueExecutor::GetData(ExecutionContext& context,
                                       DataChunk& eval_chunk, DataChunk& bounds,
                                       Vector& result, idx_t row_idx,
                                       OperatorSinkInput& sink) {
  auto& gvstate = downCast<WindowValueGlobalState>(sink.global_state);
  auto& lvstate = downCast<WindowValueLocalState>(sink.local_state);
  auto& cursor = *lvstate.cursor;
  const auto count = bounds.size();
  auto& frames = lvstate.frames;
  auto& ignore_nulls = *lvstate.ignore_nulls;
  auto& rows = lvstate.rows;
  auto exclude_mode = gvstate.executor.wexpr.WindowExclude();
  WindowAggregator::EvaluateSubFrames(
    bounds, exclude_mode, count, row_idx, frames, [&](idx_t i) {
      rows[i] = DConstants::INVALID_INDEX;
      if (gvstate.arg_order) {
        idx_t frame_width = 0;
        for (const auto& frame : frames) {
          frame_width += frame.end - frame.start;
        }

        if (frame_width) {
          const auto first_idx = gvstate.arg_order->SelectNth(frames, 0);
          if (!first_idx.second && first_idx.first < cursor.Count()) {
            rows[i] = first_idx.first;
            return;
          }
        }
        FlatVector::SetNull(result, i, true);
        return;
      }

      for (const auto& frame : frames) {
        if (frame.start >= frame.end) {
          continue;
        }

        // Same as NTH_VALUE(..., 1)
        idx_t n = 1;
        const auto first_idx = WindowBoundariesState::FindNextStart(
          ignore_nulls, frame.start, frame.end, n);
        if (!n) {
          rows[i] = first_idx;
          return;
        }
      }

      // Didn't find one
      FlatVector::SetNull(result, i, true);
    });
  cursor.CopyRows(0, rows.data(), count, result);
}

//===--------------------------------------------------------------------===//
// WindowLastValueExecutor
//===--------------------------------------------------------------------===//
struct WindowLastValueExecutor : public WindowValueExecutor {
  //! Blocking APIs
  static void GetData(ExecutionContext& context, DataChunk& eval_chunk,
                      DataChunk& bounds, Vector& result, idx_t row_idx,
                      OperatorSinkInput& sink);

  //! Streaming APIs
  static bool CanStream(ClientContext& client,
                        const BoundWindowExpression& wexpr, idx_t max_delta) {
    if (!ArgumentIsStreamable(wexpr)) {
      return false;
    }
    // We can stream last values if they are "running totals"
    return wexpr.WindowStart() == WindowBoundary::UNBOUNDED_PRECEDING &&
           wexpr.WindowEnd() == WindowBoundary::CURRENT_ROW_ROWS;
  }
  static void StreamData(ExecutionContext& context, DataChunk& input,
                         DataChunk& delayed, Vector& result,
                         WindowExecutorStreamingState& state);
};

void WindowLastValueExecutor::StreamData(ExecutionContext& context,
                                         DataChunk& input, DataChunk& delayed,
                                         Vector& result,
                                         WindowExecutorStreamingState& state) {
  // Evaluate the argument and copy the values
  auto& sstate = downCast<WindowValueStreamingState>(state);
  auto& wexpr = sstate.wexpr;
  const auto count = input.size();
  auto& executor = sstate.eval;
  if (wexpr.IgnoreNulls()) {
    auto& prev = sstate.vec;
    auto& arg = sstate.EvalArg(input);
    UnifiedVectorFormat unified;
    arg.ToUnifiedFormat(unified);
    const auto& validity = unified.validity;
    if (validity.CannotHaveNull()) {
      VectorOperations::Copy(arg, result, count, 0, 0);
    } else {
      // Copy the data as it may be a reference to the argument
      Vector copy(wexpr.GetChildren()[0]->GetReturnType());
      VectorOperations::Copy(arg, copy, count, 0, 0);
      // Overwrite the previous non-NULL value if the first one is NULL
      if (!validity.RowIsValidUnsafe(unified.sel->get_index(0))) {
        VectorOperations::Copy(prev, copy, 1, 0, 0);
      }
      // Select appropriate the non-NULL values to copy over
      auto& sel = sstate.sel;
      sel_t non_null = 0;
      for (sel_t i = 0; i < count; ++i) {
        if (validity.RowIsValidUnsafe(unified.sel->get_index(i))) {
          non_null = i;
        }
        sel.set_index(i, non_null);
      }
      result.Slice(copy, sel, count);
    }
    // Remember the last non-NULL value for the next iteration
    prev.Reference(result.GetValue(count - 1), count_t(count));
  } else {
    executor.ExecuteExpression(input, result);
  }
}

WindowFunction LastValueFun::GetFunction() {
  WindowFunction fun(
    Name, {}, LogicalType::ANY, ExpressionType::WINDOW_LAST_VALUE,
    WindowLastValueExecutor::Bind, WindowLastValueExecutor::GetBounds,
    WindowLastValueExecutor::GetSharing, WindowLastValueExecutor::GetGlobal,
    WindowLastValueExecutor::GetLocal, WindowValueLocalState::Sinker,
    WindowValueLocalState::Finalizer, WindowLastValueExecutor::GetData);
  fun.GetSignature().AddParameter("expr", LogicalTypeId::ANY);
  fun.SetCanStreamCallback(WindowLastValueExecutor::CanStream);
  fun.SetStreamingStateCallback(WindowLastValueExecutor::GetStreamingState);
  fun.SetStreamingDataCallback(WindowLastValueExecutor::StreamData);
  fun.SetCanExclude(true);
  return fun;
}

void WindowLastValueExecutor::GetData(ExecutionContext& context,
                                      DataChunk& eval_chunk, DataChunk& bounds,
                                      Vector& result, idx_t row_idx,
                                      OperatorSinkInput& sink) {
  auto& gvstate = downCast<WindowValueGlobalState>(sink.global_state);
  auto& lvstate = downCast<WindowValueLocalState>(sink.local_state);
  auto& cursor = *lvstate.cursor;
  const auto count = bounds.size();
  auto& frames = lvstate.frames;
  auto& ignore_nulls = *lvstate.ignore_nulls;
  auto& rows = lvstate.rows;
  auto exclude_mode = gvstate.executor.wexpr.WindowExclude();
  WindowAggregator::EvaluateSubFrames(
    bounds, exclude_mode, count, row_idx, frames, [&](idx_t i) {
      rows[i] = DConstants::INVALID_INDEX;
      if (gvstate.arg_order) {
        idx_t frame_width = 0;
        for (const auto& frame : frames) {
          frame_width += frame.end - frame.start;
        }

        if (frame_width) {
          auto n = frame_width - 1;
          auto last_idx = gvstate.arg_order->SelectNth(frames, n);
          if (last_idx.second && last_idx.second <= n) {
            // Frame larger than data. Since we want last, we back off by the
            // overflow
            n -= last_idx.second;
            last_idx = gvstate.arg_order->SelectNth(frames, n);
          }
          if (!last_idx.second && last_idx.first < cursor.Count()) {
            rows[i] = last_idx.first;
            return;
          }
        }
        FlatVector::SetNull(result, i, true);
        return;
      }

      for (idx_t f = frames.size(); f-- > 0;) {
        const auto& frame = frames[f];
        if (frame.start >= frame.end) {
          continue;
        }

        idx_t n = 1;
        const auto last_idx = WindowBoundariesState::FindPrevStart(
          ignore_nulls, frame.start, frame.end, n);
        if (!n) {
          rows[i] = last_idx;
          return;
        }
      }

      // Didn't find one
      FlatVector::SetNull(result, i, true);
    });
  cursor.CopyRows(0, rows.data(), count, result);
}

//===--------------------------------------------------------------------===//
// WindowNthValueExecutor
//===--------------------------------------------------------------------===//
class WindowNthValueStreamingState : public WindowValueStreamingState {
 public:
  static bool ComputeNthIndex(ClientContext& client,
                              const BoundWindowExpression& wexpr,
                              idx_t& nth_index) {
    auto& nth_expr = wexpr.GetChildren()[1];
    if (nth_expr && (nth_expr->HasParameter() || !nth_expr->IsFoldable())) {
      return false;
    }
    Value nth_value;
    if (!ExpressionExecutor::TryEvaluateFoldable(client, *nth_expr,
                                                 nth_value) ||
        nth_value.IsNull()) {
      return false;
    }
    auto bigint_value = nth_value.DefaultTryCastAs(LogicalType::BIGINT);
    if (!bigint_value) {
      return false;
    }
    // Unlike PG we are currently accepting negative indices and mapping them to
    // 0. Streaming this will have the same behaviour if we use a 0 index.
    const auto bigint = bigint_value->GetValue<int64_t>();
    nth_index = bigint > 0 ? UnsafeNumericCast<idx_t>(bigint) : 0;
    return true;
  }
  WindowNthValueStreamingState(ClientContext& client, DataChunk& input,
                               const BoundWindowExpression& wexpr)
    : WindowValueStreamingState(client, input, wexpr) {
    vec.SetValue(0, Value(wexpr.GetReturnType()));
    ComputeNthIndex(client, wexpr, nth_index);
  }

  void StreamData(ExecutionContext& context, DataChunk& input, Vector& result);

  //! The target N
  idx_t nth_index = DConstants::INVALID_INDEX;
  //! The current N
  idx_t nth_count = 0;
};

struct WindowNthValueExecutor : public WindowValueExecutor {
  //! Blocking APIs
  static void GetData(ExecutionContext& context, DataChunk& eval_chunk,
                      DataChunk& bounds, Vector& result, idx_t row_idx,
                      OperatorSinkInput& sink);

  //! Streaming APIs
  static bool CanStream(ClientContext& client,
                        const BoundWindowExpression& wexpr, idx_t max_delta) {
    if (!ArgumentIsStreamable(wexpr)) {
      return false;
    }
    // We can only stream Nth Value if N is positive constant.
    idx_t nth_index;
    if (!WindowNthValueStreamingState::ComputeNthIndex(client, wexpr,
                                                       nth_index)) {
      return false;
    }

    // We can stream Nth values if they are "running totals"
    return wexpr.WindowStart() == WindowBoundary::UNBOUNDED_PRECEDING &&
           wexpr.WindowEnd() == WindowBoundary::CURRENT_ROW_ROWS;
  }
  static std::unique_ptr<WindowExecutorStreamingState> GetStreamingState(
    ClientContext& client, DataChunk& input,
    const BoundWindowExpression& wexpr) {
    return std::make_unique<WindowNthValueStreamingState>(client, input, wexpr);
  }
  static void StreamData(ExecutionContext& context, DataChunk& input,
                         DataChunk& delayed, Vector& result,
                         WindowExecutorStreamingState& state) {
    downCast<WindowNthValueStreamingState>(state).StreamData(context, input,
                                                             result);
  }
};

void WindowNthValueStreamingState::StreamData(ExecutionContext& context,
                                              DataChunk& input,
                                              Vector& result) {
  // If we haven't reached the chunk with the value yet, reference the current
  // value
  const auto count = input.size();
  if (!wexpr.IgnoreNulls() && nth_count + count < nth_index) {
    result.Reference(vec);
    nth_count += count;
    return;
  }
  // If we have found the Nth value already, reference the current value.
  if (nth_index <= nth_count) {
    result.Reference(vec);
    return;
  }

  auto& arg = EvalArg(input);

  UnifiedVectorFormat unified;
  arg.ToUnifiedFormat(unified);
  const auto& validity = unified.validity;

  // Split the result between NULLs and the Nth Value
  Vector split(wexpr.GetChildren()[0]->GetReturnType(), 2);
  sel_t s = 0;
  split.SetValue(s, vec.GetValue(0));

  // If we are ignoring NULLS and there are NULLS, search for a non-NULL value.
  const bool any_value = wexpr.IgnoreNulls() && !validity.CannotHaveNull();
  for (idx_t i = 0; i < count; ++i) {
    if (!any_value || validity.RowIsValidUnsafe(unified.sel->get_index(i))) {
      ++nth_count;
      // One-based comparison.
      if (nth_count == nth_index) {
        auto v = arg.GetValue(i);
        vec.Reference(v, count_t(count));
        s = 1;
        split.SetValue(s, v);
      }
    }
    sel.set_index(i, s);
  }
  result.Slice(split, sel, count);
}

WindowFunction NthValueFun::GetFunction() {
  WindowFunction fun(
    Name, {}, LogicalType::ANY, ExpressionType::WINDOW_NTH_VALUE,
    WindowNthValueExecutor::Bind, WindowNthValueExecutor::GetBounds,
    WindowNthValueExecutor::GetSharing, WindowNthValueExecutor::GetGlobal,
    WindowNthValueExecutor::GetLocal, WindowValueLocalState::Sinker,
    WindowValueLocalState::Finalizer, WindowNthValueExecutor::GetData);
  fun.GetSignature()
    .AddParameter("expr", LogicalTypeId::ANY)
    .AddParameter("n", LogicalType::BIGINT);
  fun.SetCanStreamCallback(WindowNthValueExecutor::CanStream);
  fun.SetStreamingStateCallback(WindowNthValueExecutor::GetStreamingState);
  fun.SetStreamingDataCallback(WindowNthValueExecutor::StreamData);
  fun.SetCanExclude(true);
  return fun;
}

void WindowNthValueExecutor::GetData(ExecutionContext& context,
                                     DataChunk& eval_chunk, DataChunk& bounds,
                                     Vector& result, idx_t row_idx,
                                     OperatorSinkInput& sink) {
  auto& gvstate = downCast<WindowValueGlobalState>(sink.global_state);
  auto& lvstate = downCast<WindowValueLocalState>(sink.local_state);
  auto& cursor = *lvstate.cursor;
  const auto count = bounds.size();
  auto& frames = lvstate.frames;
  auto& ignore_nulls = *lvstate.ignore_nulls;
  auto exclude_mode = gvstate.executor.wexpr.WindowExclude();
  D_ASSERT(cursor.chunk.ColumnCount() == 1);
  const auto& child_idx = gvstate.executor.child_idx;
  const auto nth_idx = child_idx[1];
  WindowInputExpression nth_col(eval_chunk, nth_idx);
  auto& rows = lvstate.rows;
  WindowAggregator::EvaluateSubFrames(
    bounds, exclude_mode, count, row_idx, frames, [&](idx_t i) {
      rows[i] = DConstants::INVALID_INDEX;
      // Returns value evaluated at the row that is the n'th row of the window
      // frame (counting from 1); returns NULL if there is no such row.
      if (nth_col.CellIsNull(i)) {
        FlatVector::SetNull(result, i, true);
        return;
      }
      auto n_param = nth_col.GetCell<int64_t>(i);
      if (n_param < 1) {
        FlatVector::SetNull(result, i, true);
        return;
      }

      // Decrement as we go along.
      auto n = idx_t(n_param);

      if (gvstate.arg_order) {
        idx_t frame_width = 0;
        for (const auto& frame : frames) {
          frame_width += frame.end - frame.start;
        }

        if (--n < frame_width) {
          const auto nth_index = gvstate.arg_order->SelectNth(frames, n);
          if (!nth_index.second && nth_index.first < cursor.Count()) {
            rows[i] = nth_index.first;
            return;
          }
        }
        // Past end of frame
        FlatVector::SetNull(result, i, true);
        return;
      }

      for (const auto& frame : frames) {
        if (frame.start >= frame.end) {
          continue;
        }

        const auto nth_index = WindowBoundariesState::FindNextStart(
          ignore_nulls, frame.start, frame.end, n);
        if (!n) {
          rows[i] = nth_index;
          return;
        }
      }
      FlatVector::SetNull(result, i, true);
    });
  cursor.CopyRows(0, rows.data(), count, result);
}

//===--------------------------------------------------------------------===//
// WindowFillExecutor
//===--------------------------------------------------------------------===//
struct WindowFillExecutor : public WindowValueExecutor {
  static std::unique_ptr<FunctionData> Bind(BindWindowFunctionInput& input);
  static void GetSharing(WindowExecutor& executor,
                         WindowSharedExpressions& shared);

  static std::unique_ptr<GlobalSinkState> GetGlobal(
    ClientContext& client, const WindowExecutor& executor,
    const idx_t payload_count, const ValidityMask& partition_mask,
    const ValidityMask& order_mask);
  static std::unique_ptr<LocalSinkState> GetLocal(
    ExecutionContext& context, const GlobalSinkState& gstate);

  static void GetData(ExecutionContext& context, DataChunk& eval_chunk,
                      DataChunk& bounds, Vector& result, idx_t row_idx,
                      OperatorSinkInput& sink);
};

namespace {

constexpr idx_t kFillBatch = 64;
constexpr idx_t kMinKeptFillGap = 4;

struct FillNeighbour {
  idx_t at;
  idx_t row;
};

struct FillGap {
  FrameBounds bounds;
  idx_t prev = DConstants::INVALID_INDEX;
  idx_t next = DConstants::INVALID_INDEX;
  bool between = true;
};

template<typename T>
bool IsWhole(const T value) {
  return std::abs(value) <= 2 / std::numeric_limits<T>::epsilon() &&
         value == std::trunc(value);
}

template<typename T>
Fraction FindFillFraction(const T prev, const T at, const T next) {
  if (prev == next) {
    // Duplicate X values, so pick the first.
    return {};
  }
  const bool negative = (at < prev) != (next < prev);
  if constexpr (std::is_floating_point_v<T>) {
    if (IsWhole(prev) && IsWhole(at) && IsWhole(next)) {
      return FindFillFraction(static_cast<int64_t>(prev),
                              static_cast<int64_t>(at),
                              static_cast<int64_t>(next));
    }
    double x = at;
    double x0 = prev;
    double x1 = next;
    if (!std::isfinite(x1 - x0) || !std::isfinite(x - x0)) {
      x /= 2;
      x0 /= 2;
      x1 /= 2;
    }
    const auto length = std::abs(x1 - x0);
    const auto widest = std::max({std::abs(x), std::abs(x0), std::abs(x1)});
    return {
      .magnitude =
        Estimate{
          .value = std::abs(x - x0) / length,
          .error = 16 * std::numeric_limits<T>::epsilon() * (widest / length),
        },
      .negative = negative,
    };
  } else {
    return {
      .magnitude =
        Ratio{
          .numerator = Distance(prev, at),
          .denominator = Distance(prev, next),
        },
      .negative = negative,
    };
  }
}

class FillOrder {
 public:
  virtual ~FillOrder() = default;

  virtual void ReadEnds(WindowCursor& cursor, const FillGap& gap) = 0;
  virtual void FindFractions(WindowCursor& cursor, idx_t row_idx,
                             std::span<const sel_t> missing,
                             Fraction* fractions) const = 0;
};

template<typename T>
class TypedFillOrder final : public FillOrder {
 public:
  void ReadEnds(WindowCursor& cursor, const FillGap& gap) final {
    prev = cursor.GetCell<T>(0, gap.prev);
    next = cursor.GetCell<T>(0, gap.next);
  }

  void FindFractions(WindowCursor& cursor, const idx_t row_idx,
                     const std::span<const sel_t> missing,
                     Fraction* fractions) const final {
    for (const auto i : missing) {
      *fractions++ =
        FindFillFraction(prev, cursor.GetCell<T>(0, row_idx + i), next);
    }
  }

 private:
  T prev{};
  T next{};
};

class FillValues {
 public:
  virtual ~FillValues() = default;

  virtual void ReadEnds(WindowCursor& cursor, const FillGap& gap) = 0;
  virtual void Fill(std::span<const sel_t> missing, const Fraction* fractions,
                    Vector& result) const = 0;
};

template<typename T>
class TypedFillValues final : public FillValues {
 public:
  explicit TypedFillValues(const LogicalType& type) {
    if constexpr (!std::is_floating_point_v<T>) {
      range = {
        .min = ToOrdered(Value::MinimumValue(type).GetValueUnsafe<T>()),
        .zero = kOrderedZero<T>,
        .max = ToOrdered(Value::MaximumValue(type).GetValueUnsafe<T>()),
      };
    }
  }

  void ReadEnds(WindowCursor& cursor, const FillGap& gap) final {
    prev = cursor.GetCell<T>(0, gap.prev);
    next = cursor.GetCell<T>(0, gap.next);
    between = gap.between;
  }

  void Fill(const std::span<const sel_t> missing, const Fraction* fractions,
            Vector& result) const final {
    auto* data = FlatVector::GetDataMutable<T>(result);
    auto& validity = FlatVector::ValidityMutable(result);
    if constexpr (!std::is_floating_point_v<T>) {
      if (!between) {
        for (const auto i : missing) {
          const auto filled = InterpolateOrdered(
            range, ToOrdered(prev), *fractions++, ToOrdered(next),
            InterpolationRounding::NearestTieToEvenOffset);
          if (filled) {
            data[i] = FromOrdered<T>(*filled);
            validity.SetValid(i);
          }
        }
        return;
      }
    }
    for (const auto i : missing) {
      data[i] = Interpolate(prev, *fractions++, next);
      validity.SetValid(i);
    }
  }

 private:
  T prev{};
  T next{};
  OrderedRange range{};
  bool between = true;
};

using FillFiniteFunction = bool (*)(WindowCursor& cursor, idx_t row_idx);

template<typename T>
bool IsFiniteCell(WindowCursor& cursor, const idx_t row_idx) {
  return Value::IsFinite(cursor.GetCell<T>(0, row_idx));
}

FillFiniteFunction GetFillFiniteFunction(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::FLOAT:
      return IsFiniteCell<float>;
    case LogicalTypeId::DOUBLE:
      return IsFiniteCell<double>;
    case LogicalTypeId::DATE:
      return IsFiniteCell<date_t>;
    default:
      return type.IsTimestamp() ? IsFiniteCell<timestamp_t> : nullptr;
  }
}

bool Contains(const FrameBounds& bounds, const idx_t at) {
  return bounds.start <= at && at < bounds.end;
}

template<typename Rows>
FillGap FindFillGap(const Rows& rows, const idx_t at,
                    const FrameBounds& ordered) {
  const auto last = rows.FindLast(ordered.start, at);
  const auto first = rows.FindFirst(at + 1, ordered.end);
  FillGap gap{.bounds = {last ? last->at + 1 : ordered.start,
                         first ? first->at : ordered.end}};
  if (last && first) {
    gap.prev = last->row;
    gap.next = first->row;
    return gap;
  }
  gap.between = false;
  if (first) {
    const auto second = rows.FindFirst(first->at + 1, ordered.end);
    gap.prev = first->row;
    gap.next = second ? second->row : first->row;
  } else if (last) {
    const auto second = rows.FindLast(ordered.start, last->at);
    gap.prev = second ? second->row : last->row;
    gap.next = last->row;
  }
  return gap;
}

}  // namespace

static bool IsFillType(const LogicalType& type) {
  return type.IsNumeric() ||
         (type.IsTemporal() && type.id() != LogicalTypeId::TIME_TZ);
}

std::unique_ptr<FunctionData> WindowFillExecutor::Bind(
  BindWindowFunctionInput& input) {
  FunctionBinder::DropDomain(input.GetClientContext(), input.GetArguments()[0]);
  WindowValueExecutor::Bind(input);

  const auto& arguments = input.GetArguments();

  // Check FILL arguments support subtraction
  if (!IsFillType(arguments[0]->GetReturnType())) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                    ERR_MSG("FILL argument must support subtraction"));
  }

  auto& order_types = input.GetOrderTypes();
  auto& arg_order_types = input.GetArgumentOrderTypes();

  if (arg_order_types.size() > 1 ||
      (arg_order_types.empty() && order_types.size() != 1)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_WINDOWING_ERROR),
      ERR_MSG("FILL functions must have only one ORDER BY expression"));
  }

  LogicalType order_type;
  if (arg_order_types.empty()) {
    D_ASSERT(!order_types.empty());
    order_type = order_types[0];
  } else {
    order_type = arg_order_types[0];
  }
  if (!IsFillType(order_type)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                    ERR_MSG("FILL ordering must support subtraction"));
  }

  return nullptr;
}

void WindowFillExecutor::GetSharing(WindowExecutor& executor,
                                    WindowSharedExpressions& shared) {
  const auto& wexpr = executor.wexpr;
  D_ASSERT(!wexpr.GetChildren().empty());

  auto& child_idx = executor.child_idx;
  child_idx.emplace_back(
    shared.RegisterCollection(wexpr.GetChildren()[0], true));

  // If the argument order is prefix of the partition ordering,
  // then we can just use the partition ordering.
  auto& arg_orders = wexpr.ArgOrders();
  auto& arg_order_idx = executor.arg_order_idx;
  if (BoundWindowExpression::GetSharedOrders(wexpr.OrderBy(), arg_orders) !=
      arg_orders.size()) {
    for (const auto& order : wexpr.ArgOrders()) {
      arg_order_idx.emplace_back(shared.RegisterSink(order.expression));
    }
  }

  // We need the sort values for interpolation, so either use the range or the
  // secondary ordering expression
  if (arg_order_idx.empty()) {
    // We use the range ordering, even if it has not been defined
    if (executor.range_idx == DConstants::INVALID_INDEX) {
      SDB_ASSERT(!wexpr.OrderBy().empty());
      executor.range_idx =
        shared.RegisterCollection(wexpr.OrderBy()[0].expression, false);
    }
    executor.aux_idx.emplace_back(executor.range_idx);
  } else {
    // For secondary sorts, we need the entire collection so we can interpolate
    // using the values
    D_ASSERT(arg_order_idx.size() == 1);
    executor.aux_idx.emplace_back(
      shared.RegisterCollection(wexpr.ArgOrders()[0].expression, false));
  }
}

static void WindowFillCopy(WindowCursor& cursor, Vector& result, idx_t count,
                           idx_t row_idx, column_t col_idx = 0) {
  for (idx_t target_offset = 0; target_offset < count;) {
    const auto source_offset = cursor.Seek(row_idx);
    const auto& source = cursor.chunk.data[col_idx];
    const auto copied = std::min<idx_t>(cursor.chunk.size() - source_offset,
                                        count - target_offset);
    VectorOperations::Copy(source, result, source_offset + copied,
                           source_offset, target_offset);
    target_offset += copied;
    row_idx += copied;
  }
}

class WindowFillGlobalState : public WindowLeadLagGlobalState {
 public:
  WindowFillGlobalState(ClientContext& client, const WindowExecutor& executor,
                        const idx_t payload_count,
                        const ValidityMask& partition_mask,
                        const ValidityMask& order_mask)
    : WindowLeadLagGlobalState(client, executor, payload_count, partition_mask,
                               order_mask),
      order_idx(executor.aux_idx[0]) {}

  const column_t order_idx;
};

class WindowFillLocalState : public WindowLeadLagLocalState {
 public:
  WindowFillLocalState(ExecutionContext& context,
                       const WindowLeadLagGlobalState& gvstate)
    : WindowLeadLagLocalState(context, gvstate) {}

  static void GetBounds(WindowBoundsSet& required,
                        const BoundWindowExpression& wexpr) {
    required.insert(PARTITION_BEGIN);
    required.insert(PARTITION_END);
  }

  static void Finalizer(ExecutionContext& context, CollectionPtr collection,
                        OperatorSinkInput& sink);

  bool HasOrder(const idx_t row) const {
    return !order_cursor->CellIsNull(0, row) &&
           (!is_finite_order || is_finite_order(*order_cursor, row));
  }

  bool HasValue(const idx_t row) const {
    return ignore_nulls->RowIsValid(row) &&
           (!is_finite_value || is_finite_value(*cursor, row));
  }

  const FillGap* FindKeptGap(const idx_t at) const {
    const auto after = kept_gaps.upper_bound(at);
    if (after == kept_gaps.begin()) {
      return nullptr;
    }
    const auto& kept = std::prev(after)->second;
    return Contains(kept.bounds, at) ? &kept : nullptr;
  }

  std::unique_ptr<WindowCursor> order_cursor;
  std::unique_ptr<FillOrder> order;
  std::unique_ptr<FillValues> values;
  FillFiniteFunction is_finite_order = nullptr;
  FillFiniteFunction is_finite_value = nullptr;
  FrameBounds ordered;
  FillGap gap;
  absl::btree_map<idx_t, FillGap> kept_gaps;
  std::array<sel_t, kFillBatch> missing;
  std::array<Fraction, kFillBatch> fractions;
};

void WindowFillLocalState::Finalizer(ExecutionContext& context,
                                     CollectionPtr collection,
                                     OperatorSinkInput& sink) {
  WindowLeadLagLocalState::Finalizer(context, collection, sink);

  const auto& gfstate = downCast<WindowFillGlobalState>(sink.global_state);
  auto& lfstate = downCast<WindowFillLocalState>(sink.local_state);
  const auto& order_type = collection->GetTypes()[gfstate.order_idx];
  const auto& value_type = collection->GetTypes()[gfstate.value_idx];
  lfstate.ignore_nulls = &collection->validities[gfstate.value_idx];
  lfstate.order_cursor =
    std::make_unique<WindowCursor>(*collection, gfstate.order_idx);
  lfstate.order = irs::Resolve<NumericTypes>(
    order_type.InternalType(), []<typename T> -> std::unique_ptr<FillOrder> {
      return std::make_unique<TypedFillOrder<T>>();
    });
  lfstate.values = irs::Resolve<NumericTypes>(
    value_type.InternalType(), [&]<typename T> -> std::unique_ptr<FillValues> {
      return std::make_unique<TypedFillValues<T>>(value_type);
    });
  lfstate.is_finite_order = GetFillFiniteFunction(order_type);
  lfstate.is_finite_value = GetFillFiniteFunction(value_type);
}

namespace {

class FillRows {
 public:
  static constexpr bool kReturnsToGaps = false;

  explicit FillRows(const WindowFillLocalState& state) : state(state) {}

  idx_t At(const idx_t row, const FrameBounds& partition) const { return row; }
  idx_t RowAt(const idx_t at) const { return at; }

  std::optional<FillNeighbour> FindLast(const idx_t begin, idx_t end) const {
    while (true) {
      idx_t n = 1;
      const auto row = WindowBoundariesState::FindPrevStart(*state.ignore_nulls,
                                                            begin, end, n);
      if (n) {
        return std::nullopt;
      }
      if (state.HasValue(row)) {
        return FillNeighbour{row, row};
      }
      end = row;
    }
  }

  std::optional<FillNeighbour> FindFirst(idx_t begin, const idx_t end) const {
    while (true) {
      idx_t n = 1;
      const auto row = WindowBoundariesState::FindNextStart(*state.ignore_nulls,
                                                            begin, end, n);
      if (n) {
        return std::nullopt;
      }
      if (state.HasValue(row)) {
        return FillNeighbour{row, row};
      }
      begin = row + 1;
    }
  }

 private:
  const WindowFillLocalState& state;
};

class FillRanks {
 public:
  static constexpr bool kReturnsToGaps = true;

  FillRanks(const WindowOrderIndex& index, WindowFillLocalState& state)
    : index(index), state(state) {
    state.frames.resize(1);
  }

  idx_t At(const idx_t row, const FrameBounds& partition) {
    state.frames[0] = partition;
    return partition.start + index.Rank(partition.start, partition.end, row) -
           1;
  }
  idx_t RowAt(const idx_t at) const {
    return index.SelectNth(state.frames, at - state.frames[0].start).first;
  }

  std::optional<FillNeighbour> FindLast(const idx_t begin,
                                        const idx_t end) const {
    for (auto at = end; at-- > begin;) {
      const auto row = RowAt(at);
      if (state.HasValue(row)) {
        return FillNeighbour{at, row};
      }
    }
    return std::nullopt;
  }

  std::optional<FillNeighbour> FindFirst(const idx_t begin,
                                         const idx_t end) const {
    for (auto at = begin; at < end; ++at) {
      const auto row = RowAt(at);
      if (state.HasValue(row)) {
        return FillNeighbour{at, row};
      }
    }
    return std::nullopt;
  }

 private:
  const WindowOrderIndex& index;
  WindowFillLocalState& state;
};

template<typename Rows>
void FillMissing(Rows rows, WindowFillLocalState& state,
                 const DataChunk& bounds, const idx_t row_idx, Vector& result) {
  const auto* partition_begin =
    FlatVector::GetData<const idx_t>(bounds.data[PARTITION_BEGIN]);
  const auto* partition_end =
    FlatVector::GetData<const idx_t>(bounds.data[PARTITION_END]);
  const auto& validity = FlatVector::Validity(result);
  auto& gap = state.gap;
  auto& ordered = state.ordered;
  idx_t found = 0;
  const auto flush = [&] {
    const std::span missing(state.missing.data(), found);
    state.order->FindFractions(*state.order_cursor, row_idx, missing,
                               state.fractions.data());
    state.values->Fill(missing, state.fractions.data(), result);
    found = 0;
  };
  const auto has_order = [&](const idx_t at) {
    return state.HasOrder(rows.RowAt(at));
  };
  for (idx_t i = 0; i < bounds.size(); ++i) {
    if (validity.RowIsValid(i)) {
      continue;
    }
    const FrameBounds partition{partition_begin[i], partition_end[i]};
    const auto at = rows.At(row_idx + i, partition);
    if (!Contains(gap.bounds, at)) {
      if (!Contains(ordered, at)) {
        if (!state.HasOrder(row_idx + i)) {
          continue;
        }
        ordered = {
          irs::PartitionIndex(
            partition.start, at,
            [&](const idx_t before) { return !has_order(before); }),
          irs::PartitionIndex(at, partition.end, has_order),
        };
      }
      if (found) {
        flush();
      }
      if constexpr (Rows::kReturnsToGaps) {
        if (const auto* kept = state.FindKeptGap(at)) {
          gap = *kept;
        } else {
          gap = FindFillGap(rows, at, ordered);
          if (gap.bounds.end - gap.bounds.start >= kMinKeptFillGap) {
            state.kept_gaps.emplace(gap.bounds.start, gap);
          }
        }
      } else {
        gap = FindFillGap(rows, at, ordered);
      }
      if (gap.prev != DConstants::INVALID_INDEX) {
        state.order->ReadEnds(*state.order_cursor, gap);
        state.values->ReadEnds(*state.cursor, gap);
      }
    }
    if (gap.prev == DConstants::INVALID_INDEX) {
      continue;
    }
    state.missing[found++] = i;
    if (found == kFillBatch) {
      flush();
    }
  }
  if (found) {
    flush();
  }
}

}  // namespace

WindowFunction FillFun::GetFunction() {
  WindowFunction fun(
    Name, {}, LogicalType::ANY, ExpressionType::WINDOW_FILL,
    WindowFillExecutor::Bind, WindowFillLocalState::GetBounds,
    WindowFillExecutor::GetSharing, WindowFillExecutor::GetGlobal,
    WindowFillExecutor::GetLocal, WindowFillLocalState::Sinker,
    WindowFillLocalState::Finalizer, WindowFillExecutor::GetData);
  fun.GetSignature().AddParameter("expr", LogicalTypeId::ANY);

  //! Never ignore nulls (that's the point!)
  fun.SetCanIgnoreNulls(false);

  return fun;
}

std::unique_ptr<GlobalSinkState> WindowFillExecutor::GetGlobal(
  ClientContext& client, const WindowExecutor& executor,
  const idx_t payload_count, const ValidityMask& partition_mask,
  const ValidityMask& order_mask) {
  return std::make_unique<WindowFillGlobalState>(
    client, executor, payload_count, partition_mask, order_mask);
}

std::unique_ptr<LocalSinkState> WindowFillExecutor::GetLocal(
  ExecutionContext& context, const GlobalSinkState& gstate) {
  const auto& gfstate = downCast<WindowFillGlobalState>(gstate);
  return std::make_unique<WindowFillLocalState>(context, gfstate);
}

void WindowFillExecutor::GetData(ExecutionContext& context,
                                 DataChunk& eval_chunk, DataChunk& bounds,
                                 Vector& result, idx_t row_idx,
                                 OperatorSinkInput& sink) {
  auto& lfstate = downCast<WindowFillLocalState>(sink.local_state);
  WindowFillCopy(*lfstate.cursor, result, bounds.size(), row_idx, 0);
  if (FlatVector::Validity(result).CannotHaveNull()) {
    return;
  }
  const auto& gfstate = downCast<WindowFillGlobalState>(sink.global_state);
  if (gfstate.arg_order) {
    FillMissing(FillRanks(*gfstate.arg_order, lfstate), lfstate, bounds,
                row_idx, result);
  } else {
    FillMissing(FillRows(lfstate), lfstate, bounds, row_idx, result);
  }
}

}  // namespace duckdb
