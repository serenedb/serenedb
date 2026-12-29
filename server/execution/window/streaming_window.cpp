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

#include "server/execution/window/streaming_window.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <array>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/execution/aggregate/hashtable.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/execution/thread_context.hpp"
#include "server/function/aggregate_frame_kernels.hpp"
#include "server/function/aggregate_function.hpp"
#include "server/function/window/aggregator/count.hpp"
#include "server/function/window/executor.hpp"
#include "server/function/window_function.hpp"
#include "server/planner/expression/window.hpp"

namespace duckdb {

PhysicalStreamingWindow::PhysicalStreamingWindow(
  PhysicalPlan& physical_plan, std::vector<LogicalType> types,
  std::vector<std::unique_ptr<Expression>> select_list,
  idx_t estimated_cardinality, PhysicalOperatorType type)
  : PhysicalOperator(physical_plan, type, std::move(types),
                     estimated_cardinality),
    select_list(std::move(select_list)) {}

class StreamingWindowGlobalState : public GlobalOperatorState {
 public:
  explicit StreamingWindowGlobalState(ClientContext& client);

  //! The single local state
  std::unique_ptr<OperatorState> local_state;
};

class StreamingWindowState : public OperatorState {
 public:
  // Fixed size
  static constexpr int64_t MAX_BUFFER = 2048;

  class AggregateState : public WindowExecutorStreamingState {
   public:
    AggregateState(ClientContext& client, BoundWindowExpression& wexpr,
                   Allocator& allocator)
      : wexpr(wexpr),
        kernels(wexpr.AggregateFunction()->GetFrameKernels()),
        is_count(WindowCountAggregator::IsCount(*wexpr.AggregateFunction())),
        arenas{ArenaAllocator(BufferAllocator::Get(client)),
               ArenaAllocator(BufferAllocator::Get(client))},
        executor(client),
        filter_executor(client),
        statev(LogicalType::POINTER, data_ptr_cast(&state_ptr), 1ULL),
        hashes(LogicalType::HASH),
        addresses(LogicalType::POINTER) {
      D_ASSERT(wexpr.GetExpressionType() == ExpressionType::WINDOW_AGGREGATE);
      auto& aggregate = *wexpr.AggregateFunction();
      D_ASSERT(!aggregate.HasStateDestructorCallback());
      bind_data = wexpr.BindInfo().get();
      AggregateStateInput state_input(aggregate, bind_data);
      state.resize(
        aggregate.GetCallbacks().GetStateSizeCallback()(state_input));
      state_ptr = state.data();
      aggregate.GetCallbacks().GetStateInitCallback()(state_input, &state_ptr,
                                                      1);
      for (auto& child : wexpr.GetChildren()) {
        arg_types.push_back(child->GetReturnType());
        executor.AddExpression(*child);
      }
      if (!arg_types.empty()) {
        arg_chunk.Initialize(allocator, arg_types);
        arg_cursor.Initialize(allocator, arg_types);
      }
      if (wexpr.Filter()) {
        filter_executor.AddExpression(*wexpr.Filter());
        filter_sel.Initialize();
      }
      if (wexpr.Distinct()) {
        distinct = std::make_unique<GroupedAggregateHashTable>(
          client, allocator, arg_types);
        distinct_args.Initialize(allocator, arg_types);
        distinct_sel.Initialize();
      }
    }

    void Execute(ExecutionContext& context, DataChunk& input, Vector& result);

    //! The aggregate expression
    BoundWindowExpression& wexpr;
    const optional_ptr<const AggregateFrameKernels> kernels;
    const bool is_count;
    //! The allocators to use for aggregate data structures
    std::array<ArenaAllocator, 2> arenas;
    idx_t state_arena = 0;
    //! Reusable executor for the children
    ExpressionExecutor executor;
    //! Shared executor for FILTER clauses
    ExpressionExecutor filter_executor;
    //! The single aggregate state we update row-by-row
    std::vector<data_t> state;
    //! The pointer to the state stored in the state vector
    data_ptr_t state_ptr = nullptr;
    //! The state vector for the single state
    Vector statev;
    //! The aggregate binding data (if any)
    FunctionData* bind_data = nullptr;
    //! The inputs rows that pass the FILTER
    SelectionVector filter_sel;
    //! The number of rows COUNT has counted so far
    int64_t counted = 0;
    //! Argument types
    std::vector<LogicalType> arg_types;
    //! Argument value buffer
    DataChunk arg_chunk;
    //! Argument cursor (a one element slice of arg_chunk)
    DataChunk arg_cursor;

    //! Hash table for accumulating the distinct values
    std::unique_ptr<GroupedAggregateHashTable> distinct;
    //! Filtered arguments for checking distinctness
    DataChunk distinct_args;
    //! Reusable hash vector
    Vector hashes;
    //! Rows that produced new distinct values
    SelectionVector distinct_sel;
    //! Pointers to groups in the hash table.
    Vector addresses;

   private:
    ValidityArray SelectRows(DataChunk& input);
    void Count(const ValidityArray& selected, idx_t count, Vector& result);
    void Run(const ValidityArray& selected, idx_t count, Vector& result);
    void UpdateEachRow(const ValidityArray& selected, idx_t count,
                       Vector& result);
  };

  explicit StreamingWindowState(ClientContext& client)
    : initialized(false), allocator(Allocator::Get(client)) {}

  ~StreamingWindowState() override = default;

  void Initialize(ClientContext& client, DataChunk& input,
                  std::span<const std::unique_ptr<Expression>> expressions) {
    states.resize(expressions.size());

    for (idx_t expr_idx = 0; expr_idx < expressions.size(); expr_idx++) {
      auto& expr = *expressions[expr_idx];
      auto& wexpr = downCast<BoundWindowExpression>(expr);
      auto& fstate = states[expr_idx];
      if (expr.GetExpressionType() == ExpressionType::WINDOW_AGGREGATE) {
        fstate = std::make_unique<AggregateState>(client, wexpr, allocator);
      } else if (wexpr.WindowFunction() &&
                 wexpr.WindowFunction()->HasStreamingStateCallback()) {
        fstate =
          wexpr.WindowFunction()->GetStreamingState(client, input, wexpr);
      } else {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("GetStreamingState for ",
                  ExpressionTypeToString(expr.GetExpressionType())));
      }
      const auto offset = fstate->offset;
      if (offset < 0) {
        lead_count = std::max<idx_t>(idx_t(-offset), lead_count);
      }
    }
    if (lead_count) {
      const auto delayed_capacity = lead_count + STANDARD_VECTOR_SIZE;
      delayed.Initialize(client, input.GetTypes(), delayed_capacity);
      shifted.Initialize(client, input.GetTypes(), delayed_capacity);
    }
    initialized = true;
  }

  static inline void ResetChunk(DataChunk& chunk) { chunk.Reset(); }

 public:
  //! We can't initialise until we have an input chunk
  bool initialized;
  //! Set when `delayed` has been flushed into the output by reference - we must
  //! defer resetting (resizing) it until the next call, by which point the
  //! referencing output chunk has been consumed.
  bool flushed_delayed = false;
  //! Function states
  std::vector<std::unique_ptr<WindowExecutorStreamingState>> states;
  Allocator& allocator;
  //! The number of rows ahead to buffer for LEAD
  idx_t lead_count = 0;
  //! A buffer for delayed input
  DataChunk delayed;
  //! A buffer for shifting delayed input
  DataChunk shifted;
};

StreamingWindowGlobalState::StreamingWindowGlobalState(ClientContext& client) {
  local_state = std::make_unique<StreamingWindowState>(client);
}

bool PhysicalStreamingWindow::IsStreamingFunction(
  ClientContext& client, BoundWindowExpression& wexpr) {
  if (!wexpr.Partitions().empty() || !wexpr.OrderBy().empty() ||
      !wexpr.ArgOrders().empty() ||
      wexpr.WindowExclude() != WindowExcludeMode::NO_OTHER) {
    return false;
  }
  if (wexpr.GetExpressionType() == ExpressionType::WINDOW_AGGREGATE) {
    // Aggregates with destructors (e.g., quantile) and those that sort their
    // state are too slow to repeatedly update/finalize
    if (wexpr.AggregateFunction()->HasStateDestructorCallback() ||
        wexpr.AggregateFunction()->SortsToFinalize()) {
      return false;
    }
    // We can stream aggregates if they are "running totals"
    return wexpr.WindowStart() == WindowBoundary::UNBOUNDED_PRECEDING &&
           wexpr.WindowEnd() == WindowBoundary::CURRENT_ROW_ROWS;
  } else if (wexpr.WindowFunction() &&
             wexpr.WindowFunction()->HasCanStreamCallback()) {
    return wexpr.WindowFunction()->CanStream(client, wexpr,
                                             StreamingWindowState::MAX_BUFFER);
  } else {
    return false;
  }
}

std::unique_ptr<GlobalOperatorState>
PhysicalStreamingWindow::GetGlobalOperatorState(ClientContext& client) const {
  return std::make_unique<StreamingWindowGlobalState>(client);
}

ValidityArray StreamingWindowState::AggregateState::SelectRows(
  DataChunk& input) {
  const auto count = input.size();
  auto filtered = count;
  if (wexpr.Filter()) {
    filtered = filter_executor.SelectExpression(input, filter_sel);
  }

  auto selected_count = filtered;
  if (distinct) {
    distinct_args.Reference(arg_chunk);
    if (wexpr.Filter()) {
      distinct_args.Slice(filter_sel, filtered);
    }
    if (filtered) {
      // FindOrCreateGroups assumes non-empty input
      distinct_args.Hash(hashes);
      selected_count = distinct->FindOrCreateGroups(distinct_args, hashes,
                                                    addresses, distinct_sel);
    }
  }

  ValidityArray selected;
  selected.InitializeEmpty(count);
  if (selected_count < count) {
    selected.Initialize(count, false);
    for (idx_t i = 0; i < selected_count; ++i) {
      const auto filtered_row = distinct ? distinct_sel.get_index(i) : i;
      selected.SetValidUnsafe(
        wexpr.Filter() ? filter_sel.get_index(filtered_row) : filtered_row);
    }
  }
  return selected;
}

void StreamingWindowState::AggregateState::Count(const ValidityArray& selected,
                                                 const idx_t count,
                                                 Vector& result) {
  const auto results = FlatVector::GetDataMutable<int64_t>(result);
  const ValidityMask all_valid;
  const auto& validity =
    arg_types.empty() ? all_valid : FlatVector::Validity(arg_chunk.data[0]);
  auto total = counted;
  if (selected.CannotHaveNull() && validity.CannotHaveNull()) {
    for (idx_t i = 0; i < count; ++i) {
      results[i] = total + static_cast<int64_t>(i) + 1;
    }
    total += static_cast<int64_t>(count);
  } else {
    for (idx_t i = 0; i < count; ++i) {
      total += selected.RowIsValid(i) && validity.RowIsValid(i);
      results[i] = total;
    }
  }
  counted = total;
}

void StreamingWindowState::AggregateState::Run(const ValidityArray& selected,
                                               const idx_t count,
                                               Vector& result) {
  const auto& aggregate = *wexpr.AggregateFunction();
  const auto next_arena = 1 - state_arena;
  AggregateInputData borrower(aggregate, bind_data, arenas[state_arena]);
  borrower.borrow_strings = true;
  AggregateInputData owner(aggregate, bind_data, arenas[next_arena]);
  AggregateFinalizeInputData finalize_input(aggregate, bind_data,
                                            arenas[state_arena]);
  AggregateFinalizeData finalize(result, finalize_input, count);
  if (kernels->run(borrower, owner, {arg_chunk, selected, 0, count},
                   state.data(), finalize)) {
    arenas[state_arena].Reset();
    state_arena = next_arena;
  }
}

void StreamingWindowState::AggregateState::Execute(ExecutionContext& context,
                                                   DataChunk& input,
                                                   Vector& result) {
  const auto count = input.size();
  if (!arg_types.empty()) {
    arg_chunk.Reset();
    executor.Execute(input, arg_chunk);
    arg_chunk.Flatten();
  }

  const auto selected = SelectRows(input);
  if (is_count) {
    Count(selected, count, result);
  } else if (kernels) {
    Run(selected, count, result);
  } else {
    UpdateEachRow(selected, count, result);
  }
}

void StreamingWindowState::AggregateState::UpdateEachRow(
  const ValidityArray& selected, const idx_t count, Vector& result) {
  auto& aggregate = *wexpr.AggregateFunction();

  // Iterate through them using a single SV
  sel_t s = 0;
  SelectionVector sel(&s, 1);
  arg_cursor.Reset();
  // This doesn't work for STRUCTs because the SV
  // is not copied to the children when you slice
  std::vector<column_t> structs;
  for (column_t col_idx = 0; col_idx < arg_chunk.ColumnCount(); ++col_idx) {
    const auto& col_vec = arg_cursor.data[col_idx];
    if (col_vec.GetType().InternalType() == PhysicalType::STRUCT) {
      structs.emplace_back(col_idx);
    } else {
      arg_cursor.data[col_idx].Slice(arg_chunk.data[col_idx], sel, 1);
    }
  }

  // Update the state and finalize it one row at a time.
  AggregateFinalizeInputData aggr_input_data(aggregate, bind_data,
                                             arenas[state_arena]);
  for (idx_t i = 0; i < count; ++i) {
    sel.set_index(0, i);
    for (const auto struct_idx : structs) {
      arg_cursor.data[struct_idx].Slice(arg_chunk.data[struct_idx], sel, 1);
    }
    if (selected.RowIsValid(i)) {
      aggregate.GetStateUpdateCallback()(arg_cursor.data.data(),
                                         aggr_input_data,
                                         arg_cursor.ColumnCount(), statev, 1);
    }
    aggregate.GetStateFinalizeCallback()(statev, aggr_input_data, result, 1, i);
  }
}

void PhysicalStreamingWindow::ExecuteFunctions(
  ExecutionContext& context, DataChunk& output, DataChunk& delayed,
  GlobalOperatorState& gstate_p) const {
  auto& gstate = downCast<StreamingWindowGlobalState>(gstate_p);
  auto& state = downCast<StreamingWindowState>(*gstate.local_state);

  // Compute window functions
  const column_t input_width = children[0].get().GetTypes().size();
  for (column_t expr_idx = 0; expr_idx < select_list.size(); expr_idx++) {
    column_t col_idx = input_width + expr_idx;
    auto& expr = *select_list[expr_idx];
    auto& wexpr = downCast<BoundWindowExpression>(expr);
    auto& result = output.data[col_idx];
    auto& fstate = *state.states[expr_idx];
    if (expr.GetExpressionType() == ExpressionType::WINDOW_AGGREGATE) {
      downCast<StreamingWindowState::AggregateState>(fstate).Execute(
        context, output, result);
    } else if (wexpr.WindowFunction() &&
               wexpr.WindowFunction()->HasStreamingDataCallback()) {
      wexpr.WindowFunction()->GetStreamingData(context, output, delayed, result,
                                               fstate);
    } else {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("GetStreamingData for ",
                ExpressionTypeToString(expr.GetExpressionType())));
    }
    FlatVector::SetSize(result, count_t(output.size()));
  }
}

void PhysicalStreamingWindow::ExecuteInput(
  ExecutionContext& context, DataChunk& delayed, DataChunk& input,
  DataChunk& output, GlobalOperatorState& gstate_p) const {
  auto& gstate = downCast<StreamingWindowGlobalState>(gstate_p);
  auto& state = downCast<StreamingWindowState>(*gstate.local_state);

  idx_t count = input.size();

  // Handle LEAD
  if (state.lead_count > 0) {
    // Nothing delayed yet, so just truncate and copy the delayed values
    count -= state.lead_count;
    input.Copy(delayed, count);
  }

  // Put payload columns in place (ensuring they match the new cardinality)
  for (idx_t col_idx = 0; col_idx < input.data.size(); col_idx++) {
    output.data[col_idx].Reference(input.data[col_idx]);
    FlatVector::SetSize(output.data[col_idx], count_t(count));
  }

  ExecuteFunctions(context, output, state.delayed, gstate_p);
}

void PhysicalStreamingWindow::ExecuteShifted(
  ExecutionContext& context, DataChunk& delayed, DataChunk& input,
  DataChunk& output, GlobalOperatorState& gstate_p) const {
  auto& gstate = downCast<StreamingWindowGlobalState>(gstate_p);
  auto& state = downCast<StreamingWindowState>(*gstate.local_state);
  auto& shifted = state.shifted;

  idx_t out = output.size();
  idx_t in = input.size();
  idx_t delay = delayed.size();
  D_ASSERT(out <= delay);

  state.ResetChunk(shifted);
  // shifted = delayed
  delayed.Copy(shifted);
  state.ResetChunk(delayed);
  const idx_t new_delayed_count = delay - out + in;
  for (idx_t col_idx = 0; col_idx < delayed.data.size(); ++col_idx) {
    // output[0:out] = delayed[0:out]
    output.data[col_idx].Reference(shifted.data[col_idx]);
    FlatVector::SetSize(output.data[col_idx], count_t(out));
    // delayed[0:out] = delayed[out:delay-out]
    VectorOperations::Copy(shifted.data[col_idx], delayed.data[col_idx], delay,
                           out, 0);
    // delayed[delay-out:delay-out+in] = input[0:in]
    VectorOperations::Copy(input.data[col_idx], delayed.data[col_idx], in, 0,
                           delay - out);
    FlatVector::SetSize(delayed.data[col_idx], count_t(new_delayed_count));
  }

  ExecuteFunctions(context, output, delayed, gstate_p);
}

void PhysicalStreamingWindow::ExecuteDelayed(
  ExecutionContext& context, DataChunk& delayed, DataChunk& input,
  DataChunk& output, GlobalOperatorState& gstate_p) const {
  idx_t count = delayed.size();
  // Put payload columns in place
  for (idx_t col_idx = 0; col_idx < delayed.data.size(); col_idx++) {
    output.data[col_idx].Reference(delayed.data[col_idx]);
    FlatVector::SetSize(output.data[col_idx], count_t(count));
  }

  ExecuteFunctions(context, output, input, gstate_p);
}

OperatorResultType PhysicalStreamingWindow::Execute(
  ExecutionContext& context, DataChunk& input, DataChunk& output,
  GlobalOperatorState& gstate_p, OperatorState&) const {
  auto& gstate = downCast<StreamingWindowGlobalState>(gstate_p);
  auto& state = downCast<StreamingWindowState>(*gstate.local_state);
  if (!state.initialized) {
    state.Initialize(context.client, input, select_list);
  }

  auto& delayed = state.delayed;
  if (!state.lead_count) {
    // Without LEAD nothing is ever delayed (the delayed buffer is not even
    // initialized), so emit the input directly.
    ExecuteInput(context, delayed, input, output, gstate_p);
    return OperatorResultType::NEED_MORE_INPUT;
  }
  // We can Reset delayed now that no one can be referencing it (the previous
  // output has been consumed).
  if (state.flushed_delayed) {
    state.ResetChunk(delayed);
    state.flushed_delayed = false;
  } else if (!delayed.size()) {
    state.ResetChunk(delayed);
  }
  if (delayed.size() < state.lead_count) {
    // If we don't have enough to produce a single row,
    // then just delay more rows, return nothing
    // and ask for more data.
    delayed.Append(input);
    return OperatorResultType::NEED_MORE_INPUT;
  } else if (input.size() < delayed.size()) {
    // If we can't consume all of the delayed values,
    // we need to split them instead of referencing them all
    output.SetChildCardinality(input.size());
    ExecuteShifted(context, delayed, input, output, gstate_p);
    // We delayed the unused input so ask for more
    return OperatorResultType::NEED_MORE_INPUT;
  } else if (delayed.size()) {
    // We have enough delayed rows so flush them
    ExecuteDelayed(context, delayed, input, output, gstate_p);
    // delayed has been flushed into the output by reference. Defer resetting it
    // until the next call (when the output has been consumed), since resizing
    // its buffers now would corrupt the referencing output chunk.
    state.flushed_delayed = true;
    // Come back to process the input
    return OperatorResultType::HAVE_MORE_OUTPUT;
  } else {
    // No delayed rows, so emit what we can and delay the rest.
    ExecuteInput(context, delayed, input, output, gstate_p);
    return OperatorResultType::NEED_MORE_INPUT;
  }
}

OperatorFinalizeResultType PhysicalStreamingWindow::FinalExecute(
  ExecutionContext& context, DataChunk& output, GlobalOperatorState& gstate_p,
  OperatorState&) const {
  auto& gstate = downCast<StreamingWindowGlobalState>(gstate_p);
  auto& state = downCast<StreamingWindowState>(*gstate.local_state);

  if (state.initialized && state.lead_count) {
    auto& delayed = state.delayed;
    // There are no more input rows
    auto& input = state.shifted;
    state.ResetChunk(input);

    if (delayed.size() > STANDARD_VECTOR_SIZE) {
      // More than one output buffer was delayed, so shift in what we can
      output.SetChildCardinality(STANDARD_VECTOR_SIZE);
      ExecuteShifted(context, delayed, input, output, gstate_p);
      return OperatorFinalizeResultType::HAVE_MORE_OUTPUT;
    }
    ExecuteDelayed(context, delayed, input, output, gstate_p);
  }

  return OperatorFinalizeResultType::FINISHED;
}

InsertionOrderPreservingMap<std::string>
PhysicalStreamingWindow::ParamsToString() const {
  InsertionOrderPreservingMap<std::string> result;
  result["Projections"] =
    absl::StrJoin(select_list, "\n", ExpressionNameFormatter());
  SetEstimatedCardinality(result, estimated_cardinality);
  return result;
}

}  // namespace duckdb
