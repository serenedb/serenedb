////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/function/window/window_naive_aggregator.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/common/enums/window_aggregation_mode.hpp"
#include "iresearch/function/window/window_aggregate_function.hpp"
#include "iresearch/function/window/window_collection.hpp"
#include "iresearch/function/window/window_shared_expressions.hpp"
#include "iresearch/function/window/window_token_tree.hpp"
#include "iresearch/planner/expression/bound_window_expression.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// WindowNaiveAggregator
//===--------------------------------------------------------------------===//
WindowNaiveAggregator::WindowNaiveAggregator(
  const WindowAggregateExecutor& executor, WindowSharedExpressions& shared)
  : WindowAggregator(executor.wexpr, shared), executor(executor) {
  for (const auto& order : wexpr.ArgOrders()) {
    arg_order_idx.emplace_back(shared.RegisterSink(order.expression));
  }
}

WindowNaiveAggregator::~WindowNaiveAggregator() = default;

class WindowNaiveGlobalState : public WindowAggregatorGlobalState {
 public:
  WindowNaiveGlobalState(ClientContext& client,
                         const WindowNaiveAggregator& aggregator,
                         const idx_t group_count)
    : WindowAggregatorGlobalState(client, aggregator, group_count) {
    if (!aggregator.arg_order_idx.empty()) {
      arg_order = std::make_unique<WindowTokenTree>(
        client, aggregator.wexpr.ArgOrders(), aggregator.arg_order_idx,
        group_count);
    }
  }

  std::unique_ptr<WindowTokenTree> arg_order;
};

class WindowNaiveLocalState : public WindowAggregatorLocalState {
 public:
  struct HashedRow {
    idx_t row;
    hash_t hash;
  };

  struct HashRow {
    inline size_t operator()(const HashedRow& key) const { return key.hash; }
  };

  struct EqualRow {
    explicit EqualRow(WindowNaiveLocalState& state) : state(state) {}

    inline bool operator()(const HashedRow& lhs, const HashedRow& rhs) const {
      return lhs.hash == rhs.hash && state.KeyEqual(lhs.row, rhs.row);
    }

    WindowNaiveLocalState& state;
  };

  using RowSet = irs::containers::FlatHashSet<HashedRow, HashRow, EqualRow>;

  using OrderedRow = std::pair<idx_t, idx_t>;

  WindowNaiveLocalState(ExecutionContext& context,
                        const WindowNaiveAggregator& aggregator,
                        const WindowNaiveGlobalState& gstate);

  void Finalize(ExecutionContext& context, WindowAggregatorGlobalState& gastate,
                CollectionPtr collection) override;

  void Evaluate(ExecutionContext& context, const WindowNaiveGlobalState& gsink,
                const DataChunk& bounds, Vector& result, idx_t count,
                idx_t row_idx);

  std::unique_ptr<LocalSinkState> arg_order;

 protected:
  void OrderRows(const WindowNaiveGlobalState& gsink);
  //! Flush the accumulated intermediate states into the result states
  void FlushStates(const WindowAggregatorGlobalState& gsink);

  //! Hashes a value for the hash table
  hash_t Hash(idx_t rid);
  //! Compares two values for the hash table
  bool KeyEqual(const idx_t& lhs, const idx_t& rhs);

  //! The global state
  const WindowNaiveAggregator& aggregator;
  //! Data pointer that contains a vector of states, used for row aggregation
  std::vector<data_t> state;
  //! Reused result state container for the aggregate
  Vector statef;
  //! A vector of pointers to "state", used for buffering intermediate
  //! aggregates
  Vector statep;
  //! Input data chunk, used for leaf segment aggregation
  DataChunk leaves;
  //! The rows beginning updated.
  SelectionVector update_sel;
  //! Count of buffered values
  idx_t flush_count;
  //! The frame boundaries, used for EXCLUDE
  SubFrames frames;
  //! The optional hash table used for DISTINCT
  Vector hashes;
  //! The state used for comparing the collection across chunk boundaries
  std::unique_ptr<WindowCursor> comparer;

  std::vector<OrderedRow> ordered_rows;
  FrameBounds ordered_frame;
};

WindowNaiveLocalState::WindowNaiveLocalState(
  ExecutionContext& context, const WindowNaiveAggregator& aggregator,
  const WindowNaiveGlobalState& gstate)
  : WindowAggregatorLocalState(context),
    arg_order(gstate.arg_order ? gstate.arg_order->GetLocalState(context)
                               : nullptr),
    aggregator(aggregator),
    state(aggregator.state_size * STANDARD_VECTOR_SIZE),
    statef(LogicalType::POINTER),
    statep((LogicalType::POINTER)),
    flush_count(0),
    hashes(LogicalType::HASH) {
  InitSubFrames(frames, aggregator.exclude_mode);

  update_sel.Initialize();

  // Build the finalise vector that just points to the result states
  data_ptr_t state_ptr = state.data();
  D_ASSERT(statef.GetVectorType() == VectorType::FLAT_VECTOR);
  statef.SetVectorType(VectorType::CONSTANT_VECTOR);
  statef.Flatten();
  auto fdata = FlatVector::GetDataMutable<data_ptr_t>(statef);
  for (idx_t i = 0; i < STANDARD_VECTOR_SIZE; ++i) {
    fdata[i] = state_ptr;
    state_ptr += aggregator.state_size;
  }
}

void WindowNaiveLocalState::Finalize(ExecutionContext& context,
                                     WindowAggregatorGlobalState& gastate,
                                     CollectionPtr collection) {
  WindowAggregatorLocalState::Finalize(context, gastate, collection);

  // Set up the comparison scanner just in case
  if (!comparer) {
    comparer =
      std::make_unique<WindowCursor>(*collection, aggregator.child_idx);
  }

  // Initialise the chunks
  const auto types = cursor->chunk.GetTypes();
  if (leaves.ColumnCount() == 0 && !types.empty()) {
    leaves.Initialize(BufferAllocator::Get(context.client), types);
  }
}

void WindowNaiveLocalState::FlushStates(
  const WindowAggregatorGlobalState& gsink) {
  if (!flush_count) {
    return;
  }

  auto& scanned = cursor->chunk;
  leaves.Slice(scanned, update_sel, flush_count);

  const auto& aggr = gsink.aggr;
  AggregateInputData aggr_input_data(aggr, allocator);
  aggr.function.GetStateUpdateCallback()(leaves.data.data(), aggr_input_data,
                                         leaves.ColumnCount(), statep,
                                         flush_count);

  flush_count = 0;
}

hash_t WindowNaiveLocalState::Hash(idx_t rid) {
  D_ASSERT(cursor->RowIsVisible(rid));
  auto s = cursor->RowOffset(rid);
  auto& scanned = cursor->chunk;
  SelectionVector sel(&s, 1);
  leaves.Slice(scanned, sel, 1);
  leaves.Hash(hashes);

  return *FlatVector::GetData<hash_t>(hashes);
}

bool WindowNaiveLocalState::KeyEqual(const idx_t& lidx, const idx_t& ridx) {
  // One of the indices will be scanned, so make it the left one
  auto lhs = lidx;
  auto rhs = ridx;
  if (!cursor->RowIsVisible(lhs)) {
    std::swap(lhs, rhs);
    D_ASSERT(cursor->RowIsVisible(lhs));
  }

  auto& scanned = cursor->chunk;
  auto l = cursor->RowOffset(lhs);
  SelectionVector lsel(&l, 1);

  auto rreader = cursor.get();
  if (!cursor->RowIsVisible(rhs)) {
    // Values on different pages!
    rreader = comparer.get();
    rreader->Seek(rhs);
  }
  auto rscanned = &rreader->chunk;
  auto r = rreader->RowOffset(rhs);
  SelectionVector rsel(&r, 1);

  sel_t f = 0;
  SelectionVector fsel(&f, 1);

  for (column_t c = 0; c < scanned.ColumnCount(); ++c) {
    Vector left(scanned.data[c], lsel, 1);
    Vector right(rscanned->data[c], rsel, 1);
    if (!VectorOperations::NotDistinctFrom(left, right, nullptr, 1, nullptr,
                                           &fsel)) {
      return false;
    }
  }

  return true;
}

void WindowNaiveLocalState::OrderRows(const WindowNaiveGlobalState& gsink) {
  const auto& arg_order = *gsink.arg_order;
  const auto& filter_mask = gsink.filter_mask;

  static constexpr idx_t MAX_INSERTS = 16;
  const auto frame = frames.size() == 1 ? frames[0] : FrameBounds();
  if (ordered_frame.start <= frame.start && frame.start < ordered_frame.end &&
      ordered_frame.end <= frame.end &&
      frame.end - ordered_frame.end <= MAX_INSERTS) {
    std::erase_if(ordered_rows, [&](const OrderedRow& row) {
      return row.second < frame.start;
    });
    for (auto f = ordered_frame.end; f < frame.end; ++f) {
      if (filter_mask.RowIsValid(f)) {
        const OrderedRow row(arg_order.Token(f), f);
        ordered_rows.insert(absl::c_upper_bound(ordered_rows, row), row);
      }
    }
  } else {
    ordered_rows.clear();
    for (const auto& part : frames) {
      for (auto f = part.start; f < part.end; ++f) {
        if (filter_mask.RowIsValid(f)) {
          ordered_rows.emplace_back(arg_order.Token(f), f);
        }
      }
    }
    absl::c_sort(ordered_rows);
  }
  ordered_frame = frame;
}

void WindowNaiveLocalState::Evaluate(ExecutionContext& context,
                                     const WindowNaiveGlobalState& gsink,
                                     const DataChunk& bounds, Vector& result,
                                     idx_t count, idx_t row_idx) {
  const auto& aggr = gsink.aggr;
  auto& filter_mask = gsink.filter_mask;
  const auto types = cursor->chunk.GetTypes();

  auto fdata = FlatVector::GetDataMutable<data_ptr_t>(statef);
  auto pdata = FlatVector::GetDataMutable<data_ptr_t>(statep);

  RowSet row_set(STANDARD_VECTOR_SIZE, HashRow(), EqualRow(*this));

  const auto update = [&](data_ptr_t agg_state, const idx_t f) {
    // Seek to the current position
    if (!cursor->RowIsVisible(f)) {
      // We need to flush when we cross a chunk boundary
      FlushStates(gsink);
      cursor->Seek(f);
    }

    // Filter out duplicates
    if (aggr.IsDistinct() && !row_set.insert(HashedRow{f, Hash(f)}).second) {
      return;
    }

    pdata[flush_count] = agg_state;
    update_sel[flush_count++] = cursor->RowOffset(f);
    if (flush_count >= STANDARD_VECTOR_SIZE) {
      FlushStates(gsink);
    }
  };

  AggregateStateInput state_input(aggr.function, aggr.GetFunctionData());
  WindowAggregator::EvaluateSubFrames(
    bounds, aggregator.exclude_mode, count, row_idx, frames, [&](idx_t rid) {
      data_ptr_t agg_state = fdata[rid];
      aggr.function.GetStateInitCallback()(state_input, &agg_state, 1);

      // Reset the DISTINCT hash table
      row_set.clear();

      if (gsink.arg_order) {
        OrderRows(gsink);
        for (const auto& row : ordered_rows) {
          update(agg_state, row.second);
        }
        return;
      }

      // Just update the aggregate with the unfiltered input rows
      for (const auto& frame : frames) {
        for (auto f = frame.start; f < frame.end; ++f) {
          if (filter_mask.RowIsValid(f)) {
            update(agg_state, f);
          }
        }
      }
    });

  // Flush the final states
  FlushStates(gsink);

  // Finalise the result aggregates and write to the result
  AggregateFinalizeInputData aggr_input_data(aggr, allocator);
  aggr.function.GetStateFinalizeCallback()(statef, aggr_input_data, result,
                                           count, 0);

  // Destruct the result aggregates
  if (aggr.function.HasStateDestructorCallback()) {
    aggr.function.GetStateDestructorCallback()(statef, aggr_input_data, count);
    allocator.Destroy();
  }
}

std::unique_ptr<LocalSinkState> WindowNaiveAggregator::GetLocalState(
  ExecutionContext& context, const GlobalSinkState& gstate) const {
  return std::make_unique<WindowNaiveLocalState>(
    context, *this, downCast<WindowNaiveGlobalState>(gstate));
}

std::unique_ptr<GlobalSinkState> WindowNaiveAggregator::GetGlobalState(
  ClientContext& client, const idx_t group_count, const ValidityMask&) const {
  return std::make_unique<WindowNaiveGlobalState>(client, *this, group_count);
}

void WindowNaiveAggregator::Sink(ExecutionContext& context,
                                 DataChunk& sink_chunk, DataChunk& coll_chunk,
                                 idx_t input_idx,
                                 optional_ptr<SelectionVector> filter_sel,
                                 idx_t filtered, OperatorSinkInput& sink) {
  WindowAggregator::Sink(context, sink_chunk, coll_chunk, input_idx, filter_sel,
                         filtered, sink);

  auto& arg_order = downCast<WindowNaiveLocalState>(sink.local_state).arg_order;
  if (arg_order) {
    auto& order_state = downCast<WindowMergeSortTreeLocalState>(*arg_order);
    order_state.Sink(context, sink_chunk, input_idx, nullptr, 0,
                     sink.interrupt_state);
  }
}

void WindowNaiveAggregator::Finalize(ExecutionContext& context,
                                     CollectionPtr collection,
                                     const FrameStats& stats,
                                     OperatorSinkInput& sink) {
  WindowAggregator::Finalize(context, collection, stats, sink);

  auto& arg_order = downCast<WindowNaiveLocalState>(sink.local_state).arg_order;
  if (arg_order) {
    downCast<WindowMergeSortTreeLocalState>(*arg_order).Finalize(
      context, sink.interrupt_state);
  }
}

void WindowNaiveAggregator::Evaluate(ExecutionContext& context,
                                     const DataChunk& bounds, Vector& result,
                                     idx_t count, idx_t row_idx,
                                     OperatorSinkInput& sink) const {
  const auto& gnstate = downCast<WindowNaiveGlobalState>(sink.global_state);
  auto& lnstate = downCast<WindowNaiveLocalState>(sink.local_state);
  lnstate.Evaluate(context, gnstate, bounds, result, count, row_idx);
}

bool WindowNaiveAggregator::CanAggregate(const BoundWindowExpression& wexpr) {
  if (!wexpr.AggregateFunction() ||
      !wexpr.AggregateFunction()->CanAggregate()) {
    return false;
  }
  return true;
}

}  // namespace duckdb
