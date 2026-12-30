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

#include "server/function/window/aggregator/naive.hpp"

#include <absl/algorithm/container.h>

#include <array>
#include <compare>
#include <optional>
#include <type_traits>

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/iterator.hpp"
#include "server/function/window/aggregate.hpp"
#include "server/function/window/aggregation_mode.hpp"
#include "server/function/window/collection.hpp"
#include "server/function/window/order_index.hpp"
#include "server/function/window/shared_expressions.hpp"
#include "server/planner/expression/window.hpp"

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
      arg_order = std::make_unique<WindowOrderIndex>(
        client, aggregator.wexpr.ArgOrders(), aggregator.arg_order_idx,
        group_count, WindowOrderIndex::Use::COMPARE_PEERS);
    }
  }

  std::unique_ptr<WindowOrderIndex> arg_order;
};

class WindowNaiveLocalState : public WindowAggregatorLocalState {
 public:
  struct HashedRow {
    idx_t row;
    hash_t hash;
  };

  struct HashedChunk {
    bool Contains(idx_t row) const {
      return rows.start <= row && row < rows.end;
    }

    FrameBounds rows;
    std::optional<Vector> hashes;
    std::optional<VectorIterator<hash_t>> values;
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

  struct OrderedRow {
    idx_t place;
    idx_t row;
    auto operator<=>(const OrderedRow&) const = default;
  };

  struct OrderedDistinctRow : OrderedRow {
    hash_t hash;
  };

  WindowNaiveLocalState(ExecutionContext& context,
                        const WindowNaiveAggregator& aggregator,
                        const WindowNaiveGlobalState& gstate);

  void Finalize(ExecutionContext& context, WindowAggregatorGlobalState& gastate,
                CollectionPtr collection) override;

  void Evaluate(ExecutionContext& context, const WindowNaiveGlobalState& gsink,
                const DataChunk& bounds, Vector& result, idx_t count,
                idx_t row_idx);

  std::optional<WindowIndexSort::Local> arg_order;

 protected:
  template<typename Row>
  void OrderRows(const WindowNaiveGlobalState& gsink, std::vector<Row>& rows);
  //! Flush the accumulated intermediate states into the result states
  void FlushStates(const WindowAggregatorGlobalState& gsink);

  hash_t Hash(WindowCursor& input, idx_t row);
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
  std::array<HashedChunk, 2> hashed;
  idx_t recent = 0;
  //! The state used for comparing the collection across chunk boundaries
  std::unique_ptr<WindowCursor> comparer;

  std::vector<OrderedRow> ordered_rows;
  std::vector<OrderedDistinctRow> ordered_distinct;
  FrameBounds ordered_frame;
};

WindowNaiveLocalState::WindowNaiveLocalState(
  ExecutionContext& context, const WindowNaiveAggregator& aggregator,
  const WindowNaiveGlobalState& gstate)
  : WindowAggregatorLocalState(context),
    aggregator(aggregator),
    state(aggregator.state_size * STANDARD_VECTOR_SIZE),
    statef(LogicalType::POINTER),
    statep((LogicalType::POINTER)),
    flush_count(0) {
  if (gstate.arg_order) {
    arg_order.emplace(context, *gstate.arg_order);
  }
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

  if (gastate.aggr.IsDistinct() && !comparer) {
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

hash_t WindowNaiveLocalState::Hash(WindowCursor& input, const idx_t row) {
  if (!hashed[recent].Contains(row)) {
    recent ^= 1;
    auto& chunk = hashed[recent];
    if (!chunk.Contains(row)) {
      input.Seek(row);
      if (!chunk.hashes) {
        chunk.hashes.emplace(LogicalType::HASH);
      }
      input.chunk.Hash(*chunk.hashes);
      chunk.values.emplace(*chunk.hashes);
      chunk.rows = {input.state.current_row_index, input.state.next_row_index};
    }
  }
  const auto& chunk = hashed[recent];
  return chunk.values->GetValueUnsafe(row - chunk.rows.start);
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

template<typename Row>
void WindowNaiveLocalState::OrderRows(const WindowNaiveGlobalState& gsink,
                                      std::vector<Row>& rows) {
  const auto& arg_order = *gsink.arg_order;
  const auto& filter_mask = gsink.filter_mask;
  const auto make_row = [&](const idx_t row) -> Row {
    const OrderedRow ordered{arg_order.Place(row), row};
    if constexpr (std::is_same_v<Row, OrderedDistinctRow>) {
      return {ordered, Hash(*comparer, row)};
    } else {
      return ordered;
    }
  };

  static constexpr idx_t MAX_INSERTS = 16;
  const auto frame = frames.size() == 1 ? frames[0] : FrameBounds();
  if (ordered_frame.start <= frame.start && frame.start < ordered_frame.end &&
      ordered_frame.end <= frame.end &&
      frame.end - ordered_frame.end <= MAX_INSERTS) {
    std::erase_if(rows,
                  [&](const OrderedRow& row) { return row.row < frame.start; });
    for (auto f = ordered_frame.end; f < frame.end; ++f) {
      if (filter_mask.RowIsValid(f)) {
        const auto row = make_row(f);
        rows.insert(absl::c_upper_bound(rows, row), row);
      }
    }
  } else {
    rows.clear();
    if (filter_mask.CannotHaveNull()) {
      idx_t count = 0;
      for (const auto& part : frames) {
        count += part.end - part.start;
      }
      irs::containers::ReserveMore(rows, count);
    }
    for (const auto& part : frames) {
      for (auto f = part.start; f < part.end; ++f) {
        if (filter_mask.RowIsValid(f)) {
          rows.push_back(make_row(f));
        }
      }
    }
    absl::c_sort(rows);
  }
  ordered_frame = frame;
}

void WindowNaiveLocalState::Evaluate(ExecutionContext& context,
                                     const WindowNaiveGlobalState& gsink,
                                     const DataChunk& bounds, Vector& result,
                                     idx_t count, idx_t row_idx) {
  const auto& aggr = gsink.aggr;
  auto& filter_mask = gsink.filter_mask;

  auto fdata = FlatVector::GetDataMutable<data_ptr_t>(statef);
  auto pdata = FlatVector::GetDataMutable<data_ptr_t>(statep);

  const bool distinct = aggr.IsDistinct();
  RowSet row_set(0, HashRow(), EqualRow(*this));

  const auto update = [&](data_ptr_t agg_state, const idx_t f,
                          const hash_t* hash = nullptr) {
    // Seek to the current position
    if (!cursor->RowIsVisible(f)) {
      // We need to flush when we cross a chunk boundary
      FlushStates(gsink);
      cursor->Seek(f);
    }

    // Filter out duplicates
    if (distinct &&
        !row_set.insert(HashedRow{f, hash ? *hash : Hash(*cursor, f)}).second) {
      return;
    }

    pdata[flush_count] = agg_state;
    update_sel[flush_count++] = cursor->RowOffset(f);
    if (flush_count >= STANDARD_VECTOR_SIZE) {
      FlushStates(gsink);
    }
  };

  const auto update_frame = [&](idx_t rid) {
    data_ptr_t agg_state = fdata[rid];

    if (distinct) {
      row_set.erase(row_set.begin(), row_set.end());
    }

    if (gsink.arg_order) {
      if (distinct) {
        OrderRows(gsink, ordered_distinct);
        for (const auto& row : ordered_distinct) {
          update(agg_state, row.row, &row.hash);
        }
      } else {
        OrderRows(gsink, ordered_rows);
        for (const auto& row : ordered_rows) {
          update(agg_state, row.row);
        }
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
  };

  {
    const AggregateStates states(aggr.function, aggr.GetFunctionData(), statef,
                                 count, allocator);
    WindowAggregator::EvaluateSubFrames(bounds, aggregator.exclude_mode, count,
                                        row_idx, frames, update_frame);

    // Flush the final states
    FlushStates(gsink);

    // Finalise the result aggregates and write to the result
    AggregateFinalizeInputData aggr_input_data(aggr, allocator);
    aggr.function.GetStateFinalizeCallback()(statef, aggr_input_data, result,
                                             count, 0);
  }
  if (aggr.function.HasStateDestructorCallback()) {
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
    arg_order->Sink(context, sink_chunk, input_idx, nullptr, 0,
                    sink.interrupt_state);
  }
}

void WindowNaiveAggregator::Finalize(ExecutionContext& context,
                                     CollectionPtr collection,
                                     const FrameStats& stats,
                                     OperatorSinkInput& sink) {
  WindowAggregator::Finalize(context, collection, stats, sink);

  auto& arg_order =
    downCast<WindowNaiveGlobalState>(sink.global_state).arg_order;
  if (arg_order) {
    arg_order->Finalize(context, sink.interrupt_state);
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
