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

#include "server/function/window/aggregator/distinct.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <span>

#include "iresearch/parallel/shared_steps.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/window/aggregator/aggregate_states.hpp"
#include "server/function/window/aggregator/tree_states.hpp"
#include "server/function/window/boundaries_state.hpp"
#include "server/function/window/collection.hpp"
#include "server/function/window/counted_rows.hpp"
#include "server/function/window/equal_rows.hpp"
#include "server/function/window/merge_sort_tree.hpp"
#include "server/planner/expression/window.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// WindowDistinctAggregator
//===--------------------------------------------------------------------===//
bool WindowDistinctAggregator::CanAggregate(
  const BoundWindowExpression& wexpr) {
  if (!wexpr.AggregateFunction()) {
    return false;
  }

  auto& aggr = *wexpr.AggregateFunction();
  if (!aggr.CanAggregate() || aggr.CanWindow() || aggr.IsHolistic()) {
    return false;
  }

  return wexpr.Distinct() &&
         wexpr.WindowExclude() == WindowExcludeMode::NO_OTHER &&
         wexpr.ArgOrders().empty();
}

WindowDistinctAggregator::WindowDistinctAggregator(
  const BoundWindowExpression& wexpr, WindowSharedExpressions& shared)
  : WindowAggregator(wexpr, shared) {}

class WindowDistinctAggregatorLocalState;

class WindowDistinctAggregatorGlobalState;

class WindowDistinctSortTree : public MergeSortTree<idx_t, idx_t> {
 public:
  // prev_idx, input_idx
  using ZippedTuple = std::tuple<idx_t, idx_t>;
  using ZippedTree = MergeSortTree<ZippedTuple>;

  explicit WindowDistinctSortTree(WindowDistinctAggregatorGlobalState& gdastate)
    : gdastate(gdastate) {}

  void AllocateLike(const ZippedTree& zipped_tree, idx_t threads);
  void Build(ClientContext& context, idx_t widest_frame,
             WindowDistinctAggregatorLocalState& ldastate);

  idx_t StateIndex(idx_t level_nr, idx_t row) const {
    return level_nr * count + row;
  }

 private:
  void BuildRuns(ClientContext& context, idx_t level_nr, idx_t begin, idx_t end,
                 idx_t run_length,
                 WindowDistinctAggregatorLocalState& ldastate);

  WindowDistinctAggregatorGlobalState& gdastate;
};

class WindowDistinctAggregatorGlobalState : public WindowAggregatorGlobalState {
 public:
  WindowDistinctAggregatorGlobalState(
    ClientContext& context, const WindowDistinctAggregator& aggregator,
    idx_t group_count, const ValidityMask& partition_mask);

  WindowEqualRows equal_rows;
  const ValidityMask& partition_mask;
  //! The MST with the distinct back pointers
  WindowDistinctSortTree::ZippedTree zipped_tree;
  //! The merge sort tree for the aggregate.
  WindowDistinctSortTree merge_sort_tree;

  WindowTreeStates levels_flat_native;
};

WindowDistinctAggregatorGlobalState::WindowDistinctAggregatorGlobalState(
  ClientContext& client, const WindowDistinctAggregator& aggregator,
  idx_t group_count, const ValidityMask& partition_mask)
  : WindowAggregatorGlobalState(client, aggregator, 0),
    equal_rows(client, aggregator.arg_types, aggregator.child_idx, group_count,
               nullptr, false),
    partition_mask(partition_mask),
    merge_sort_tree(*this),
    levels_flat_native(client, aggr) {
  const auto threads = TaskScheduler::QueryThreads(client);
  zipped_tree.Allocate(group_count, threads, Allocator::Get(client));
  merge_sort_tree.AllocateLike(zipped_tree, threads);
}

class WindowDistinctAggregatorLocalState : public WindowAggregatorLocalState {
 public:
  WindowDistinctAggregatorLocalState(
    ExecutionContext& context,
    const WindowDistinctAggregatorGlobalState& aggregator);

  ~WindowDistinctAggregatorLocalState() override { statef.Destroy(); }

  void Finalize(ExecutionContext& context, WindowAggregatorGlobalState& gastate,
                CollectionPtr collection) override;
  void Evaluate(ExecutionContext& context,
                const WindowDistinctAggregatorGlobalState& gdstate,
                const DataChunk& bounds, Vector& result, idx_t count,
                idx_t row_idx);

  WindowEqualRows::Local equal_rows;
  //! Thread-local tree aggregation
  Vector update_v;
  Vector source_v;
  Vector target_v;
  DataChunk leaves;
  SelectionVector sel;

 protected:
  //! Flush the accumulated intermediate states into the result states
  void FlushStates(ClientContext& client);

  //! The aggregator we are working with
  const WindowDistinctAggregatorGlobalState& gdstate;
  //! Reused result state container for the window functions
  WindowAggregateStates statef;
  //! A vector of pointers to "state", used for buffering intermediate
  //! aggregates
  Vector statep;
  //! Reused state pointers for combining tree elements
  Vector statel;
  //! Count of buffered values
  idx_t flush_count{0};
  //! The frame boundaries, used for the window functions
  SubFrames frames;
};

WindowDistinctAggregatorLocalState::WindowDistinctAggregatorLocalState(
  ExecutionContext& context, const WindowDistinctAggregatorGlobalState& gdstate)
  : WindowAggregatorLocalState(context),
    equal_rows(context, gdstate.equal_rows),
    update_v(LogicalType::POINTER),
    source_v(LogicalType::POINTER),
    target_v(LogicalType::POINTER),
    gdstate(gdstate),
    statef(context.client, gdstate.aggr),
    statep(LogicalType::POINTER),
    statel(LogicalType::POINTER) {
  InitSubFrames(frames, gdstate.aggregator.exclude_mode);
}

std::unique_ptr<GlobalSinkState> WindowDistinctAggregator::GetGlobalState(
  ClientContext& context, idx_t group_count,
  const ValidityMask& partition_mask) const {
  return std::make_unique<WindowDistinctAggregatorGlobalState>(
    context, *this, group_count, partition_mask);
}

void WindowDistinctAggregator::Sink(ExecutionContext& context,
                                    DataChunk& sink_chunk,
                                    DataChunk& coll_chunk, idx_t input_idx,
                                    optional_ptr<SelectionVector> filter_sel,
                                    idx_t filtered, OperatorSinkInput& sink) {
  downCast<WindowDistinctAggregatorLocalState>(sink.local_state)
    .equal_rows.Sink(
      context,
      downCast<WindowDistinctAggregatorGlobalState>(sink.global_state)
        .equal_rows,
      coll_chunk, input_idx,
      WindowCountedRows(coll_chunk.size(), filter_sel, filtered),
      sink.interrupt_state);
}

void WindowDistinctAggregatorLocalState::Finalize(
  ExecutionContext& context, WindowAggregatorGlobalState& gastate,
  CollectionPtr collection) {
  WindowAggregatorLocalState::Finalize(context, gastate, collection);

  //! Input data chunk, used for leaf segment aggregation
  leaves.Initialize(context.client, cursor->chunk.GetTypes());
  sel.Initialize();
}

void WindowDistinctAggregator::Finalize(ExecutionContext& context,
                                        CollectionPtr collection,
                                        const FrameStats& stats,
                                        OperatorSinkInput& sink) {
  auto& gdsink =
    downCast<WindowDistinctAggregatorGlobalState>(sink.global_state);
  auto& ldstate =
    downCast<WindowDistinctAggregatorLocalState>(sink.local_state);
  ldstate.Finalize(context, gdsink, collection);

  // These are a parallel implementations,
  // so every thread can call them.
  gdsink.equal_rows.Finalize(context, sink.interrupt_state);
  auto& links = gdsink.zipped_tree.LowestLevel();
  gdsink.zipped_tree.Build(context.client, [&](idx_t row, const idx_t end) {
    const auto previous = gdsink.equal_rows.Previous();
    for (; row < end; ++row) {
      links[row] = {previous[row], row};
    }
  });
  gdsink.merge_sort_tree.Build(context.client,
                               WidestFrame(stats, collection->size()), ldstate);
}

void WindowDistinctSortTree::AllocateLike(const ZippedTree& zipped_tree,
                                          const idx_t threads) {
  const auto rows = zipped_tree.LowestLevel().size();
  tree.resize(zipped_tree.tree.size());
  for (idx_t level_nr = 1; level_nr < tree.size(); ++level_nr) {
    tree[level_nr].first =
      Elements(rows, zipped_tree.tree[level_nr].first.get_allocator());
  }
  PrepareBuild(rows, tree.size() + 3, threads);
}

void WindowDistinctSortTree::Build(
  ClientContext& context, const idx_t widest_frame,
  WindowDistinctAggregatorLocalState& ldastate) {
  const auto state_levels = std::max<idx_t>(
    1, std::min<idx_t>(LevelsWithin(widest_frame), tree.size() - 1));
  auto& states = gdastate.levels_flat_native;
  steps->Run(tree.size() + 1, 1, [&](idx_t) {
    LowestLevel() = gdastate.equal_rows.TakePrevious();
    states.Allocate(state_levels * count);
  });
  states.Initialize(*steps, tree.size() + 2);

  SDB_PARK_ONCE_ON_FAILURE("pause_window_tree_build");
  VisitRuns<false>([&](const idx_t level_nr, const idx_t begin, const idx_t end,
                       const idx_t run_length) {
    context.InterruptCheck();
    if (level_nr != 0) {
      const std::span links{gdastate.zipped_tree.tree[level_nr].first};
      absl::c_transform(
        links.subspan(begin, end - begin), tree[level_nr].first.begin() + begin,
        [](const ZippedTuple& link) { return std::get<0>(link); });
    }
    if (level_nr < state_levels) {
      BuildRuns(context, level_nr, begin, end, run_length, ldastate);
    }
  });
  steps->Run(tree.size(), 1, [&](idx_t) {
    auto& zipped_levels = gdastate.zipped_tree.tree;
    for (idx_t level_nr = 0; level_nr < tree.size(); ++level_nr) {
      tree[level_nr].second = std::move(zipped_levels[level_nr].second);
      zipped_levels[level_nr] = {};
    }
  });
}

void WindowDistinctSortTree::BuildRuns(
  ClientContext& context, const idx_t level_nr, const idx_t begin,
  const idx_t end, const idx_t run_length,
  WindowDistinctAggregatorLocalState& ldastate) {
  auto& aggr = gdastate.aggr;
  auto& cursor = *ldastate.cursor;
  auto& levels_flat_native = gdastate.levels_flat_native;

  //! Input data chunk, used for leaf segment aggregation
  auto& leaves = ldastate.leaves;
  auto& sel = ldastate.sel;

  AggregateInputData aggr_input_data(aggr, ldastate.allocator);

  //! The states to update
  auto& update_v = ldastate.update_v;
  auto updates = FlatVector::ScatterWriter<data_ptr_t>(update_v);

  auto& source_v = ldastate.source_v;
  auto sources = FlatVector::ScatterWriter<data_ptr_t>(source_v);
  auto& target_v = ldastate.target_v;
  auto targets = FlatVector::ScatterWriter<data_ptr_t>(target_v);

  const auto& zipped_level = gdastate.zipped_tree.tree[level_nr].first;

  idx_t nupdate = 0;
  idx_t ncombine = 0;
  const auto flush = [&] {
    context.InterruptCheck();
    // Push the updates first so they propagate
    if (nupdate) {
      leaves.Reference(cursor.chunk);
      leaves.Slice(sel, nupdate);
      aggr.function.GetStateUpdateCallback()(
        leaves.data.data(), aggr_input_data, leaves.ColumnCount(), update_v,
        nupdate);
      nupdate = 0;
    }

    // Combine the states sequentially
    if (ncombine) {
      aggr.function.GetStateCombineCallback()(source_v, target_v,
                                              aggr_input_data, ncombine);
      ncombine = 0;
    }
  };

  for (auto run = begin; run < end; run += run_length) {
    const auto run_end = std::min(end, run + run_length);
    if (run_length > 1 && WindowBoundariesState::HasStart(
                            gdastate.partition_mask, run + 1, run_end)) {
      continue;
    }
    data_ptr_t prev_state = nullptr;
    for (auto first = run; first < run_end;) {
      const auto prev_idx = std::get<0>(zipped_level[first]);
      if (prev_idx > run) {
        break;
      }
      auto next = first + 1;
      while (next < run_end && std::get<0>(zipped_level[next]) == prev_idx) {
        ++next;
      }
      const auto state =
        levels_flat_native.GetStatePtr(StateIndex(level_nr, next - 1));

      for (auto row = next; row-- > first;) {
        const auto update_idx = std::get<1>(zipped_level[row]);
        if (!cursor.state.Contains(update_idx)) {
          // Flush if we have to move the cursor
          flush();

          // Move the update into range.
          cursor.Seek(update_idx);
        }

        updates[nupdate] = state;
        // input_idx
        sel[nupdate] = cursor.RowOffset(update_idx);
        if (++nupdate >= STANDARD_VECTOR_SIZE) {
          flush();
        }
      }

      // Merge the previous state (if any)
      if (prev_state) {
        sources[ncombine] = prev_state;
        targets[ncombine] = state;
        if (++ncombine >= STANDARD_VECTOR_SIZE) {
          flush();
        }
      }
      prev_state = state;
      first = next;
    }
  }

  // Flush any remaining states
  flush();
}

void WindowDistinctAggregatorLocalState::FlushStates(ClientContext& client) {
  if (!flush_count) {
    return;
  }
  client.InterruptCheck();

  const auto& aggr = gdstate.aggr;
  AggregateInputData aggr_input_data(aggr, statef.allocator);
  statel.Verify();
  aggr.function.GetStateCombineCallback()(statel, statep, aggr_input_data,
                                          flush_count);

  flush_count = 0;
}

void WindowDistinctAggregatorLocalState::Evaluate(
  ExecutionContext& context, const WindowDistinctAggregatorGlobalState& gdstate,
  const DataChunk& bounds, Vector& result, idx_t count, idx_t row_idx) {
  auto ldata = FlatVector::GetDataMutable<const_data_ptr_t>(statel);
  auto pdata = FlatVector::GetDataMutable<data_ptr_t>(statep);

  const auto& merge_sort_tree = gdstate.merge_sort_tree;
  const auto& levels_flat_native = gdstate.levels_flat_native;
  const auto exclude_mode = gdstate.aggregator.exclude_mode;

  // Build the finalise vector that just points to the result states
  statef.Initialize(count);

  WindowAggregator::EvaluateSubFrames(
    bounds, exclude_mode, count, row_idx, frames, [&](idx_t rid) {
      auto agg_state = statef.GetStatePtr(rid);

      // TODO: Extend AggregateLowerBound to handle subframes.
      const auto lower = frames[0].start;
      const auto upper = frames[0].end;
      merge_sort_tree.AggregateLowerBound(
        lower, upper, lower + 1,
        [&](idx_t level, const idx_t run_begin, const idx_t run_pos) {
          if (run_pos != run_begin) {
            // Find the source aggregate
            // Buffer a merge of the indicated state into the current state
            const auto running_agg = levels_flat_native.GetStatePtr(
              merge_sort_tree.StateIndex(level, run_pos - 1));
            pdata[flush_count] = agg_state;
            ldata[flush_count++] = running_agg;
            if (flush_count >= STANDARD_VECTOR_SIZE) {
              FlushStates(context.client);
            }
          }
        });
    });

  // Flush the final states
  FlushStates(context.client);

  // Finalise the result aggregates and write to the result
  statef.Finalize(result);

  // Destruct any non-POD state
  statef.Destroy();
}

std::unique_ptr<LocalSinkState> WindowDistinctAggregator::GetLocalState(
  ExecutionContext& context, const GlobalSinkState& gstate) const {
  auto& gdstate = downCast<const WindowDistinctAggregatorGlobalState>(gstate);
  return std::make_unique<WindowDistinctAggregatorLocalState>(context, gdstate);
}

void WindowDistinctAggregator::Evaluate(ExecutionContext& context,
                                        const DataChunk& bounds, Vector& result,
                                        idx_t count, idx_t row_idx,
                                        OperatorSinkInput& sink) const {
  const auto& gdstate =
    downCast<WindowDistinctAggregatorGlobalState>(sink.global_state);
  auto& ldstate =
    downCast<WindowDistinctAggregatorLocalState>(sink.local_state);
  ldstate.Evaluate(context, gdstate, bounds, result, count, row_idx);
}

}  // namespace duckdb
