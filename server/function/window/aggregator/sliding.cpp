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

#include "server/function/window/aggregator/sliding.hpp"

#include <algorithm>
#include <array>

#include "iresearch/parallel/shared_steps.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/aggregate_frame_kernels.hpp"
#include "server/function/window/collection.hpp"
#include "server/planner/expression/window.hpp"
#include "server/planner/expression/window_bounds.hpp"

namespace duckdb {

class WindowSlidingGlobalState : public WindowAggregatorGlobalState {
 public:
  static constexpr idx_t FANOUT = 16;
  static constexpr idx_t BUILD_ROWS = FANOUT * FANOUT * FANOUT;
  static constexpr idx_t MAX_SUFFIXES = 256;
  static constexpr idx_t MAX_ROWS_WITHOUT_NODES = MAX_SUFFIXES - FANOUT;
  static_assert(MAX_ROWS_WITHOUT_NODES < FANOUT * FANOUT,
                "a level 1 node at the end of a group must count as rows with "
                "nodes");

  WindowSlidingGlobalState(ClientContext& client,
                           const WindowSlidingAggregator& aggregator,
                           idx_t group_count,
                           const ValidityMask& partition_mask);

  AggregateFrameRows Rows(const WindowCursor& cursor) const {
    return {cursor.chunk, filter_mask, cursor.state.current_row_index,
            cursor.state.next_row_index};
  }

  bool HasTree() const { return !levels.empty(); }
  bool HasNodes(const idx_t begin, const idx_t end) const {
    return end > (begin + FANOUT - 1) / FANOUT * FANOUT + rows_without_nodes;
  }
  bool StartsPartition(const idx_t row) const {
    return partition_mask.RowIsValid(row);
  }
  data_ptr_t Node(const idx_t level, const idx_t node) const {
    return levels[level].get() + node * aggregator.state_size;
  }

  void Build(WindowCursor& cursor, ArenaAllocator& arena, idx_t width);

  const AggregateFrameKernels& kernels;
  const idx_t short_frame_rows;
  std::vector<std::unique_ptr<data_t[]>> levels;

 private:
  void Allocate(idx_t width);
  void BuildRows(WindowCursor& cursor, ArenaAllocator& arena, idx_t begin,
                 idx_t end);
  void BuildLevel(ArenaAllocator& arena, idx_t level, idx_t begin, idx_t end);
  template<typename OP>
  void ForEachNodeRange(idx_t begin, idx_t end, idx_t node_rows,
                        OP&& operation) const;

  enum BuildStep : uint8_t {
    BUILD_SUBTREES,
    BUILD_TOP,
    BUILD_STEPS,
  };

  const ValidityMask& partition_mask;
  const idx_t rows_without_nodes;
  const idx_t count;
  SharedSteps steps{BUILD_STEPS};
};

WindowSlidingGlobalState::WindowSlidingGlobalState(
  ClientContext& client, const WindowSlidingAggregator& aggregator,
  const idx_t group_count, const ValidityMask& partition_mask)
  : WindowAggregatorGlobalState(client, aggregator, group_count),
    kernels(*aggr.function.GetFrameKernels()),
    short_frame_rows(HasPeerBounds(aggregator.wexpr) ? 0 : FANOUT),
    partition_mask(partition_mask),
    rows_without_nodes(HasPeerBounds(aggregator.wexpr) ? MAX_ROWS_WITHOUT_NODES
                                                       : 0),
    count(group_count) {}

void WindowSlidingGlobalState::Allocate(const idx_t width) {
  absl::MutexLock guard(lock);
  if (HasTree()) {
    return;
  }
  idx_t nodes = count;
  idx_t node_rows = FANOUT;
  do {
    nodes = (nodes + FANOUT - 1) / FANOUT;
    levels.emplace_back(
      std::make_unique_for_overwrite<data_t[]>(nodes * aggregator.state_size));
    node_rows *= FANOUT;
  } while (nodes > FANOUT && node_rows <= width);
}

template<typename OP>
void WindowSlidingGlobalState::ForEachNodeRange(idx_t begin, const idx_t end,
                                                const idx_t node_rows,
                                                OP&& operation) const {
  const auto first = begin;
  while (begin < end) {
    idx_t n = 1;
    const auto partition =
      WindowBoundariesState::FindNextStart(partition_mask, begin + 1, end, n);
    const auto stop = n ? end : partition - partition % node_rows;
    if (begin < stop) {
      if (HasNodes(begin, partition) || n || begin == first) {
        operation(begin, stop);
      }
      begin = stop;
    } else {
      begin += node_rows;
    }
  }
}

void WindowSlidingGlobalState::BuildRows(WindowCursor& cursor,
                                         ArenaAllocator& arena,
                                         const idx_t begin, const idx_t end) {
  AggregateInputData aggr_input(aggr, arena);
  ForEachNodeRange(begin, end, FANOUT, [&](idx_t row, const idx_t stop) {
    kernels.initialize(Node(0, row / FANOUT),
                       (stop - row + FANOUT - 1) / FANOUT);
    while (row < stop) {
      cursor.Seek(row);
      const auto rows = Rows(cursor);
      const auto next = std::min(stop, rows.end);
      kernels.update(aggr_input, rows, row, next, FANOUT,
                     Node(0, row / FANOUT));
      row = next;
    }
  });
}

void WindowSlidingGlobalState::BuildLevel(ArenaAllocator& arena,
                                          const idx_t level, const idx_t begin,
                                          const idx_t end) {
  AggregateInputData aggr_input(aggr, arena);
  aggr_input.borrow_strings = true;
  idx_t child_rows = FANOUT;
  for (idx_t l = 1; l < level; ++l) {
    child_rows *= FANOUT;
  }
  const auto node_rows = child_rows * FANOUT;
  ForEachNodeRange(
    begin, end, node_rows, [&](const idx_t row, const idx_t stop) {
      const auto nodes = Node(level, row / node_rows);
      kernels.initialize(nodes, (stop - row + node_rows - 1) / node_rows);
      kernels.combine(aggr_input, Node(level - 1, row / child_rows),
                      (stop - row + child_rows - 1) / child_rows, FANOUT,
                      nodes);
    });
}

void WindowSlidingGlobalState::Build(WindowCursor& cursor,
                                     ArenaAllocator& arena, const idx_t width) {
  Allocate(width);

  constexpr idx_t SUBTREE_LEVELS = 3;
  steps.Run(BUILD_SUBTREES, (count + BUILD_ROWS - 1) / BUILD_ROWS,
            [&](const idx_t unit) {
              const auto begin = unit * BUILD_ROWS;
              const auto end = std::min(begin + BUILD_ROWS, count);
              BuildRows(cursor, arena, begin, end);
              for (idx_t level = 1;
                   level < std::min<idx_t>(SUBTREE_LEVELS, levels.size());
                   ++level) {
                BuildLevel(arena, level, begin, end);
              }
            });
  steps.Run(BUILD_TOP, 1, [&](idx_t) {
    for (idx_t level = SUBTREE_LEVELS; level < levels.size(); ++level) {
      BuildLevel(arena, level, 0, count);
    }
  });
}

class WindowFrameSlider {
 public:
  WindowFrameSlider(const WindowSlidingGlobalState& gstate,
                    const WindowCursor& cursor);

  void Evaluate(const idx_t* begins, const idx_t* ends, idx_t count,
                AggregateFinalizeData& finalize);
  void Evaluate(const idx_t* begins, const idx_t* ends, idx_t count,
                data_ptr_t targets, AggregateInputData& target_input);

 private:
  static constexpr auto FANOUT = WindowSlidingGlobalState::FANOUT;
  static constexpr auto MAX_SUFFIXES = WindowSlidingGlobalState::MAX_SUFFIXES;

  void Evaluate(const idx_t* begins, const idx_t* ends, idx_t count);
  void Restart(idx_t begin, idx_t end);
  void AddRange(idx_t begin, idx_t end);
  void AddRows(idx_t begin, idx_t end);
  void AddNodes(idx_t level, idx_t begin, idx_t end);
  void SeekRest(idx_t row);

  const WindowSlidingGlobalState& gstate;
  const AggregateFrameKernels& kernels;
  ArenaAllocator arena;
  AggregateInputData owner;
  AggregateInputData borrower;
  std::unique_ptr<WindowCursor> suffix_cursor;
  std::unique_ptr<WindowCursor> rest_cursor;
  std::unique_ptr<data_t[]> states;
  data_ptr_t spare;
  AggregateFrameSlide slide;
  idx_t suffix_count = FANOUT;
};

WindowFrameSlider::WindowFrameSlider(const WindowSlidingGlobalState& gstate,
                                     const WindowCursor& cursor)
  : gstate(gstate),
    kernels(gstate.kernels),
    arena(BufferAllocator::Get(gstate.client)),
    owner(gstate.aggr, arena),
    borrower(gstate.aggr, arena),
    suffix_cursor(cursor.Copy()),
    rest_cursor(cursor.Copy()),
    states(std::make_unique_for_overwrite<data_t[]>(
      (MAX_SUFFIXES + 2) * gstate.aggregator.state_size)) {
  borrower.borrow_strings = true;
  slide.suffixes = states.get();
  slide.rest = slide.suffixes + MAX_SUFFIXES * gstate.aggregator.state_size;
  spare = slide.rest + gstate.aggregator.state_size;
  kernels.initialize(slide.rest, 1);
}

void WindowFrameSlider::SeekRest(const idx_t row) {
  if (rest_cursor->RowIsVisible(row)) {
    return;
  }
  if (kernels.has_strings) {
    kernels.initialize(spare, 1);
    kernels.combine(owner, slide.rest, 1, 1, spare);
    std::swap(slide.rest, spare);
  }
  rest_cursor->Seek(row);
}

void WindowFrameSlider::AddRows(idx_t begin, const idx_t end) {
  while (begin < end) {
    SeekRest(begin);
    const auto rows = gstate.Rows(*rest_cursor);
    const auto stop = std::min(end, rows.end);
    kernels.update(borrower, rows, begin, stop,
                   std::numeric_limits<idx_t>::max(), slide.rest);
    begin = stop;
  }
}

void WindowFrameSlider::AddNodes(const idx_t level, const idx_t begin,
                                 const idx_t end) {
  const auto combine = [&](const idx_t from, const idx_t to) {
    if (from < to) {
      kernels.combine(borrower, gstate.Node(level, from), to - from, to - from,
                      slide.rest);
    }
  };
  const auto first = (begin + FANOUT - 1) / FANOUT;
  const auto last = end / FANOUT;
  if (level + 1 == gstate.levels.size() || first >= last) {
    combine(begin, end);
    return;
  }
  combine(begin, first * FANOUT);
  AddNodes(level + 1, first, last);
  combine(last * FANOUT, end);
}

void WindowFrameSlider::AddRange(const idx_t begin, const idx_t end) {
  const auto first = (begin + FANOUT - 1) / FANOUT;
  const auto last = end / FANOUT;
  if (!gstate.HasTree() || first >= last) {
    AddRows(begin, end);
    return;
  }
  AddRows(begin, first * FANOUT);
  AddNodes(0, first, last);
  AddRows(last * FANOUT, end);
}

void WindowFrameSlider::Restart(const idx_t begin, const idx_t end) {
  if (end - begin <= gstate.short_frame_rows && gstate.StartsPartition(begin)) {
    kernels.initialize(slide.suffixes, 1);
    kernels.initialize(slide.rest, 1);
    arena.Reset();
    AddRows(begin, end);
    slide.begin = begin;
    slide.middle = begin + 1;
    slide.end = end;
    suffix_count = FANOUT;
    return;
  }

  const auto follows =
    begin >= slide.middle && begin - slide.middle < suffix_count;
  suffix_count = follows ? std::min(2 * suffix_count, MAX_SUFFIXES) : FANOUT;

  suffix_cursor->Seek(begin);
  const auto rows = gstate.Rows(*suffix_cursor);
  auto middle = std::min(std::min(begin + suffix_count, rows.end), end);
  if (middle < end && begin < middle - middle % FANOUT) {
    middle -= middle % FANOUT;
  }
  kernels.suffixes(borrower, rows, begin, middle, slide.suffixes);

  kernels.initialize(slide.rest, 1);
  arena.Reset();
  if (gstate.HasNodes(begin, end)) {
    AddRange(middle, end);
  } else {
    AddRows(middle, end);
  }

  slide.begin = begin;
  slide.middle = middle;
  slide.end = end;
}

void WindowFrameSlider::Evaluate(const idx_t* begins, const idx_t* ends,
                                 const idx_t count) {
  slide.frame_begins = begins;
  slide.frame_ends = ends;
  slide.frame_count = count;
  for (idx_t frame = 0;;) {
    frame = kernels.slide(borrower, gstate.Rows(*rest_cursor), slide, frame);
    if (frame == count) {
      return;
    }
    const auto begin = begins[frame];
    const auto end = ends[frame];
    if (begin - slide.begin < slide.middle - slide.begin && end >= slide.end) {
      AddRows(slide.end, end);
      slide.end = end;
    } else {
      Restart(begin, end);
    }
    SeekRest(std::min(end, rest_cursor->Count() - 1));
  }
}

void WindowFrameSlider::Evaluate(const idx_t* begins, const idx_t* ends,
                                 const idx_t count,
                                 AggregateFinalizeData& finalize) {
  slide.finalize = finalize;
  Evaluate(begins, ends, count);
}

void WindowFrameSlider::Evaluate(const idx_t* begins, const idx_t* ends,
                                 const idx_t count, data_ptr_t targets,
                                 AggregateInputData& target_input) {
  slide.targets = targets;
  slide.target_input = target_input;
  Evaluate(begins, ends, count);
}

class WindowSlidingLocalState : public WindowAggregatorLocalState {
 public:
  explicit WindowSlidingLocalState(ExecutionContext& context)
    : WindowAggregatorLocalState(context),
      arena(BufferAllocator::Get(context.client)) {}

  void Evaluate(const WindowSlidingGlobalState& gstate, const DataChunk& bounds,
                Vector& result, idx_t count, idx_t row_idx);

 private:
  void EvaluateParts(const WindowSlidingGlobalState& gstate,
                     const DataChunk& bounds, Vector& result, idx_t count,
                     idx_t row_idx);
  WindowFrameSlider& Slider(const WindowSlidingGlobalState& gstate, idx_t part);

  std::array<std::unique_ptr<WindowFrameSlider>, 3> sliders;
  ArenaAllocator arena;
  std::array<idx_t, STANDARD_VECTOR_SIZE> part_begins;
  std::array<idx_t, STANDARD_VECTOR_SIZE> part_ends;
  std::unique_ptr<data_t[]> targets;
  std::unique_ptr<Vector> target_pointers;
};

WindowFrameSlider& WindowSlidingLocalState::Slider(
  const WindowSlidingGlobalState& gstate, const idx_t part) {
  auto& slider = sliders[part];
  if (!slider) {
    slider = std::make_unique<WindowFrameSlider>(gstate, *cursor);
  }
  return *slider;
}

void WindowSlidingLocalState::Evaluate(const WindowSlidingGlobalState& gstate,
                                       const DataChunk& bounds, Vector& result,
                                       const idx_t count, const idx_t row_idx) {
  arena.Reset();
  if (gstate.aggregator.exclude_mode != WindowExcludeMode::NO_OTHER) {
    EvaluateParts(gstate, bounds, result, count, row_idx);
    return;
  }
  result.SetVectorType(VectorType::FLAT_VECTOR);
  AggregateFinalizeInputData finalize_input(gstate.aggr, arena);
  AggregateFinalizeData finalize(result, finalize_input, count);
  Slider(gstate, 0).Evaluate(
    FlatVector::GetData<const idx_t>(bounds.data[FRAME_BEGIN]),
    FlatVector::GetData<const idx_t>(bounds.data[FRAME_END]), count, finalize);
}

void WindowSlidingLocalState::EvaluateParts(
  const WindowSlidingGlobalState& gstate, const DataChunk& bounds,
  Vector& result, const idx_t count, const idx_t row_idx) {
  if (!target_pointers) {
    const auto state_size = gstate.aggregator.state_size;
    targets = std::make_unique_for_overwrite<data_t[]>(STANDARD_VECTOR_SIZE *
                                                       state_size);
    target_pointers = std::make_unique<Vector>(LogicalType::POINTER);
    auto pointers = FlatVector::GetDataMutable<data_ptr_t>(*target_pointers);
    for (idx_t i = 0; i < STANDARD_VECTOR_SIZE; ++i) {
      pointers[i] = targets.get() + i * state_size;
    }
  }
  gstate.kernels.initialize(targets.get(), count);

  const auto begins =
    FlatVector::GetData<const idx_t>(bounds.data[FRAME_BEGIN]);
  const auto ends = FlatVector::GetData<const idx_t>(bounds.data[FRAME_END]);
  const auto peer_begins =
    FlatVector::GetData<const idx_t>(bounds.data[PEER_BEGIN]);
  const auto peer_ends =
    FlatVector::GetData<const idx_t>(bounds.data[PEER_END]);
  const auto exclude_mode = gstate.aggregator.exclude_mode;

  AggregateInputData target_input(gstate.aggr, arena);
  const auto evaluate = [&](const idx_t part) {
    Slider(gstate, part)
      .Evaluate(part_begins.data(), part_ends.data(), count, targets.get(),
                target_input);
  };
  for (idx_t i = 0; i < count; ++i) {
    part_begins[i] = begins[i];
    part_ends[i] = std::min(
      ends[i], exclude_mode == WindowExcludeMode::CURRENT_ROW ? row_idx + i
                                                              : peer_begins[i]);
  }
  evaluate(0);
  if (exclude_mode == WindowExcludeMode::TIES) {
    for (idx_t i = 0; i < count; ++i) {
      part_begins[i] = std::max(begins[i], row_idx + i);
      part_ends[i] = std::min(ends[i], row_idx + i + 1);
    }
    evaluate(1);
  }
  for (idx_t i = 0; i < count; ++i) {
    part_begins[i] =
      std::max(begins[i], exclude_mode == WindowExcludeMode::CURRENT_ROW
                            ? row_idx + i + 1
                            : peer_ends[i]);
    part_ends[i] = ends[i];
  }
  evaluate(2);

  AggregateFinalizeInputData finalize_input(gstate.aggr, arena);
  gstate.aggr.function.GetStateFinalizeCallback()(
    *target_pointers, finalize_input, result, count, 0);
}

bool WindowSlidingAggregator::CanAggregate(const BoundWindowExpression& wexpr,
                                           const WindowAggregationMode mode) {
  if (!wexpr.AggregateFunction() ||
      !wexpr.AggregateFunction()->GetFrameKernels()) {
    return false;
  }
  return mode < WindowAggregationMode::COMBINE && !wexpr.Distinct() &&
         wexpr.ArgOrders().empty();
}

std::unique_ptr<GlobalSinkState> WindowSlidingAggregator::GetGlobalState(
  ClientContext& client, idx_t group_count,
  const ValidityMask& partition_mask) const {
  return std::make_unique<WindowSlidingGlobalState>(client, *this, group_count,
                                                    partition_mask);
}

std::unique_ptr<LocalSinkState> WindowSlidingAggregator::GetLocalState(
  ExecutionContext& context, const GlobalSinkState& gstate) const {
  return std::make_unique<WindowSlidingLocalState>(context);
}

void WindowSlidingAggregator::Finalize(ExecutionContext& context,
                                       CollectionPtr collection,
                                       const FrameStats& stats,
                                       OperatorSinkInput& sink) {
  WindowAggregator::Finalize(context, collection, stats, sink);

  auto& gstate = downCast<WindowSlidingGlobalState>(sink.global_state);
  auto& lstate = downCast<WindowSlidingLocalState>(sink.local_state);
  const auto widest = std::min(stats[1].end - stats[0].begin + 1,
                               NumericCast<int64_t>(collection->size()));
  if (widest > int64_t(WindowSlidingGlobalState::MAX_SUFFIXES)) {
    gstate.Build(*lstate.cursor, lstate.allocator, idx_t(widest));
  }
}

void WindowSlidingAggregator::Evaluate(ExecutionContext& context,
                                       const DataChunk& bounds, Vector& result,
                                       idx_t count, idx_t row_idx,
                                       OperatorSinkInput& sink) const {
  const auto& gstate = downCast<WindowSlidingGlobalState>(sink.global_state);
  auto& lstate = downCast<WindowSlidingLocalState>(sink.local_state);
  lstate.Evaluate(gstate, bounds, result, count, row_idx);
}

}  // namespace duckdb
