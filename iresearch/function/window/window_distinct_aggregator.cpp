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

#include "iresearch/function/window/window_distinct_aggregator.hpp"

#include <absl/algorithm/container.h>
#include <absl/hash/hash.h>

#include <algorithm>
#include <array>
#include <bit>
#include <type_traits>

#include "iresearch/common/sorting/ordered_words.hpp"
#include "iresearch/execution/merge_sort_tree.hpp"
#include "iresearch/function/window/window_aggregate_states.hpp"
#include "iresearch/function/window/window_count_aggregator.hpp"
#include "iresearch/function/window/window_counted_rows.hpp"
#include "iresearch/function/window/window_index_sort.hpp"
#include "iresearch/function/window/window_tree_states.hpp"
#include "iresearch/parallel/shared_steps.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/expression/bound_window_expression.hpp"
#include "iresearch/utils/containers/free_memory.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/down_cast.hpp"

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

static bool IsConstant(const std::unique_ptr<Expression>& boundary) {
  return !boundary || boundary->IsFoldable();
}

WindowDistinctAggregator::WindowDistinctAggregator(
  const BoundWindowExpression& wexpr, WindowSharedExpressions& shared,
  ClientContext& context)
  : WindowAggregator(wexpr, shared),
    context(context),
    counts_links(WindowCountAggregator::IsCount(*wexpr.AggregateFunction()) &&
                 IsConstant(wexpr.StartExpr()) && IsConstant(wexpr.EndExpr())) {
}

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
  void Build(ClientContext& context,
             WindowDistinctAggregatorLocalState& ldastate);

 private:
  void BuildRuns(idx_t level_nr, idx_t begin, idx_t end, idx_t run_length,
                 WindowDistinctAggregatorLocalState& ldastate);

  WindowDistinctAggregatorGlobalState& gdastate;
};

class WindowDistinctSort final : public WindowIndexSort {
 public:
  WindowDistinctSort(ClientContext& client, const WindowAggregator& aggregator,
                     const idx_t count,
                     WindowDistinctAggregatorGlobalState& gdstate)
    : WindowIndexSort(client, Orders(aggregator.arg_types),
                      aggregator.child_idx, count, true),
      gdstate(gdstate) {}

 private:
  static std::vector<BoundOrderByNode> Orders(
    const std::vector<LogicalType>& arg_types) {
    std::vector<BoundOrderByNode> orders;
    orders.reserve(arg_types.size());
    for (const auto& type : arg_types) {
      orders.emplace_back(
        OrderType::ASCENDING, OrderByNullType::NULLS_FIRST,
        std::make_unique<BoundReferenceExpression>(type, orders.size()));
    }
    return orders;
  }

  void Allocate(idx_t) final {}
  void BuildBlocks(const Blocks& blocks) final;
  template<bool COUNTS_LINKS, typename E>
  void LinkRows(idx_t block_begin, idx_t block_end);

  WindowDistinctAggregatorGlobalState& gdstate;
};

class WindowDistinctAggregatorGlobalState : public WindowAggregatorGlobalState {
 public:
  using ZippedTuple = WindowDistinctSortTree::ZippedTuple;

  struct LinkedRows {
    idx_t first;
    idx_t last;
  };

  struct KeyRows {
    uint64_t key;
    LinkedRows rows;
  };

  using KeyRowsMap = irs::TrackedFlatHashMap<uint64_t, LinkedRows>;

  struct LinkRun {
    idx_t begin;
    KeyRowsMap linked;
    irs::TrackedVector<irs::TrackedVector<KeyRows>> partitions;
    bool values_differ = false;
  };

  WindowDistinctAggregatorGlobalState(
    ClientContext& context, const WindowDistinctAggregator& aggregator,
    idx_t group_count);

  LinkRun& AddRun(idx_t begin) const;
  void AddToRun(LinkRun& run, const uint64_t* keys,
                const SelectionVector& counted, idx_t count, idx_t input_idx,
                idx_t input_count) const;
  void LinkByKey();

  std::unique_ptr<WindowDistinctSort> sort;

  mutable irs::ScratchVector<idx_t> previous;
  mutable irs::ScratchVector<idx_t> next;
  const bool links_by_key;
  idx_t link_partitions;
  mutable irs::TrackedVector<std::unique_ptr<LinkRun>> link_runs;
  SharedSteps link_steps{LINK_STEPS};
  bool is_linked = false;

  //! The MST with the distinct back pointers
  WindowDistinctSortTree::ZippedTree zipped_tree;
  //! The merge sort tree for the aggregate.
  WindowDistinctSortTree merge_sort_tree;

  //! The actual window segment tree: an array of aggregate states that
  //! represent all the intermediate nodes
  WindowTreeStates levels_flat_native;
  //! For each level, the starting location in the levels_flat_native array
  std::vector<idx_t> levels_flat_start;

 private:
  static constexpr idx_t MAX_LINK_PARTITIONS = 4096;
  static constexpr idx_t MAX_MAP_KEYS = 16384;
  enum LinkStep : uint8_t {
    ORDER_RUNS,
    SPLIT_RUNS,
    LINK_RUNS,
    LINK_STEPS,
  };

  void Link(KeyRowsMap& linked, uint64_t key, LinkedRows rows) const;
  void AddToPartition(LinkRun& run, uint64_t key, LinkedRows rows) const;
  void Split(LinkRun& run) const;
};

WindowDistinctAggregatorGlobalState::WindowDistinctAggregatorGlobalState(
  ClientContext& client, const WindowDistinctAggregator& aggregator,
  idx_t group_count)
  : WindowAggregatorGlobalState(client, aggregator,
                                aggregator.counts_links ? 0 : group_count),
    links_by_key(aggregator.counts_links &&
                 irs::OrderedWordsOf(aggregator.arg_types[0].InternalType()) ==
                   1),
    link_partitions(std::bit_ceil(
      std::clamp<idx_t>(group_count / MAX_MAP_KEYS, 1, MAX_LINK_PARTITIONS))),
    merge_sort_tree(*this),
    levels_flat_native(client, aggr) {
  if (aggregator.counts_links) {
    previous = irs::ScratchVector<idx_t>(group_count, Allocator::Get(client));
    next = irs::ScratchVector<idx_t>(group_count, Allocator::Get(client));
  }
  if (links_by_key) {
    return;
  }

  // 1:  functionComputePrevIdcs(𝑖𝑛)
  // 2:    sorted <- []
  // We sort the aggregate arguments and use the partition index as a
  // tie-breaker.
  sort = std::make_unique<WindowDistinctSort>(client, aggregator, group_count,
                                              *this);
  if (aggregator.counts_links) {
    return;
  }

  // 6:  prevIdcs <- []
  // 7:  prevIdcs[0] <- "-"
  const auto threads = TaskScheduler::QueryThreads(client);
  zipped_tree.Allocate(group_count, threads, Allocator::Get(client));

  // compute space required to store aggregation states of merge sort tree
  // this is one aggregate state per entry per level
  idx_t internal_nodes = 0;
  levels_flat_start.push_back(internal_nodes);
  for (idx_t level_nr = 0; level_nr < zipped_tree.tree.size(); ++level_nr) {
    internal_nodes += zipped_tree.tree[level_nr].first.size();
    levels_flat_start.push_back(internal_nodes);
  }
  levels_flat_native.Allocate(internal_nodes);

  merge_sort_tree.AllocateLike(zipped_tree, threads);
}

WindowDistinctAggregatorGlobalState::LinkRun&
WindowDistinctAggregatorGlobalState::AddRun(const idx_t begin) const {
  auto run = std::make_unique<LinkRun>();
  run->begin = begin;
  absl::MutexLock guard(lock);
  return *link_runs.emplace_back(std::move(run));
}

void WindowDistinctAggregatorGlobalState::Link(KeyRowsMap& linked,
                                               const uint64_t key,
                                               const LinkedRows rows) const {
  const auto [it, inserted] = linked.try_emplace(key, rows);
  if (!inserted) {
    auto& last = it->second.last;
    previous[rows.first] = last + 1;
    next[last] = rows.first;
    last = rows.last;
  }
}

void WindowDistinctAggregatorGlobalState::AddToPartition(
  LinkRun& run, const uint64_t key, const LinkedRows rows) const {
  const auto partition = (absl::HashOf(key) >> 48) & (link_partitions - 1);
  run.partitions[partition].emplace_back(key, rows);
}

void WindowDistinctAggregatorGlobalState::Split(LinkRun& run) const {
  run.partitions.resize(link_partitions);
  for (const auto& [key, rows] : run.linked) {
    AddToPartition(run, key, rows);
  }
  run.linked.clear();
}

void WindowDistinctAggregatorGlobalState::AddToRun(
  LinkRun& run, const uint64_t* keys, const SelectionVector& counted,
  const idx_t count, const idx_t input_idx, const idx_t input_count) const {
  for (idx_t i = 0; i < count; ++i) {
    const auto row = counted.get_index(i);
    const LinkedRows rows{input_idx + row, input_idx + row};
    if (run.values_differ) {
      AddToPartition(run, keys[row], rows);
    } else {
      Link(run.linked, keys[row], rows);
    }
  }
  if (run.linked.size() > MAX_MAP_KEYS) {
    run.values_differ =
      input_idx + input_count - run.begin < 2 * run.linked.size();
    Split(run);
  }
}

void WindowDistinctAggregatorGlobalState::LinkByKey() {
  link_steps.Run(ORDER_RUNS, 1, [&](idx_t) {
    absl::c_sort(link_runs, [](const auto& lhs, const auto& rhs) {
      return lhs->begin < rhs->begin;
    });
    if (absl::c_any_of(link_runs, [](const auto& run) {
          return !run->partitions.empty();
        })) {
      return;
    }
    is_linked = link_runs.size() == 1;
    idx_t keys = 0;
    for (const auto& run : link_runs) {
      keys += run->linked.size();
    }
    link_partitions = std::bit_ceil(
      std::min<idx_t>(keys / STANDARD_VECTOR_SIZE, link_runs.size()));
  });
  if (is_linked) {
    return;
  }
  link_steps.Run(SPLIT_RUNS, link_runs.size(),
                 [&](const idx_t run) { Split(*link_runs[run]); });
  link_steps.Run(LINK_RUNS, link_partitions, [&](const idx_t partition) {
    KeyRowsMap linked;
    for (const auto& run : link_runs) {
      for (const auto& [key, rows] : run->partitions[partition]) {
        Link(linked, key, rows);
      }
      irs::containers::FreeMemory(run->partitions[partition]);
    }
  });
}

class WindowDistinctAggregatorLocalState : public WindowAggregatorLocalState {
 public:
  WindowDistinctAggregatorLocalState(
    ExecutionContext& context,
    const WindowDistinctAggregatorGlobalState& aggregator);

  ~WindowDistinctAggregatorLocalState() override { statef.Destroy(); }

  void Sink(ExecutionContext& context, DataChunk& coll_chunk, idx_t input_idx,
            optional_ptr<SelectionVector> filter_sel, idx_t filtered,
            InterruptState& interrupt);
  void Finalize(ExecutionContext& context, WindowAggregatorGlobalState& gastate,
                CollectionPtr collection) override;
  void Evaluate(ExecutionContext& context,
                const WindowDistinctAggregatorGlobalState& gdstate,
                const DataChunk& bounds, Vector& result, idx_t count,
                idx_t row_idx);
  void CountLinks(const DataChunk& bounds, Vector& result, idx_t count);

  //! Thread-local sorting data
  std::optional<WindowIndexSort::Local> local_sort;
  optional_ptr<WindowDistinctAggregatorGlobalState::LinkRun> link_run;
  //! Thread-local tree aggregation
  Vector update_v;
  Vector source_v;
  Vector target_v;
  DataChunk leaves;
  SelectionVector sel;

 protected:
  //! Flush the accumulated intermediate states into the result states
  void FlushStates();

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
  idx_t flush_count;
  //! The frame boundaries, used for the window functions
  SubFrames frames;

  SelectionVector counted;
  FrameBounds frame;
  int64_t distinct_count = 0;
};

WindowDistinctAggregatorLocalState::WindowDistinctAggregatorLocalState(
  ExecutionContext& context, const WindowDistinctAggregatorGlobalState& gdstate)
  : WindowAggregatorLocalState(context),
    update_v(LogicalType::POINTER),
    source_v(LogicalType::POINTER),
    target_v(LogicalType::POINTER),
    gdstate(gdstate),
    statef(context.client, gdstate.aggr),
    statep(LogicalType::POINTER),
    statel(LogicalType::POINTER),
    flush_count(0) {
  InitSubFrames(frames, gdstate.aggregator.exclude_mode);

  if (gdstate.sort) {
    local_sort.emplace(context, *gdstate.sort);
  }
  if (!gdstate.previous.empty()) {
    counted.Initialize(STANDARD_VECTOR_SIZE);
  }
}

std::unique_ptr<GlobalSinkState> WindowDistinctAggregator::GetGlobalState(
  ClientContext& context, idx_t group_count,
  const ValidityMask& partition_mask) const {
  return std::make_unique<WindowDistinctAggregatorGlobalState>(context, *this,
                                                               group_count);
}

void WindowDistinctAggregator::Sink(ExecutionContext& context,
                                    DataChunk& sink_chunk,
                                    DataChunk& coll_chunk, idx_t input_idx,
                                    optional_ptr<SelectionVector> filter_sel,
                                    idx_t filtered, OperatorSinkInput& sink) {
  if (!counts_links) {
    WindowAggregator::Sink(context, sink_chunk, coll_chunk, input_idx,
                           filter_sel, filtered, sink);

    // To handle FILTER clauses we make the missing elements
    // point to themselves so they won't be counted.
    auto& prev_idcs =
      downCast<WindowDistinctAggregatorGlobalState>(sink.global_state)
        .zipped_tree.LowestLevel();
    for (auto i = input_idx; i < input_idx + coll_chunk.size(); ++i) {
      prev_idcs[i] = {i + 1, i};
    }
  }

  auto& ldstate =
    downCast<WindowDistinctAggregatorLocalState>(sink.local_state);
  ldstate.Sink(context, coll_chunk, input_idx, filter_sel, filtered,
               sink.interrupt_state);
}

void WindowDistinctAggregatorLocalState::Sink(
  ExecutionContext& context, DataChunk& coll_chunk, const idx_t input_idx,
  optional_ptr<SelectionVector> filter_sel, idx_t filtered,
  InterruptState& interrupt) {
  if (!gdstate.previous.empty()) {
    const auto count = coll_chunk.size();
    auto& argument = coll_chunk.data[gdstate.aggregator.child_idx[0]];
    WindowCountedRows rows(count, filter_sel, filtered);
    rows.KeepValid(argument);
    const auto previous = gdstate.previous.data() + input_idx;
    const auto next = gdstate.next.data() + input_idx;
    for (idx_t i = 0; i < count; ++i) {
      const auto counts = rows.Counts(i);
      previous[i] = counts ? 0 : input_idx + i + 1;
      next[i] = counts ? DConstants::INVALID_INDEX : 0;
    }
    filtered = rows.Select(counted);
    filter_sel = &counted;

    if (gdstate.links_by_key) {
      if (!link_run) {
        link_run = gdstate.AddRun(input_idx);
      }
      std::array<uint64_t, STANDARD_VECTOR_SIZE> keys;
      irs::OrderedWords(argument, count, keys.data());
      gdstate.AddToRun(*link_run, keys.data(), counted, filtered, input_idx,
                       count);
      return;
    }
  }

  // 3:   for i <- 0 to in.size do
  // 4:     sorted[i] <- (in[i], i)
  local_sort->Sink(context, coll_chunk, input_idx, filter_sel, filtered,
                   interrupt);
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
  if (gdsink.links_by_key) {
    gdsink.LinkByKey();
  } else {
    // 5: Sort sorted lexicographically increasing
    gdsink.sort->Finalize(context, sink.interrupt_state);
  }
  if (!counts_links) {
    gdsink.zipped_tree.Build(context.client);
    gdsink.merge_sort_tree.Build(context.client, ldstate);
  }

  ++gdsink.finalized;
}

void WindowDistinctSort::BuildBlocks(const Blocks& blocks) {
  ResolveIndex([&]<typename E> {
    irs::Resolve(!gdstate.previous.empty(), [&]<bool COUNTS_LINKS> {
      LinkRows<COUNTS_LINKS, E>(blocks.begin, blocks.end);
    });
  });
}

template<bool COUNTS_LINKS, typename E>
void WindowDistinctSort::LinkRows(const idx_t block_begin,
                                  const idx_t block_end) {
  using ZippedTuple = WindowDistinctSortTree::ZippedTuple;
  const auto links = [&] {
    if constexpr (COUNTS_LINKS) {
      return gdstate.previous.data();
    } else {
      return gdstate.zipped_tree.LowestLevel().data();
    }
  }();

  // Setting up the first row is a bit tricky - we have to scan the first value
  // ourselves
  idx_t prev_i = 0;
  WindowCollectionChunkScanner scanner(*sorted, {IndexColumn()},
                                       block_begin ? block_begin - 1 : 0);
  if (!scanner.Scan()) {
    return;
  }
  const auto scanned = FlatVector::GetData<E>(scanner.chunk.data[0]);
  if (block_begin) {
    // Move to the to end of the previous block
    // so we can record the comparison result for the first row
    prev_i = scanned[scanner.chunk.size() - 1];
  } else {
    // First block, so set up initial sentinel
    prev_i = scanned[0];
    if constexpr (!COUNTS_LINKS) {
      links[prev_i] = ZippedTuple(0, prev_i);
    }
  }

  // 8:  for i <- 1 to in.size do
  WindowDeltaScanner(
    *sorted, block_begin, block_end, columns, order_idx.size(),
    [&](const idx_t row_idx, DataChunk& prev, DataChunk& curr,
        const idx_t ndistinct, SelectionVector& distinct,
        const SelectionVector& matching) {
      const auto count = std::min<idx_t>(prev.size(), curr.size());

      // The input index has probably been sliced.
      auto input_idx = curr.data.back().Values<E>();

      const auto nmatch = count - ndistinct;
      // 9:  if sorted[i].first == sorted[i-1].first then
      // 10:    prevIdcs[i] <- sorted[i-1].second
      for (idx_t j = 0; j < nmatch; ++j) {
        auto scan_idx = matching.get_index(j);
        const idx_t i = input_idx[scan_idx].GetValueUnsafe();
        const idx_t second =
          scan_idx ? input_idx[scan_idx - 1].GetValueUnsafe() : prev_i;
        if constexpr (COUNTS_LINKS) {
          links[i] = second + 1;
          gdstate.next[second] = i;
        } else {
          links[i] = ZippedTuple(second + 1, i);
        }
      }
      // 11:  else
      // 12:    prevIdcs[i] <- "-"
      if constexpr (!COUNTS_LINKS) {
        for (idx_t j = 0; j < ndistinct; ++j) {
          const idx_t i = input_idx[distinct.get_index(j)].GetValueUnsafe();
          links[i] = ZippedTuple(0, i);
        }
      }

      // Remember the last input_idx of this chunk.
      prev_i = input_idx[count - 1].GetValueUnsafe();
    });

  // 13:  return prevIdcs
}

void WindowDistinctSortTree::AllocateLike(const ZippedTree& zipped_tree,
                                          const idx_t threads) {
  tree.reserve(zipped_tree.tree.size());
  for (const auto& level : zipped_tree.tree) {
    tree.emplace_back(Elements(level.first.size(), level.first.get_allocator()),
                      Offsets());
  }
  PrepareBuild(tree.size() + 2, threads);
}

void WindowDistinctSortTree::Build(
  ClientContext& context, WindowDistinctAggregatorLocalState& ldastate) {
  gdastate.levels_flat_native.Initialize(*steps, tree.size() + 1);

  // Fan in parent levels until we are at the top
  // Note that we don't build the top layer as that would just be all the data.
  SDB_PARK_ONCE_ON_FAILURE("pause_window_tree_build");
  VisitRuns<false>(0, [&](const idx_t level_nr, const idx_t begin,
                          const idx_t end, const idx_t run_length) {
    context.InterruptCheck();
    BuildRuns(level_nr, begin, end, run_length, ldastate);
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
  const idx_t level_nr, const idx_t begin, const idx_t end,
  const idx_t run_length, WindowDistinctAggregatorLocalState& ldastate) {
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
  auto& level = tree[level_nr].first;

  idx_t nupdate = 0;
  idx_t ncombine = 0;
  const auto flush = [&] {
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

  idx_t levels_flat_offset = level_nr * zipped_level.size() + begin;
  for (auto i = begin; i < end; i += run_length) {
    data_ptr_t prev_state = nullptr;
    const auto next_limit = std::min(end, i + run_length);
    for (auto j = i; j < next_limit; ++j) {
      // Initialise the next aggregate
      auto curr_state = levels_flat_native.GetStatePtr(levels_flat_offset++);

      // Update this state (if it matches)
      const auto [prev_idx, update_idx] = zipped_level[j];
      level[j] = prev_idx;
      if (prev_idx < i + 1) {
        if (!cursor.RowIsVisible(update_idx)) {
          // Flush if we have to move the cursor
          flush();

          // Move the update into range.
          cursor.Seek(update_idx);
        }

        updates[nupdate] = curr_state;
        // input_idx
        sel[nupdate] = cursor.RowOffset(update_idx);
        ++nupdate;
      }

      // Merge the previous state (if any)
      if (prev_state) {
        sources[ncombine] = prev_state;
        targets[ncombine] = curr_state;
        ++ncombine;
      }
      prev_state = curr_state;

      // Flush the states if one is maxed out.
      if (std::max<idx_t>(ncombine, nupdate) >= STANDARD_VECTOR_SIZE) {
        flush();
      }
    }
  }

  // Flush any remaining states
  flush();
}

void WindowDistinctAggregatorLocalState::FlushStates() {
  if (!flush_count) {
    return;
  }

  const auto& aggr = gdstate.aggr;
  AggregateInputData aggr_input_data(aggr, allocator);
  statel.Verify();
  aggr.function.GetStateCombineCallback()(statel, statep, aggr_input_data,
                                          flush_count);

  flush_count = 0;
}

void WindowDistinctAggregatorLocalState::CountLinks(const DataChunk& bounds,
                                                    Vector& result,
                                                    const idx_t count) {
  const auto begins =
    FlatVector::GetData<const idx_t>(bounds.data[FRAME_BEGIN]);
  const auto ends = FlatVector::GetData<const idx_t>(bounds.data[FRAME_END]);
  const auto previous = gdstate.previous.data();
  const auto next = gdstate.next.data();
  auto results = FlatVector::GetDataMutable<int64_t>(result);
  for (idx_t i = 0; i < count; ++i) {
    const auto begin = begins[i];
    const auto end = std::max(ends[i], begin);
    if (begin < frame.start || begin >= frame.end || end < frame.end) {
      frame = FrameBounds(begin, begin);
      distinct_count = 0;
    }
    for (; frame.end < end; ++frame.end) {
      distinct_count += previous[frame.end] <= frame.start;
    }
    for (; frame.start < begin; ++frame.start) {
      distinct_count -= next[frame.start] >= frame.end;
    }
    results[i] = distinct_count;
  }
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

      // TODO: Extend AggregateLowerBound to handle subframes, just like
      // SelectNth.
      const auto lower = frames[0].start;
      const auto upper = frames[0].end;
      merge_sort_tree.AggregateLowerBound(
        lower, upper, lower + 1,
        [&](idx_t level, const idx_t run_begin, const idx_t run_pos) {
          if (run_pos != run_begin) {
            // Find the source aggregate
            // Buffer a merge of the indicated state into the current state
            const auto agg_idx = gdstate.levels_flat_start[level] + run_pos - 1;
            const auto running_agg = levels_flat_native.GetStatePtr(agg_idx);
            pdata[flush_count] = agg_state;
            ldata[flush_count++] = running_agg;
            if (flush_count >= STANDARD_VECTOR_SIZE) {
              FlushStates();
            }
          }
        });
    });

  // Flush the final states
  FlushStates();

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
  if (counts_links) {
    ldstate.CountLinks(bounds, result, count);
    return;
  }
  ldstate.Evaluate(context, gdstate, bounds, result, count, row_idx);
}

}  // namespace duckdb
