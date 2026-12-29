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

#include "server/execution/window/window.hpp"

#include <absl/strings/str_join.h>
#include <absl/synchronization/mutex.h>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/sort/strategy.hpp"
#include "server/execution/staged_source.hpp"
#include "server/function/window/aggregate.hpp"
#include "server/function/window/executor.hpp"
#include "server/function/window/shared_expressions.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/expression/window.hpp"

namespace duckdb {

// Global sink state
class WindowGlobalSinkState;

enum class WindowGroupStage : uint8_t {
  SORT,
  MATERIALIZE,
  MASK,
  SINK,
  FINALIZE,
  GETDATA,
  DONE,
};

class WindowHashGroup {
 public:
  using HashGroupPtr = std::unique_ptr<ColumnDataCollection>;
  using OrderMasks = irs::containers::FlatHashMap<idx_t, ValidityMask>;
  using ExecutorGlobalStatePtr = std::unique_ptr<GlobalSinkState>;
  using ExecutorGlobalStates = std::vector<ExecutorGlobalStatePtr>;
  using ExecutorLocalStatePtr = std::unique_ptr<LocalSinkState>;
  using ExecutorLocalStates = std::vector<ExecutorLocalStatePtr>;
  using ThreadLocalStates = std::vector<ExecutorLocalStates>;
  using ScannerPtr = std::unique_ptr<WindowCollectionChunkScanner>;
  using ChunkRow = SortStrategy::ChunkRow;

  WindowHashGroup(WindowGlobalSinkState& gsink, const ChunkRow& chunk_row,
                  idx_t bin_idx, idx_t batch_base);

  void AllocateMasks();
  void ComputeMasks(const idx_t begin_idx, const idx_t end_idx);

  ExecutorGlobalStates& GetGlobalStates(ClientContext& client);

  // Scan all of the chunks, starting at a given point
  ScannerPtr GetScanner(const idx_t begin_idx) const;
  void UpdateScanner(ScannerPtr& scanner, idx_t begin_idx) const;

  //! The shared global state from sinking
  WindowGlobalSinkState& gsink;
  //! The hash partition data
  HashGroupPtr rows;
  //! The size of the group
  idx_t count = 0;
  //! The number of blocks in the group
  idx_t blocks;
  std::vector<idx_t> partition_begins;
  //! The partition boundary mask
  ValidityMask partition_mask;
  //! The order boundary mask (maps sort column END to mask)
  OrderMasks order_masks;
  //! The fully materialised data collection
  std::unique_ptr<WindowCollection> collection;
  //! The function global states for this hash group
  ExecutorGlobalStates gestates;
  //! Executor local states, one per task of a stage
  ThreadLocalStates thread_states;

  //! The sink bin (so we can find the bin within the sink state)
  const idx_t bin_idx;
  //! Single threading lock
  absl::Mutex lock;
  //! Count of finished MATERIALIZE tasks
  std::atomic<idx_t> materialized = 0;
  //! The output ordering batch index this hash group starts at
  const idx_t batch_base;
};

class WindowGlobalSinkState : public GlobalSinkState {
 public:
  using GlobalStatePtr = std::unique_ptr<GlobalSinkState>;
  using ExecutorPtr = std::unique_ptr<WindowExecutor>;
  using Executors = std::vector<ExecutorPtr>;

  WindowGlobalSinkState(const PhysicalWindow& op, ClientContext& context);

  //! Parent operator
  const PhysicalWindow& op;
  //! Client context
  ClientContext& client;
  //! The partitioned sunk data
  std::unique_ptr<SortStrategy> sort_strategy;
  //! The partitioned sunk data. With partitioning there may be more than one
  absl::Mutex lock;
  GlobalStatePtr strategy_sink;
  MonotonicProgress sink_progress;
  //! The execution functions
  Executors executors;
  //! The shared expressions library
  WindowSharedExpressions shared;
  std::vector<column_t> collected_ids;

  bool SupportsReuse() const override { return true; }

  void Reset(ClientContext& context) override {
    // The sort strategy, executors, and shared expression layout are
    // iteration-invariant. Only the sort sink holds per-iteration materialized
    // data, so replace that while preserving the setup.
    strategy_sink = sort_strategy->GetGlobalSinkState(context);
    sink_progress.Reset();
    GlobalSinkState::Reset(context);
  }
};

// Per-thread sink state
class WindowLocalSinkState : public LocalSinkState {
 public:
  using GlobalStatePtr = optional_ptr<GlobalSinkState>;
  using LocalStatePtr = std::unique_ptr<LocalSinkState>;

  WindowLocalSinkState(ExecutionContext& context,
                       const WindowGlobalSinkState& gstate)
    : local_group(gstate.sort_strategy->GetLocalSinkState(context)) {}

  LocalStatePtr local_group;

  bool SupportsReuse() const override { return true; }

  void Reset(ExecutionContext& context, GlobalSinkState& gstate_p) override {
    auto& gstate = downCast<WindowGlobalSinkState>(gstate_p);
    local_group = gstate.sort_strategy->GetLocalSinkState(context);
  }
};

// this implements a sorted window functions variant
PhysicalWindow::PhysicalWindow(
  PhysicalPlan& physical_plan, std::vector<LogicalType> types,
  std::vector<std::unique_ptr<Expression>> select_list_p,
  idx_t estimated_cardinality, std::vector<column_t> partitions)
  : PhysicalOperator(physical_plan, TYPE, std::move(types),
                     estimated_cardinality),
    select_list(std::move(select_list_p)),
    order_idx(0),
    is_order_dependent(false),
    partition_info(std::move(partitions)) {
  idx_t max_orders = 0;
  for (idx_t i = 0; i < select_list.size(); ++i) {
    auto& expr = select_list[i];
    D_ASSERT(expr->GetExpressionClass() == ExpressionClass::BOUND_WINDOW);
    auto& bound_window = downCast<BoundWindowExpression>(*expr);
    if (bound_window.Partitions().empty() && bound_window.OrderBy().empty()) {
      is_order_dependent = true;
    }

    if (bound_window.OrderBy().size() > max_orders) {
      order_idx = i;
      max_orders = bound_window.OrderBy().size();
    }
  }
}

PhysicalWindow::PhysicalWindow(
  PhysicalPlan& physical_plan, std::vector<LogicalType> types,
  std::vector<std::unique_ptr<Expression>> select_list,
  idx_t estimated_cardinality)
  : PhysicalWindow(physical_plan, std::move(types), std::move(select_list),
                   estimated_cardinality, std::vector<column_t>()) {}

static std::unique_ptr<WindowExecutor> WindowExecutorFactory(
  BoundWindowExpression& wexpr, ClientContext& client,
  WindowSharedExpressions& shared) {
  if (wexpr.GetExpressionType() == ExpressionType::WINDOW_AGGREGATE) {
    return std::make_unique<WindowAggregateExecutor>(wexpr, client, shared);
  } else {
    if (!wexpr.WindowFunction().get()) {
      throw InternalException(
        "Window expression type %s",
        ExpressionTypeToString(wexpr.GetExpressionType()));
    }
    return std::make_unique<WindowExecutor>(wexpr, shared);
  }
}

WindowGlobalSinkState::WindowGlobalSinkState(const PhysicalWindow& op,
                                             ClientContext& client)
  : op(op), client(client) {
  D_ASSERT(op.select_list[op.order_idx]->GetExpressionClass() ==
           ExpressionClass::BOUND_WINDOW);
  auto& wexpr = downCast<BoundWindowExpression>(*op.select_list[op.order_idx]);

  for (idx_t expr_idx = 0; expr_idx < op.select_list.size(); ++expr_idx) {
    D_ASSERT(op.select_list[expr_idx]->GetExpressionClass() ==
             ExpressionClass::BOUND_WINDOW);
    auto& wexpr = downCast<BoundWindowExpression>(*op.select_list[expr_idx]);
    auto wexec = WindowExecutorFactory(wexpr, client, shared);
    executors.emplace_back(std::move(wexec));
  }

  sort_strategy = SortStrategy::ForWindow(
    client, wexpr.Partitions(), wexpr.OrderBy(),
    op.children[0].get().GetTypes(), wexpr.PartitionsStats(), op.partition_info,
    op.estimated_cardinality);
  strategy_sink = sort_strategy->GetGlobalSinkState(client);

  for (const auto& expr :
       WindowSharedExpressions::GetSortedExpressions(shared.coll_shared)) {
    if (expr->GetExpressionClass() != ExpressionClass::BOUND_REF) {
      collected_ids.clear();
      break;
    }
    collected_ids.emplace_back(
      sort_strategy
        ->scan_ids[downCast<BoundReferenceExpression>(*expr).Index()]);
  }
}

OperatorPartitionInfo PhysicalWindow::RequiredPartitionInfo() const {
  if (!partition_info.AnyRequired()) {
    return PhysicalOperator::RequiredPartitionInfo();
  }

  return partition_info;
}

//===--------------------------------------------------------------------===//
// NextBatch
//===--------------------------------------------------------------------===//
SinkNextBatchType PhysicalWindow::NextBatch(
  ExecutionContext& context, OperatorSinkNextBatchInput& batch) const {
  // Transfer the partition key (if any) to the strategy state
  auto& gstate = downCast<WindowGlobalSinkState>(batch.global_state);
  auto& lstate = downCast<WindowLocalSinkState>(batch.local_state);
  lstate.local_group->partition_info.batch_index =
    lstate.partition_info.batch_index;
  lstate.local_group->partition_info.partition_data =
    lstate.partition_info.partition_data;

  OperatorSinkNextBatchInput child_batch{
    *gstate.strategy_sink, *lstate.local_group, batch.interrupt_state};
  return gstate.sort_strategy->NextBatch(context, child_batch);
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
SinkResultType PhysicalWindow::Sink(ExecutionContext& context, DataChunk& chunk,
                                    OperatorSinkInput& sink) const {
  auto& gstate = downCast<WindowGlobalSinkState>(sink.global_state);
  auto& lstate = downCast<WindowLocalSinkState>(sink.local_state);

  OperatorSinkInput hsink{*gstate.strategy_sink, *lstate.local_group,
                          sink.interrupt_state};
  return gstate.sort_strategy->Sink(context, chunk, hsink);
}

//===--------------------------------------------------------------------===//
// Combine
//===--------------------------------------------------------------------===//
SinkCombineResultType PhysicalWindow::Combine(
  ExecutionContext& context, OperatorSinkCombineInput& combine) const {
  auto& gstate = downCast<WindowGlobalSinkState>(combine.global_state);
  auto& lstate = downCast<WindowLocalSinkState>(combine.local_state);

  OperatorSinkCombineInput hcombine{*gstate.strategy_sink, *lstate.local_group,
                                    combine.interrupt_state};
  return gstate.sort_strategy->Combine(context, hcombine);
}

std::unique_ptr<LocalSinkState> PhysicalWindow::GetLocalSinkState(
  ExecutionContext& context) const {
  auto& gstate = downCast<WindowGlobalSinkState>(*sink_state);
  return std::make_unique<WindowLocalSinkState>(context, gstate);
}

std::unique_ptr<GlobalSinkState> PhysicalWindow::GetGlobalSinkState(
  ClientContext& client) const {
  return std::make_unique<WindowGlobalSinkState>(*this, client);
}

SinkFinalizeType PhysicalWindow::Finalize(
  Pipeline& pipeline, Event& event, ClientContext& client,
  OperatorSinkFinalizeInput& input) const {
  auto& gsink = downCast<WindowGlobalSinkState>(input.global_state);
  auto& sort_strategy = *gsink.sort_strategy;
  absl::MutexLock sinks_guard(gsink.lock);

  OperatorSinkFinalizeInput hfinalize{*gsink.strategy_sink,
                                      input.interrupt_state};
  return sort_strategy.Finalize(client, hfinalize);
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
class WindowGlobalSourceState
  : public StagedGlobalSourceState<WindowGroupStage> {
 public:
  WindowGlobalSourceState(ClientContext& client, WindowGlobalSinkState& gsink);

  //! Context for executing computations
  ClientContext& client;
  //! All the sunk data
  WindowGlobalSinkState& gsink;
  //! The hashed sort global source states for delayed sorting
  std::unique_ptr<GlobalSourceState> hashed_source;
  //! The sorted hash groups
  std::vector<std::unique_ptr<WindowHashGroup>> window_hash_groups;

 protected:
  static constexpr idx_t TASKS_PER_THREAD = 4;

  void StageFinished(const Task& last) final {
    if (last.stage == WindowGroupStage::GETDATA) {
      window_hash_groups[last.group].reset();
    }
  }
};

WindowGlobalSourceState::WindowGlobalSourceState(ClientContext& client,
                                                 WindowGlobalSinkState& gsink)
  : client(client),
    gsink(gsink),
    hashed_source(
      gsink.sort_strategy->GetGlobalSourceState(client, *gsink.strategy_sink)) {
  const auto& chunk_rows = gsink.sort_strategy->GetChunkRows(*hashed_source);

  idx_t max_blocks = 0;
  idx_t total_blocks = 0;
  idx_t total_rows = 0;
  for (idx_t bin_idx = 0; bin_idx < chunk_rows.size(); ++bin_idx) {
    const auto& chunk_row = chunk_rows[bin_idx];
    if (!chunk_row.chunks) {
      continue;
    }
    window_hash_groups.push_back(
      std::make_unique<WindowHashGroup>(gsink, chunk_row, bin_idx, total_rows));
    max_blocks = std::max(max_blocks, chunk_row.chunks);
    total_blocks += chunk_row.chunks;
    total_rows += chunk_row.count;
  }
  if (window_hash_groups.empty()) {
    return;
  }

  // Schedule the largest group on as many threads as possible
  const auto threads = TaskScheduler::QueryThreads(client);
  const auto blocks_per_task =
    std::max<idx_t>(irs::math::DivCeil64(max_blocks, threads),
                    total_blocks / (threads * TASKS_PER_THREAD));

  std::vector<Group> groups;
  groups.reserve(window_hash_groups.size());
  for (const auto& window_hash_group : window_hash_groups) {
    const auto blocks = window_hash_group->blocks;
    const auto task_count = irs::math::DivCeil64(blocks, blocks_per_task);
    window_hash_group->thread_states.resize(task_count);
    groups.push_back({.size = blocks});
    groups.back().tasks.fill(task_count);
  }
  tasks = Tasks{groups};
}

WindowHashGroup::WindowHashGroup(WindowGlobalSinkState& gsink,
                                 const ChunkRow& chunk_row, idx_t bin_idx,
                                 idx_t batch_base)
  : gsink(gsink),
    count(chunk_row.count),
    blocks(chunk_row.chunks),
    bin_idx(bin_idx),
    batch_base(batch_base) {
  // There are three types of partitions:
  // 1. No partition (no sorting)
  // 2. One partition (sorting, but no hashing)
  // 3. Multiple partitions (sorting and hashing)

  // Set up the collection for any fully materialised data
  const auto& shared =
    WindowSharedExpressions::GetSortedExpressions(gsink.shared.coll_shared);
  std::vector<LogicalType> types;
  for (auto& expr : shared) {
    types.emplace_back(expr->GetReturnType());
  }
  auto& buffer_manager = BufferManager::GetBufferManager(gsink.client);
  collection = std::make_unique<WindowCollection>(buffer_manager, count, types);
}

std::unique_ptr<WindowCollectionChunkScanner> WindowHashGroup::GetScanner(
  const idx_t begin_idx) const {
  if (!rows) {
    return nullptr;
  }

  auto& scan_ids = gsink.sort_strategy->scan_ids;
  return std::make_unique<WindowCollectionChunkScanner>(*rows, scan_ids,
                                                        begin_idx);
}

void WindowHashGroup::UpdateScanner(ScannerPtr& scanner,
                                    idx_t begin_idx) const {
  if (!scanner || &scanner->collection != rows.get()) {
    scanner.reset();
    scanner = GetScanner(begin_idx);
  } else {
    scanner->Seek(begin_idx);
  }
}

void WindowHashGroup::AllocateMasks() {
  // Single-threaded building as this is mostly memory allocation
  absl::MutexLock gestate_guard(lock);
  if (partition_mask.IsMaskSet()) {
    return;
  }

  // Allocate masks inside the lock
  const auto initialize = [&](ValidityMask& mask) {
    mask.InitializeInvalid(count);
    mask.SetValidUnsafe(0);
    for (const auto begin : partition_begins) {
      mask.SetValidUnsafe(begin);
    }
  };
  initialize(partition_mask);

  // All masks refer to the shared sort's partition columns, including duplicate
  // expressions.
  const auto& sort_expr =
    downCast<BoundWindowExpression>(*gsink.op.select_list[gsink.op.order_idx]);
  const auto order_begin = gsink.op.partition_info.RequiresPartitionColumns()
                             ? 0
                             : sort_expr.Partitions().size();
  const auto& executors = gsink.executors;
  for (auto& wexec : executors) {
    auto& wexpr = wexec->wexpr;
    if (!WindowBoundariesState::RequiresPeers(wexpr)) {
      continue;
    }

    auto& order_mask = order_masks[order_begin + wexpr.OrderBy().size()];
    if (order_mask.IsMaskSet()) {
      continue;
    }
    initialize(order_mask);
  }
}

void WindowHashGroup::ComputeMasks(const idx_t block_begin,
                                   const idx_t block_end) {
  D_ASSERT(count > 0);

  AllocateMasks();

  // If we are not sorting, then only the partition boundaries are needed.
  const auto& wexpr =
    downCast<BoundWindowExpression>(*gsink.op.select_list[gsink.op.order_idx]);

  // Set up the partition compare structs
  const auto order_begin = gsink.op.partition_info.RequiresPartitionColumns()
                             ? 0
                             : wexpr.Partitions().size();
  auto order_end = order_begin;
  for (auto& order_mask : order_masks) {
    order_end = std::max<idx_t>(order_end, order_mask.first);
  }
  const auto scan_begin = partition_begins.empty() ? 0 : order_begin;
  if (order_end == scan_begin) {
    return;
  }

  // Set up the order data structures
  auto& collection = *rows;
  const auto& sort_ids = gsink.sort_strategy->sort_ids;
  const std::vector<column_t> scan_cols(
    sort_ids.begin() + NumericCast<int64_t>(scan_begin),
    sort_ids.begin() + NumericCast<int64_t>(order_end));
  const auto key_count = order_begin - scan_begin;
  WindowCollectionChunkScanner scanner(collection, scan_cols, block_begin);
  const WindowStartMarker marker(scanner, block_begin, block_end);
  irs::containers::NodeHashMap<idx_t, DataChunk> prefixes;
  for (auto& order_mask : order_masks) {
    D_ASSERT(order_mask.first >= order_begin);
    auto order_type =
      scanner.PrefixStructType(order_mask.first - scan_begin, key_count);
    auto& keys = prefixes[order_mask.first];
    // We can't use InitializeEmpty here because it doesn't set up all of the
    // STRUCT internals...
    keys.Initialize(collection.GetAllocator(), {order_type, order_type});
  }

  WindowDeltaScanner(
    collection, block_begin, block_end, scan_cols, key_count,
    [&](const idx_t row_idx, DataChunk& prev, DataChunk& curr,
        const idx_t ndistinct, SelectionVector& distinct,
        const SelectionVector& matching) {
      const auto count = std::min<idx_t>(prev.size(), curr.size());

      // Process the partition boundaries
      const auto partition_start = [&](const idx_t i) IRS_FORCE_INLINE {
        return distinct.get_index(i);
      };
      marker.Mark(partition_mask, row_idx, count, ndistinct, partition_start);
      for (auto& order_mask : order_masks) {
        marker.Mark(order_mask.second, row_idx, count, ndistinct,
                    partition_start);
      }

      // Process the peers with each partition
      const auto nmatch = count - ndistinct;
      if (!nmatch) {
        return;
      }

      for (auto& order_mask : order_masks) {
        // If there are no order columns, then all the partition elements are
        // peers and we are done
        if (order_begin == order_mask.first) {
          continue;
        }
        auto& prefix = prefixes[order_mask.first];
        prefix.Reset();
        auto& order_prev = prefix.data[0];
        auto& order_curr = prefix.data[1];
        const auto prefix_end = order_mask.first - scan_begin;
        scanner.ReferenceStructColumns(prev, order_prev, prefix_end, key_count);
        scanner.ReferenceStructColumns(curr, order_curr, prefix_end, key_count);
        if (ndistinct) {
          prefix.Slice(matching, nmatch);
        } else {
          prefix.SetChildCardinality(nmatch);
        }
        const auto m = VectorOperations::DistinctFrom(
          order_curr, order_prev, nullptr, nmatch, &distinct, nullptr);
        marker.Mark(order_mask.second, row_idx, count, m,
                    [&](const idx_t i) IRS_FORCE_INLINE {
                      return matching.get_index(distinct.get_index(i));
                    });
      }
    });
}

// Per-thread scan state
class WindowLocalSourceState : public StagedLocalSourceState<WindowGroupStage> {
 public:
  explicit WindowLocalSourceState(WindowGlobalSourceState& gsource);

  void StartTask();
  bool ExecuteTask(ExecutionContext& context, DataChunk& chunk,
                   InterruptState& interrupt);
  // The scanner may be referencing sort blocks in the hash group
  void FinishTask() { scanner.reset(); }

  //! The shared source state
  WindowGlobalSourceState& gsource;
  //! The current batch index (for output reordering)
  idx_t batch_index;
  //! The current source being processed
  optional_ptr<WindowHashGroup> window_hash_group;
  idx_t begin_block = 0;
  idx_t end_block = 0;
  idx_t block = 0;
  //! The scan cursor
  std::unique_ptr<WindowCollectionChunkScanner> scanner;
  //! Buffer for window results
  DataChunk output_chunk;

 protected:
  //! Sort the partition
  void Sort(ExecutionContext& context, InterruptState& interrupt);
  //! Materialize the sorted run
  void Materialize(ExecutionContext& context, InterruptState& interrupt);
  //! Sink tuples into function global states
  void Sink(ExecutionContext& context, InterruptState& interrupt);
  //! Post process function global state construction
  void Finalize(ExecutionContext& context, InterruptState& interrupt);
  //! Get a chunk by evaluating functions
  void GetData(ExecutionContext& context, DataChunk& chunk,
               InterruptState& interrupt);

  //! Storage and evaluation for the fully materialised data
  std::unique_ptr<WindowBuilder> builder;
  ExpressionExecutor coll_exec;
  DataChunk coll_chunk;

  //! Storage and evaluation for chunks used in the sink/build phase
  ExpressionExecutor sink_exec;
  DataChunk sink_chunk;

  //! Storage and evaluation for chunks used in the evaluate phase
  ExpressionExecutor eval_exec;
  DataChunk eval_chunk;
};

void WindowLocalSourceState::Sort(ExecutionContext& context,
                                  InterruptState& interrupt) {
  auto& gsink = gsource.gsink;
  auto& sort_strategy = *gsink.sort_strategy;
  OperatorSinkFinalizeInput finalize{*gsink.strategy_sink, interrupt};
  sort_strategy.SortColumnData(context, window_hash_group->bin_idx, finalize);
}

void WindowLocalSourceState::Materialize(ExecutionContext& context,
                                         InterruptState& interrupt) {
  auto unused = std::make_unique<LocalSourceState>();
  auto& hashed_source = gsource.hashed_source;
  OperatorSourceInput source{*hashed_source, *unused, interrupt};
  auto& gsink = gsource.gsink;
  auto& sort_strategy = *gsink.sort_strategy;
  sort_strategy.MaterializeColumnData(context, window_hash_group->bin_idx,
                                      source);

  // The column data can be read only once, so the last task reads it
  if (++window_hash_group->materialized !=
      window_hash_group->thread_states.size()) {
    return;
  }
  auto& rows = window_hash_group->rows;
  rows = sort_strategy.GetColumnData(window_hash_group->bin_idx, source);
  D_ASSERT(rows->ChunkCount() >= window_hash_group->blocks);
  window_hash_group->blocks = rows->ChunkCount();
  window_hash_group->partition_begins =
    sort_strategy.GetPartitionBegins(window_hash_group->bin_idx, source);
  if (!gsink.collected_ids.empty()) {
    window_hash_group->collection->Reference(*rows, gsink.collected_ids);
  }
}

WindowHashGroup::ExecutorGlobalStates& WindowHashGroup::GetGlobalStates(
  ClientContext& client) {
  // Single-threaded building as this is mostly memory allocation
  absl::MutexLock gestate_guard(lock);
  const auto& executors = gsink.executors;
  if (gestates.size() == executors.size()) {
    return gestates;
  }

  // These can be large so we defer building them until we are ready.
  const auto& sort_expr =
    downCast<BoundWindowExpression>(*gsink.op.select_list[gsink.op.order_idx]);
  const auto order_begin = gsink.op.partition_info.RequiresPartitionColumns()
                             ? 0
                             : sort_expr.Partitions().size();
  for (auto& wexec : executors) {
    auto& wexpr = wexec->wexpr;
    auto& order_mask = order_masks[order_begin + wexpr.OrderBy().size()];
    gestates.emplace_back(
      wexec->GetGlobalState(client, count, partition_mask, order_mask));
  }

  return gestates;
}

void WindowLocalSourceState::Sink(ExecutionContext& context,
                                  InterruptState& interrupt) {
  auto& gsink = gsource.gsink;
  const auto& executors = gsink.executors;

  // Create the global state for each function
  // These can be large so we defer building them until we are ready.
  auto& gestates = window_hash_group->GetGlobalStates(context.client);

  // Set up the local states
  auto& local_states = window_hash_group->thread_states[task->index];
  for (idx_t w = 0; w < executors.size(); ++w) {
    local_states.emplace_back(
      executors[w]->GetLocalState(context, *gestates[w]));
  }

  // First pass over the input without flushing
  scanner = window_hash_group->GetScanner(block);
  for (; block < end_block; ++block) {
    const idx_t input_idx = scanner->Scanned();
    if (!scanner->Scan()) {
      break;
    }
    auto& input_chunk = scanner->chunk;

    // Compute fully materialised expressions
    if (coll_chunk.data.empty()) {
      coll_chunk.SetChildCardinality(input_chunk.size());
    } else {
      coll_chunk.Reset();
      coll_exec.Execute(input_chunk, coll_chunk);
      auto collection = window_hash_group->collection.get();
      if (collection->IsReference()) {
        collection->RecordNulls(coll_chunk);
      } else {
        if (!builder || &builder->collection != collection) {
          builder = std::make_unique<WindowBuilder>(*collection);
        }
        builder->Sink(coll_chunk, input_idx);
      }
    }

    // Compute sink expressions
    if (sink_chunk.data.empty()) {
      sink_chunk.SetChildCardinality(input_chunk.size());
    } else {
      sink_chunk.Reset();
      sink_exec.Execute(input_chunk, sink_chunk);
    }

    for (idx_t w = 0; w < executors.size(); ++w) {
      OperatorSinkInput sink{*gestates[w], *local_states[w], interrupt};
      executors[w]->Sink(context, sink_chunk, coll_chunk, input_idx, sink);
    }
  }
  scanner.reset();
}

void WindowLocalSourceState::Finalize(ExecutionContext& context,
                                      InterruptState& interrupt) {
  // First finalize the collection (so the executors can use it)
  auto& gsink = gsource.gsink;
  window_hash_group->collection->Combine(gsink.shared.coll_validity);
  window_hash_group->collection->CopyValidity(
    task->index, window_hash_group->thread_states.size());

  // Finalize all the executors.
  // Parallel finalisation is handled internally by the executor,
  // and should not return until all threads have completed work.
  const auto& executors = gsink.executors;
  auto& gestates = window_hash_group->gestates;
  auto& local_states = window_hash_group->thread_states[task->index];
  for (idx_t w = 0; w < executors.size(); ++w) {
    OperatorSinkInput sink{*gestates[w], *local_states[w], interrupt};
    executors[w]->Finalize(context, window_hash_group->collection, sink);
  }
}

WindowLocalSourceState::WindowLocalSourceState(WindowGlobalSourceState& gsource)
  : gsource(gsource),
    batch_index(0),
    coll_exec(gsource.client),
    sink_exec(gsource.client),
    eval_exec(gsource.client) {
  auto& gsink = gsource.gsink;

  std::vector<LogicalType> output_types;
  for (auto& wexec : gsink.executors) {
    auto& wexpr = wexec->wexpr;
    output_types.emplace_back(wexpr.GetReturnType());
  }
  output_chunk.Initialize(gsource.client, output_types);

  auto& shared = gsink.shared;
  shared.PrepareCollection(coll_exec, coll_chunk);
  shared.PrepareSink(sink_exec, sink_chunk);
  shared.PrepareEvaluate(eval_exec, eval_chunk);
}

void WindowLocalSourceState::StartTask() {
  window_hash_group = gsource.window_hash_groups[task->group].get();
  const auto blocks = window_hash_group->blocks;
  const auto task_count = window_hash_group->thread_states.size();
  begin_block = task->index * blocks / task_count;
  end_block = (task->index + 1) * blocks / task_count;
  block = begin_block;
}

bool WindowLocalSourceState::ExecuteTask(ExecutionContext& context,
                                         DataChunk& result,
                                         InterruptState& interrupt) {
  switch (task->stage) {
    case WindowGroupStage::SORT:
      Sort(context, interrupt);
      return false;
    case WindowGroupStage::MATERIALIZE:
      Materialize(context, interrupt);
      return false;
    case WindowGroupStage::MASK:
      window_hash_group->ComputeMasks(block, end_block);
      return false;
    case WindowGroupStage::SINK:
      Sink(context, interrupt);
      return false;
    case WindowGroupStage::FINALIZE:
      Finalize(context, interrupt);
      return false;
    case WindowGroupStage::GETDATA:
      GetData(context, result, interrupt);
      return block < end_block;
    case WindowGroupStage::DONE:
      break;
  }
  SDB_UNREACHABLE();
}

void WindowLocalSourceState::GetData(ExecutionContext& context,
                                     DataChunk& result,
                                     InterruptState& interrupt) {
  window_hash_group->UpdateScanner(scanner, block);
  batch_index = window_hash_group->batch_base + block;

  const auto position = scanner->Scanned();
  auto& input_chunk = scanner->chunk;
  scanner->Scan();

  const auto& executors = gsource.gsink.executors;
  auto& gestates = window_hash_group->gestates;
  auto& local_states = window_hash_group->thread_states[task->index];
  if (eval_chunk.data.empty()) {
    eval_chunk.SetChildCardinality(input_chunk.size());
  } else {
    eval_chunk.Reset();
    eval_exec.Execute(input_chunk, eval_chunk);
  }
  output_chunk.Reset();
  for (idx_t expr_idx = 0; expr_idx < executors.size(); ++expr_idx) {
    auto& executor = *executors[expr_idx];
    auto& result = output_chunk.data[expr_idx];
    OperatorSinkInput sink{*gestates[expr_idx], *local_states[expr_idx],
                           interrupt};
    executor.Evaluate(context, position, eval_chunk, result, sink,
                      input_chunk.size());
  }
  output_chunk.Verify();

  idx_t out_idx = 0;
  // input_chunk's cardinality is authoritative (its column buffers may still be
  // a larger, stale capacity), so set the result cardinality explicitly here -
  // before the references below alias input_chunk's/output_chunk's buffers.
  result.SetChildCardinality(input_chunk.size());
  for (idx_t col_idx = 0; col_idx < input_chunk.ColumnCount(); col_idx++) {
    result.data[out_idx++].Reference(input_chunk.data[col_idx]);
  }
  for (idx_t col_idx = 0; col_idx < output_chunk.ColumnCount(); col_idx++) {
    result.data[out_idx++].Reference(output_chunk.data[col_idx]);
  }

  // Move to the next chunk
  ++block;
  task_progress.Update(gsource.task_progress, block - begin_block,
                       end_block - begin_block);

  result.Verify();
}

std::unique_ptr<LocalSourceState> PhysicalWindow::GetLocalSourceState(
  ExecutionContext& context, GlobalSourceState& gsource_p) const {
  auto& gsource = downCast<WindowGlobalSourceState>(gsource_p);
  return std::make_unique<WindowLocalSourceState>(gsource);
}

std::unique_ptr<GlobalSourceState> PhysicalWindow::GetGlobalSourceState(
  ClientContext& client) const {
  auto& gsink = downCast<WindowGlobalSinkState>(*sink_state);
  return std::make_unique<WindowGlobalSourceState>(client, gsink);
}

bool PhysicalWindow::SupportsPartitioning(
  const OperatorPartitionInfo& partition_info) const {
  if (partition_info.RequiresPartitionColumns()) {
    return false;
  }
  // We can only preserve order for single partitioning
  // or work stealing causes out of order batch numbers
  auto& wexpr = downCast<BoundWindowExpression>(*select_list[order_idx]);
  return wexpr.Partitions().empty();  // NOLINT
}

OrderPreservationType PhysicalWindow::SourceOrder() const {
  auto& wexpr = downCast<BoundWindowExpression>(*select_list[order_idx]);
  if (!wexpr.Partitions().empty()) {
    // if we have partitions the window order is not defined
    return OrderPreservationType::NO_ORDER;
  }
  // without partitions we can maintain order
  if (wexpr.OrderBy().empty()) {
    // if we have no orders we maintain insertion order
    return OrderPreservationType::INSERTION_ORDER;
  }
  // otherwise we can maintain the fixed order
  return OrderPreservationType::FIXED_ORDER;
}

ProgressData PhysicalWindow::GetSinkProgress(
  ClientContext&, GlobalSinkState& gstate,
  const ProgressData source_progress) const {
  auto& gsink = downCast<WindowGlobalSinkState>(gstate);
  const absl::MutexLock guard(gsink.lock);
  return gsink.sink_progress.Update(gsink.sort_strategy->GetSinkProgress(
    *gsink.strategy_sink, source_progress));
}

ProgressData PhysicalWindow::GetProgress(ClientContext& client,
                                         GlobalSourceState& gsource_p) const {
  return downCast<WindowGlobalSourceState>(gsource_p).GetProgress();
}

OperatorPartitionData PhysicalWindow::GetPartitionData(
  ExecutionContext& context, DataChunk& chunk, GlobalSourceState& gstate_p,
  LocalSourceState& lstate_p,
  const OperatorPartitionInfo& partition_info) const {
  if (partition_info.RequiresPartitionColumns()) {
    throw InternalException(
      "PhysicalWindow::GetPartitionData: partition columns not supported");
  }
  auto& lstate = downCast<WindowLocalSourceState>(lstate_p);
  return OperatorPartitionData(lstate.batch_index);
}

SourceResultType PhysicalWindow::GetDataInternal(
  ExecutionContext& context, DataChunk& chunk,
  OperatorSourceInput& source) const {
  auto& gsource = downCast<WindowGlobalSourceState>(source.global_state);
  auto& lsource = downCast<WindowLocalSourceState>(source.local_state);
  return gsource.GetData(context, chunk, lsource, source.interrupt_state);
}

InsertionOrderPreservingMap<std::string> PhysicalWindow::ParamsToString()
  const {
  InsertionOrderPreservingMap<std::string> result;
  result["Projections"] =
    absl::StrJoin(select_list, "\n", ExpressionNameFormatter());
  SetEstimatedCardinality(result, estimated_cardinality);
  return result;
}

}  // namespace duckdb
