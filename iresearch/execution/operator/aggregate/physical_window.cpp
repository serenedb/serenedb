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

#include "iresearch/execution/operator/aggregate/physical_window.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/common/sorting/sort_strategy.hpp"
#include "iresearch/common/types/row/tuple_data_collection.hpp"
#include "iresearch/common/types/row/tuple_data_iterator.hpp"
#include "iresearch/function/window/window_aggregate_function.hpp"
#include "iresearch/function/window/window_executor.hpp"
#include "iresearch/function/window/window_shared_expressions.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/expression/bound_window_expression.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

// Global sink state
class WindowGlobalSinkState;

enum WindowGroupStage : uint8_t {
  SORT,
  MATERIALIZE,
  MASK,
  SINK,
  FINALIZE,
  GETDATA,
  DONE,
};

struct WindowSourceTask {
  WindowSourceTask() {}

  WindowGroupStage stage = WindowGroupStage::DONE;
  //! The hash group
  idx_t group_idx = 0;
  //! The thread index (for local state)
  idx_t thread_idx = 0;
  //! The first block index count
  idx_t begin_idx = 0;
  //! The end block index count
  idx_t end_idx = 0;
};

class WindowHashGroup {
 public:
  using HashGroupPtr = std::unique_ptr<ColumnDataCollection>;
  using OrderMasks = irs::containers::NodeHashMap<idx_t, ValidityMask>;
  using ExecutorGlobalStatePtr = std::unique_ptr<GlobalSinkState>;
  using ExecutorGlobalStates = std::vector<ExecutorGlobalStatePtr>;
  using ExecutorLocalStatePtr = std::unique_ptr<LocalSinkState>;
  using ExecutorLocalStates = std::vector<ExecutorLocalStatePtr>;
  using ThreadLocalStates = std::vector<ExecutorLocalStates>;
  using Task = WindowSourceTask;
  using TaskPtr = optional_ptr<Task>;
  using ScannerPtr = std::unique_ptr<WindowCollectionChunkScanner>;
  using ChunkRow = SortStrategy::ChunkRow;

  template<typename T>
  static T BinValue(T n, T val) {
    return ((n + (val - 1)) / val);
  }

  WindowHashGroup(WindowGlobalSinkState& gsink, const ChunkRow& chunk_row,
                  idx_t group_idx, idx_t bin_idx);

  void AllocateMasks();
  void ComputeMasks(const idx_t begin_idx, const idx_t end_idx);

  ExecutorGlobalStates& GetGlobalStates(ClientContext& client);

  //! The number of chunks in the group
  inline idx_t ChunkCount() const { return blocks; }

  // The total number of tasks we will execute per thread
  inline idx_t GetTaskCount() const {
    return GetThreadCount() *
           (uint8_t(WindowGroupStage::DONE) - uint8_t(WindowGroupStage::SORT));
  }
  // The total number of threads we will use
  inline idx_t GetThreadCount() const { return group_threads; }
  // Set up the task parameters
  idx_t InitTasks(idx_t per_thread);

  // Scan all of the chunks, starting at a given point
  ScannerPtr GetScanner(const idx_t begin_idx) const;
  void UpdateScanner(ScannerPtr& scanner, idx_t begin_idx) const;

  // The processing stage for this group
  WindowGroupStage GetStage() const { return stage; }

  bool TryPrepareNextStage(const WindowGroupStage finished) {
    if (finished == WindowGroupStage::GETDATA || finished != GetStage()) {
      return false;
    }
    absl::MutexLock prepare_guard(lock);
    switch (stage.load()) {
      case WindowGroupStage::SORT:
        if (sorted == blocks) {
          stage = WindowGroupStage::MATERIALIZE;
          return true;
        }
        return false;
      case WindowGroupStage::MATERIALIZE:
        if (materialized == blocks && rows.get()) {
          stage = WindowGroupStage::MASK;
          return true;
        }
        return false;
      case WindowGroupStage::MASK:
        if (masked == blocks) {
          stage = WindowGroupStage::SINK;
          return true;
        }
        return false;
      case WindowGroupStage::SINK:
        // Gate on blocks (not rows): every SINK task must have completed before
        // FINALIZE can run, otherwise a FINALIZE task can read a
        // thread_states[thread_idx] entry that the matching SINK task hasn't
        // initialised yet.
        if (sunk == blocks) {
          stage = WindowGroupStage::FINALIZE;
          return true;
        }
        return false;
      case WindowGroupStage::FINALIZE:
        if (finalized == blocks) {
          stage = WindowGroupStage::GETDATA;
          return true;
        }
        return false;
      case WindowGroupStage::GETDATA:
      case WindowGroupStage::DONE:
        return false;
    }

    // Stop Linux whinging about control flow...
    return true;
  }

  bool TryNextTask(Task& task) {
    if (next_task >= GetTaskCount()) {
      return false;
    }
    const auto group_stage = GetStage();
    const auto group_threads = GetThreadCount();
    task.stage = WindowGroupStage(next_task / group_threads);
    if (task.stage == group_stage) {
      task.thread_idx = next_task % group_threads;
      task.group_idx = group_idx;
      task.begin_idx = task.thread_idx * per_thread;
      task.end_idx = std::min<idx_t>(task.begin_idx + per_thread, ChunkCount());
      ++next_task;
      return true;
    }

    return false;
  }

  //! The shared global state from sinking
  WindowGlobalSinkState& gsink;
  //! The hash partition data
  HashGroupPtr rows;
  //! The size of the group
  idx_t count = 0;
  //! The number of blocks in the group
  idx_t blocks = 0;
  std::vector<idx_t> partition_begins;
  //! The partition boundary mask
  ValidityMask partition_mask;
  //! The order boundary mask (maps sort column END to mask)
  OrderMasks order_masks;
  //! The fully materialised data collection
  std::unique_ptr<WindowCollection> collection;
  //! The processing stage for this group
  std::atomic<WindowGroupStage> stage;
  //! The function global states for this hash group
  ExecutorGlobalStates gestates;
  //! Executor local states, one per thread
  ThreadLocalStates thread_states;

  //! The global group number (so we can find the task
  const idx_t group_idx;
  //! The sink bin (so we can find the bin within the sink state)
  const idx_t bin_idx;
  //! Single threading lock
  absl::Mutex lock;
  //! The the number of blocks per thread.
  idx_t per_thread = 0;
  //! The the number of blocks per thread.
  idx_t group_threads = 0;
  //! The next task to process
  idx_t next_task = 0;
  //! Count of sorted run blocks
  std::atomic<idx_t> sorted;
  //! Count of materialized run blocks
  std::atomic<idx_t> materialized;
  //! Count of masked blocks
  std::atomic<idx_t> masked;
  //! Count of sunk blocks (one per completed SINK task block, not per row)
  std::atomic<idx_t> sunk;
  //! Count of finalized blocks
  std::atomic<idx_t> finalized;
  //! Count of completed tasks
  std::atomic<idx_t> completed;
  //! The output ordering batch index this hash group starts at
  idx_t batch_base;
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
  //! The number of sunk rows (for progress)
  std::atomic<idx_t> count;
  //! Keeps the sink progress monotonic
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
    count = 0;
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
  : op(op), client(client), count(0) {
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

  sort_strategy = SortStrategy::Factory(
    client, wexpr.Partitions(), wexpr.OrderBy(),
    op.children[0].get().GetTypes(), wexpr.PartitionsStats(), op.partition_info,
    op.estimated_cardinality, false, true);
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
  gstate.count += chunk.size();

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

ProgressData PhysicalWindow::GetSinkProgress(
  ClientContext& context, GlobalSinkState& gstate,
  const ProgressData source_progress) const {
  auto& gsink = downCast<WindowGlobalSinkState>(gstate);
  auto progress = source_progress;
  absl::MutexLock sinks_guard(gsink.lock);
  progress.Add(gsink.sort_strategy->GetSinkProgress(
    context, *gsink.strategy_sink, progress));
  return gsink.sink_progress.Update(progress);
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
class WindowGlobalSourceState : public GlobalSourceState {
 public:
  using GlobalStatePtr = std::unique_ptr<GlobalSourceState>;
  using WindowHashGroupPtr = std::unique_ptr<WindowHashGroup>;
  using ScannerPtr = std::unique_ptr<TupleDataChunkIterator>;
  using Task = WindowSourceTask;
  using TaskPtr = optional_ptr<Task>;
  using PartitionBlock = std::pair<idx_t, idx_t>;

  WindowGlobalSourceState(ClientContext& context_p,
                          WindowGlobalSinkState& gsink_p);

  //! Are there any more tasks?
  bool HasMoreTasks() const { return !stopped && started < total_tasks; }
  bool HasUnfinishedTasks() const { return !stopped && finished < total_tasks; }
  SourceResultType AssignTask(TaskPtr& task, Task& task_local,
                              const InterruptState& interrupt);

  //! Context for executing computations
  ClientContext& client;
  //! All the sunk data
  WindowGlobalSinkState& gsink;
  //! The hashed sort global source states for delayed sorting
  GlobalStatePtr hashed_source;
  //! The sorted hash groups
  std::vector<WindowHashGroupPtr> window_hash_groups;
  //! The total number of blocks to process;
  idx_t total_blocks = 0;
  //! The sorted list of (blocks, group_idx) pairs
  std::vector<PartitionBlock> partition_blocks;
  std::vector<idx_t> open_groups;
  //! The number of started tasks
  std::atomic<idx_t> next_group;
  //! The number of local states
  std::atomic<idx_t> locals;
  //! The total number of tasks
  idx_t total_tasks = 0;
  //! The number of started tasks
  std::atomic<idx_t> started;
  //! The number of finished tasks
  std::atomic<idx_t> finished;
  //! Stop producing tasks
  std::atomic<bool> stopped;
  //! The number of tasks completed. This will combine both build and evaluate.
  std::atomic<idx_t> completed;

 public:
  idx_t MaxThreads() override { return total_blocks; }

 protected:
  static constexpr idx_t TASKS_PER_THREAD = 4;

  //! Build task list
  void CreateTaskList();
  //! Get the next task given the current state
  bool TryNextTask(TaskPtr& task, Task& task_local)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  //! Finish a task, handing over its hash group when that was the last one
  WindowHashGroupPtr FinishTask(TaskPtr task)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  idx_t OpenNextStage(TaskPtr task) ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
};

WindowGlobalSourceState::WindowGlobalSourceState(ClientContext& client,
                                                 WindowGlobalSinkState& gsink_p)
  : client(client),
    gsink(gsink_p),
    next_group(0),
    locals(0),
    started(0),
    finished(0),
    stopped(false),
    completed(0) {
  auto& sort_strategy = *gsink.sort_strategy;

  hashed_source =
    sort_strategy.GetGlobalSourceState(client, *gsink.strategy_sink);
  auto& hash_groups = sort_strategy.GetHashGroups(*hashed_source);

  for (idx_t bin_idx = 0; bin_idx < hash_groups.size(); ++bin_idx) {
    const auto block_count = hash_groups[bin_idx].chunks;
    if (!block_count) {
      continue;
    }

    const idx_t group_idx = window_hash_groups.size();
    auto window_hash_group = std::make_unique<WindowHashGroup>(
      gsink, hash_groups[bin_idx], group_idx, bin_idx);
    window_hash_group->batch_base = total_blocks;
    total_blocks += block_count;

    window_hash_groups.emplace_back(std::move(window_hash_group));
  }

  CreateTaskList();
}

void WindowGlobalSourceState::CreateTaskList() {
  //    Sort the groups from largest to smallest
  if (window_hash_groups.empty()) {
    return;
  }

  for (idx_t group_idx = 0; group_idx < window_hash_groups.size();
       ++group_idx) {
    auto& window_hash_group = window_hash_groups[group_idx];
    if (!window_hash_group) {
      continue;
    }
    partition_blocks.emplace_back(window_hash_group->blocks, group_idx);
  }
  absl::c_sort(partition_blocks, std::greater<PartitionBlock>());

  // Schedule the largest group on as many threads as possible
  const auto threads = TaskScheduler::QueryThreads(client);

  const auto& max_block = partition_blocks.front();
  const auto per_thread =
    std::max(WindowHashGroup::BinValue(max_block.first, threads),
             total_blocks / (threads * TASKS_PER_THREAD));
  if (!per_thread) {
    throw InternalException(
      "No blocks per thread! %ld threads, %ld groups, %ld blocks, %ld hash "
      "group",
      threads, partition_blocks.size(), max_block.first, max_block.second);
  }

  for (const auto& b : partition_blocks) {
    total_tasks += window_hash_groups[b.second]->InitTasks(per_thread);
  }
}

WindowHashGroup::WindowHashGroup(WindowGlobalSinkState& gsink,
                                 const ChunkRow& chunk_row, idx_t group_idx,
                                 idx_t bin_idx)
  : gsink(gsink),
    count(chunk_row.count),
    blocks(chunk_row.chunks),
    stage(WindowGroupStage::SORT),
    group_idx(group_idx),
    bin_idx(bin_idx),
    sorted(0),
    materialized(0),
    masked(0),
    sunk(0),
    finalized(0),
    completed(0),
    batch_base(0) {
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
    mask.Initialize(count);
    mask.SetAllInvalid(count);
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
  const auto own_begin =
    AlignValue<idx_t, ValidityMask::BITS_PER_VALUE>(scanner.Scanned());
  scanner.Seek(block_end);
  const auto own_end =
    AlignValueFloor<idx_t, ValidityMask::BITS_PER_VALUE>(scanner.Scanned());
  const auto set_starts = [](ValidityMask& mask, const bool shared,
                             const idx_t start_count, auto&& row_of) {
    irs::Resolve(shared, [&]<bool SHARED> IRS_FORCE_INLINE {
      for (idx_t i = 0; i < start_count; ++i) {
        idx_t entry_idx;
        idx_t shift;
        mask.GetEntryIndex(row_of(i), entry_idx, shift);
        auto& entry = mask.GetValidityEntryUnsafe(entry_idx);
        const auto start = validity_t(1) << shift;
        if constexpr (SHARED) {
          std::atomic_ref(entry).fetch_or(start, std::memory_order_relaxed);
        } else {
          entry |= start;
        }
      }
    });
  };
  irs::containers::NodeHashMap<idx_t, DataChunk> prefixes;
  for (auto& order_mask : order_masks) {
    D_ASSERT(order_mask.first >= order_begin);
    auto order_type =
      scanner.PrefixStructType(order_mask.first - scan_begin, key_count);
    std::vector<LogicalType> types(2, order_type);
    auto& keys = prefixes[order_mask.first];
    // We can't use InitializeEmpty here because it doesn't set up all of the
    // STRUCT internals...
    keys.Initialize(collection.GetAllocator(), types);
  }

  WindowDeltaScanner(
    collection, block_begin, block_end, scan_cols, key_count,
    [&](const idx_t row_idx, DataChunk& prev, DataChunk& curr,
        const idx_t ndistinct, SelectionVector& distinct,
        const SelectionVector& matching) {
      const auto count = std::min<idx_t>(prev.size(), curr.size());
      const auto shared = row_idx < own_begin || row_idx + count > own_end;

      // Process the partition boundaries
      const auto partition_start = [&](const idx_t i) IRS_FORCE_INLINE {
        return row_idx + distinct.get_index(i);
      };
      set_starts(partition_mask, shared, ndistinct, partition_start);
      for (auto& order_mask : order_masks) {
        set_starts(order_mask.second, shared, ndistinct, partition_start);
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
        set_starts(order_mask.second, shared, m,
                   [&](const idx_t i) IRS_FORCE_INLINE {
                     return row_idx + matching.get_index(distinct.get_index(i));
                   });
      }
    });
}

// Per-thread scan state
class WindowLocalSourceState : public LocalSourceState {
 public:
  using Task = WindowGlobalSourceState::Task;
  using TaskPtr = optional_ptr<Task>;

  explicit WindowLocalSourceState(WindowGlobalSourceState& gsource);

  void ReleaseLocalStates() {
    auto& local_states = window_hash_group->thread_states.at(task->thread_idx);
    local_states.clear();
  }

  //! Does the task have more work to do?
  bool TaskFinished() const {
    return !task || task->begin_idx == task->end_idx;
  }
  //! Assign the next task
  SourceResultType AssignTask(const InterruptState& interrupt);
  //! Execute a step in the current task
  void ExecuteTask(ExecutionContext& context, DataChunk& chunk,
                   InterruptState& interrupt);

  //! The shared source state
  WindowGlobalSourceState& gsource;
  //! The current batch index (for output reordering)
  idx_t batch_index;
  //! The task this thread is working on
  TaskPtr task;
  //! The task storage
  Task task_local;
  //! The current source being processed
  optional_ptr<WindowHashGroup> window_hash_group;
  //! The scan cursor
  std::unique_ptr<WindowCollectionChunkScanner> scanner;
  //! Buffer for window results
  DataChunk output_chunk;

 protected:
  //! Sort the partition
  void Sort(ExecutionContext& context, InterruptState& interrupt);
  //! Materialize the sorted run
  void Materialize(ExecutionContext& context, InterruptState& interrupt);
  //! Compute a mask range
  void Mask(ExecutionContext& context, InterruptState& interrupt);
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

idx_t WindowHashGroup::InitTasks(idx_t per_thread_p) {
  per_thread = per_thread_p;
  group_threads = BinValue(ChunkCount(), per_thread);
  thread_states.resize(GetThreadCount());

  return GetTaskCount();
}

void WindowLocalSourceState::Sort(ExecutionContext& context,
                                  InterruptState& interrupt) {
  D_ASSERT(task);
  D_ASSERT(task->stage == WindowGroupStage::SORT);

  auto& gsink = gsource.gsink;
  auto& sort_strategy = *gsink.sort_strategy;
  OperatorSinkFinalizeInput finalize{*gsink.strategy_sink, interrupt};
  sort_strategy.SortColumnData(context, window_hash_group->bin_idx, finalize);

  // Mark this range as done
  window_hash_group->sorted += (task->end_idx - task->begin_idx);
  task->begin_idx = task->end_idx;
}

void WindowLocalSourceState::Materialize(ExecutionContext& context,
                                         InterruptState& interrupt) {
  D_ASSERT(task);
  D_ASSERT(task->stage == WindowGroupStage::MATERIALIZE);

  auto unused = std::make_unique<LocalSourceState>();
  auto& hashed_source = gsource.hashed_source;
  OperatorSourceInput source{*hashed_source, *unused, interrupt};
  auto& gsink = gsource.gsink;
  auto& sort_strategy = *gsink.sort_strategy;
  sort_strategy.MaterializeColumnData(context, window_hash_group->bin_idx,
                                      source);

  // Mark this range as done
  window_hash_group->materialized += (task->end_idx - task->begin_idx);
  task->begin_idx = task->end_idx;

  // There is no good place to read the column data,
  // and if we do it twice we can split the results.
  if (window_hash_group->materialized >= window_hash_group->blocks) {
    absl::MutexLock prepare_guard(window_hash_group->lock);
    auto& rows = window_hash_group->rows;
    if (!rows) {
      rows = sort_strategy.GetColumnData(window_hash_group->bin_idx, source);
      window_hash_group->partition_begins =
        sort_strategy.GetPartitionBegins(window_hash_group->bin_idx, source);
      if (rows && !gsink.collected_ids.empty()) {
        window_hash_group->collection->Reference(*rows, gsink.collected_ids);
      }
    }
  }
}

void WindowLocalSourceState::Mask(ExecutionContext& context,
                                  InterruptState& interrupt) {
  D_ASSERT(task);
  D_ASSERT(task->stage == WindowGroupStage::MASK);

  window_hash_group->ComputeMasks(task->begin_idx, task->end_idx);

  // Mark this range as done
  window_hash_group->masked += (task->end_idx - task->begin_idx);
  task->begin_idx = task->end_idx;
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
  D_ASSERT(task);
  D_ASSERT(task->stage == WindowGroupStage::SINK);

  auto& gsink = gsource.gsink;
  const auto& executors = gsink.executors;

  // Create the global state for each function
  // These can be large so we defer building them until we are ready.
  auto& gestates = window_hash_group->GetGlobalStates(context.client);

  // Set up the local states
  auto& local_states = window_hash_group->thread_states.at(task->thread_idx);
  if (local_states.empty()) {
    for (idx_t w = 0; w < executors.size(); ++w) {
      local_states.emplace_back(
        executors[w]->GetLocalState(context, *gestates[w]));
    }
  }

  // The block range owned by this task. Counted whole so that the SINK ->
  // FINALIZE transition waits for every SINK task to run, even ones whose
  // blocks contain no rows.
  const idx_t task_blocks = task->end_idx - task->begin_idx;

  // First pass over the input without flushing
  scanner = window_hash_group->GetScanner(task->begin_idx);
  if (!scanner) {
    window_hash_group->sunk += task_blocks;
    return;
  }
  for (; task->begin_idx < task->end_idx; ++task->begin_idx) {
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
  window_hash_group->sunk += task_blocks;
}

void WindowLocalSourceState::Finalize(ExecutionContext& context,
                                      InterruptState& interrupt) {
  D_ASSERT(task);
  D_ASSERT(task->stage == WindowGroupStage::FINALIZE);

  // First finalize the collection (so the executors can use it)
  auto& gsink = gsource.gsink;
  if (window_hash_group->collection) {
    window_hash_group->collection->Combine(gsink.shared.coll_validity);
  }

  // Finalize all the executors.
  // Parallel finalisation is handled internally by the executor,
  // and should not return until all threads have completed work.
  const auto& executors = gsink.executors;
  auto& gestates = window_hash_group->gestates;
  auto& local_states = window_hash_group->thread_states.at(task->thread_idx);
  for (idx_t w = 0; w < executors.size(); ++w) {
    OperatorSinkInput sink{*gestates[w], *local_states[w], interrupt};
    executors[w]->Finalize(context, window_hash_group->collection, sink);
  }

  // Mark this range as done
  window_hash_group->finalized += (task->end_idx - task->begin_idx);
  task->begin_idx = task->end_idx;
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

  ++gsource.locals;
}

SourceResultType WindowGlobalSourceState::AssignTask(
  TaskPtr& task, Task& task_local, const InterruptState& interrupt) {
  WindowHashGroupPtr finished_hash_group;
  std::vector<InterruptState> woken_tasks;
  const absl::Cleanup wake = [&] { CallbackAll(woken_tasks); };
  absl::MutexLock guard(lock);
  finished_hash_group = FinishTask(task);
  const auto tasks_for_others = OpenNextStage(task);
  const bool found = TryNextTask(task, task_local);
  woken_tasks =
    HasMoreTasks() ? TakeBlockedTasks(tasks_for_others) : TakeBlockedTasks();
  if (found) {
    return SourceResultType::HAVE_MORE_OUTPUT;
  }
  if (!HasMoreTasks()) {
    // no more tasks - exit
    return SourceResultType::FINISHED;
  }
  // there are more tasks available, but we can't execute them yet
  // block the source
  return BlockSource(interrupt);
}

bool WindowGlobalSourceState::TryNextTask(TaskPtr& task, Task& task_local) {
  if (!HasMoreTasks()) {
    task = nullptr;
    return false;
  }

  const auto try_group =
    [&](const idx_t group_idx) ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock) {
      auto& window_hash_group = window_hash_groups[group_idx];
      if (!window_hash_group || !window_hash_group->TryNextTask(task_local)) {
        return false;
      }
      task = task_local;
      ++started;
      return true;
    };

  const auto last_group = task ? task->group_idx : DConstants::INVALID_INDEX;
  if (task && window_hash_groups[last_group] && try_group(last_group)) {
    return true;
  }

  while (!open_groups.empty()) {
    if (try_group(open_groups.back())) {
      return true;
    }
    open_groups.pop_back();
  }

  // All active groups are busy or blocked, so start the next one (if any)
  while (next_group < partition_blocks.size()) {
    const auto group_idx = partition_blocks[next_group++].second;
    open_groups.emplace_back(group_idx);
    if (try_group(group_idx)) {
      return true;
    }
  }

  task = nullptr;

  return false;
}

WindowGlobalSourceState::WindowHashGroupPtr WindowGlobalSourceState::FinishTask(
  TaskPtr task) {
  if (!task) {
    return nullptr;
  }

  const auto group_idx = task->group_idx;
  auto& window_hash_group = window_hash_groups[group_idx];
  D_ASSERT(window_hash_group);

  WindowHashGroupPtr finished_hash_group;
  if (++window_hash_group->completed >= window_hash_group->GetTaskCount()) {
    finished_hash_group = std::move(window_hash_group);
  }

  // Count the global tasks completed.
  ++completed;
  return finished_hash_group;
}

idx_t WindowGlobalSourceState::OpenNextStage(TaskPtr task) {
  if (!task) {
    return 0;
  }
  const auto& window_hash_group = window_hash_groups[task->group_idx];
  if (!window_hash_group ||
      !window_hash_group->TryPrepareNextStage(task->stage)) {
    return 0;
  }
  open_groups.emplace_back(task->group_idx);
  return window_hash_group->GetThreadCount() - 1;
}

SourceResultType WindowLocalSourceState::AssignTask(
  const InterruptState& interrupt) {
  D_ASSERT(TaskFinished());
  // Because downstream operators may be using our internal buffers,
  // we can't "finish" a task until we are about to get the next one.

  // Scanner first, as it may be referencing sort blocks in the hash group
  scanner.reset();

  return gsource.AssignTask(task, task_local, interrupt);
}

void WindowLocalSourceState::ExecuteTask(ExecutionContext& context,
                                         DataChunk& result,
                                         InterruptState& interrupt) {
  // Update the hash group
  window_hash_group = gsource.window_hash_groups[task->group_idx].get();

  // Process the new state
  switch (task->stage) {
    case WindowGroupStage::SORT:
      Sort(context, interrupt);
      D_ASSERT(TaskFinished());
      break;
    case WindowGroupStage::MATERIALIZE:
      Materialize(context, interrupt);
      D_ASSERT(TaskFinished());
      break;
    case WindowGroupStage::MASK:
      Mask(context, interrupt);
      D_ASSERT(TaskFinished());
      break;
    case WindowGroupStage::SINK:
      Sink(context, interrupt);
      D_ASSERT(TaskFinished());
      break;
    case WindowGroupStage::FINALIZE:
      Finalize(context, interrupt);
      D_ASSERT(TaskFinished());
      break;
    case WindowGroupStage::GETDATA:
      D_ASSERT(!TaskFinished());
      GetData(context, result, interrupt);
      break;
    case WindowGroupStage::DONE:
      throw InternalException("Invalid window source state.");
  }

  // Count this task as finished.
  if (TaskFinished()) {
    ++gsource.finished;
  }
}

void WindowLocalSourceState::GetData(ExecutionContext& context,
                                     DataChunk& result,
                                     InterruptState& interrupt) {
  D_ASSERT(window_hash_group->GetStage() == WindowGroupStage::GETDATA);

  window_hash_group->UpdateScanner(scanner, task->begin_idx);
  batch_index = window_hash_group->batch_base + task->begin_idx;

  const auto position = scanner->Scanned();
  auto& input_chunk = scanner->chunk;
  scanner->Scan();

  const auto& executors = gsource.gsink.executors;
  auto& gestates = window_hash_group->gestates;
  auto& local_states = window_hash_group->thread_states.at(task->thread_idx);
  output_chunk.Reset();
  for (idx_t expr_idx = 0; expr_idx < executors.size(); ++expr_idx) {
    auto& executor = *executors[expr_idx];
    auto& result = output_chunk.data[expr_idx];
    if (eval_chunk.data.empty()) {
      eval_chunk.SetChildCardinality(input_chunk.size());
    } else {
      eval_chunk.Reset();
      eval_exec.Execute(input_chunk, eval_chunk);
    }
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
  ++task->begin_idx;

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

ProgressData PhysicalWindow::GetProgress(ClientContext& client,
                                         GlobalSourceState& gsource_p) const {
  auto& gsource = downCast<WindowGlobalSourceState>(gsource_p);
  auto& gsink = gsource.gsink;
  const auto count = gsink.count.load();
  const auto finished = gsource.finished.load();

  ProgressData res;
  if (count) {
    res.done = double(finished);
    res.total = double(gsource.total_tasks);
    // Convert to tuples.
    res.Normalize(double(count));
  } else {
    res.SetInvalid();
  }

  return res;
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

  while (gsource.HasUnfinishedTasks() && chunk.size() == 0) {
    if (lsource.TaskFinished()) {
      const auto assigned = lsource.AssignTask(source.interrupt_state);
      if (assigned != SourceResultType::HAVE_MORE_OUTPUT) {
        return assigned;
      }
    }
    absl::Cleanup stop = [&] { gsource.stopped = true; };
    lsource.ExecuteTask(context, chunk, source.interrupt_state);
    std::move(stop).Cancel();
  }

  if (chunk.size() == 0) {
    return SourceResultType::FINISHED;
  }
  return SourceResultType::HAVE_MORE_OUTPUT;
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
