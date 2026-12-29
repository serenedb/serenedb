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

#include "server/execution/join/asof_join.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/synchronization/mutex.h>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/execution/collection/row_operations.hpp"
#include "server/execution/join/outer_join_marker.hpp"
#include "server/execution/pipeline/event.hpp"
#include "server/execution/pipeline/meta_pipeline.hpp"
#include "server/execution/sort/sorted_rows.hpp"
#include "server/execution/sort/strategy.hpp"

namespace duckdb {

PhysicalAsOfJoin::PhysicalAsOfJoin(PhysicalPlan& physical_plan,
                                   LogicalComparisonJoin& op,
                                   PhysicalOperator& left,
                                   PhysicalOperator& right,
                                   std::vector<column_t> lhs_partition_cols,
                                   std::vector<column_t> rhs_partition_cols)
  : PhysicalComparisonJoin(physical_plan, op, PhysicalOperatorType::ASOF_JOIN,
                           std::move(op.conditions), op.join_type,
                           op.estimated_cardinality),
    comparison_type(ExpressionType::INVALID) {
  // Convert the conditions partitions and sorts
  for (auto& cond : conditions) {
    D_ASSERT(cond.IsComparison());
    D_ASSERT(cond.GetLHS().GetReturnType() == cond.GetRHS().GetReturnType());
    join_key_types.push_back(cond.GetLHS().GetReturnType());
    const auto join_key_idx = join_key_types.size() - 1;

    auto left_cond = cond.LeftReference()->Copy();
    auto right_cond = cond.RightReference()->Copy();
    switch (cond.GetComparisonType()) {
      case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      case ExpressionType::COMPARE_GREATERTHAN:
        null_sensitive.emplace_back(join_key_idx);
        lhs_orders.emplace_back(OrderType::ASCENDING,
                                OrderByNullType::NULLS_LAST,
                                std::move(left_cond));
        rhs_orders.emplace_back(OrderType::ASCENDING,
                                OrderByNullType::NULLS_LAST,
                                std::move(right_cond));
        comparison_type = cond.GetComparisonType();
        break;
      case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      case ExpressionType::COMPARE_LESSTHAN:
        // Always put NULLS LAST so they can be ignored.
        null_sensitive.emplace_back(join_key_idx);
        lhs_orders.emplace_back(OrderType::DESCENDING,
                                OrderByNullType::NULLS_LAST,
                                std::move(left_cond));
        rhs_orders.emplace_back(OrderType::DESCENDING,
                                OrderByNullType::NULLS_LAST,
                                std::move(right_cond));
        comparison_type = cond.GetComparisonType();
        break;
      case ExpressionType::COMPARE_EQUAL:
        null_sensitive.emplace_back(join_key_idx);
        [[fallthrough]];
      case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
        lhs_partitions.emplace_back(std::move(left_cond));
        rhs_partitions.emplace_back(std::move(right_cond));
        break;
      default:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("Unsupported join condition for ASOF join"));
    }
  }
  D_ASSERT(!lhs_orders.empty());
  D_ASSERT(!rhs_orders.empty());

  children.push_back(left);
  children.push_back(right);

  // Fill out the right projection map.
  right_projection_map =
    FillProjectionMap(children[1].get(), op.right_projection_map);

  // Set up input partitioning
  D_ASSERT(lhs_partitions.size() == rhs_partitions.size());
  if (!lhs_partition_cols.empty()) {
    partition_infos.emplace_back(std::move(lhs_partition_cols));
    partition_infos.emplace_back(std::move(rhs_partition_cols));
  }
}

//===--------------------------------------------------------------------===//
// AsOfGlobalSinkState
//===--------------------------------------------------------------------===//
class AsOfGlobalSinkState : public GlobalSinkState {
 public:
  using SortStrategyPtr = std::unique_ptr<SortStrategy>;
  using SortStrategySinkPtr = std::unique_ptr<GlobalSinkState>;
  using PartitionMarkers = std::vector<OuterJoinMarker>;

  AsOfGlobalSinkState(ClientContext& client, const PhysicalAsOfJoin& op);

  void Reset(ClientContext& context) override {
    // The sort strategy, executors, and shared expression layout are
    // iteration-invariant. Only the sort sink holds per-iteration materialized
    // data, so replace that while preserving the setup.
    strategy_sinks[child] = sort_strategies[child]->GetGlobalSinkState(context);
    GlobalSinkState::Reset(context);
  }

  optional_ptr<GlobalSinkState> GetOrCreatePartition(ClientContext& client,
                                                     idx_t child) {
    absl::MutexLock l(lock);
    // find the state that corresponds to this partition and combine
    auto& strategy_sink = strategy_sinks[child];
    if (strategy_sink) {
      return strategy_sink.get();
    }

    // no state yet for this partition - allocate a new one
    auto& sort_strategy = sort_strategies[child];
    auto new_global_state = sort_strategy->GetGlobalSinkState(client);
    auto result = new_global_state.get();
    strategy_sink = std::move(new_global_state);
    return result;
  }

  //! Parent operator
  const PhysicalAsOfJoin& op;
  //! The child that is being materialised (right/1 then left/0)
  size_t& child;
  //! The child's partitioning description
  std::array<SortStrategyPtr, 2> sort_strategies;
  //! The child's partitioning buffer
  std::array<SortStrategySinkPtr, 2> strategy_sinks;
};

AsOfGlobalSinkState::AsOfGlobalSinkState(ClientContext& client,
                                         const PhysicalAsOfJoin& op)
  : op(op), child(op.child) {
  // Set up partitions for both sides
  const std::vector<std::unique_ptr<BaseStatistics>> partitions_stats;
  auto& lhs = op.children[0].get();
  OperatorPartitionInfo empty_info;
  const OperatorPartitionInfo& lhs_partition_info =
    (op.partition_infos.size() > 0) ? op.partition_infos[0] : empty_info;
  sort_strategies[0] = SortStrategy::Factory(
    client, op.lhs_partitions, op.lhs_orders, lhs.GetTypes(), partitions_stats,
    lhs_partition_info, lhs.estimated_cardinality);

  auto& rhs = op.children[1].get();
  const OperatorPartitionInfo& rhs_partition_info =
    (op.partition_infos.size() > 1) ? op.partition_infos[1] : empty_info;
  sort_strategies[1] = SortStrategy::Factory(
    client, op.rhs_partitions, op.rhs_orders, rhs.GetTypes(), partitions_stats,
    rhs_partition_info, rhs.estimated_cardinality);

  GetOrCreatePartition(client, 0);
  GetOrCreatePartition(client, 1);
}

//===--------------------------------------------------------------------===//
// AsOfLocalSinkState
//===--------------------------------------------------------------------===//
class AsOfLocalSinkState : public LocalSinkState {
 public:
  using LocalStatePtr = std::unique_ptr<LocalSinkState>;

  AsOfLocalSinkState(ExecutionContext& context, AsOfGlobalSinkState& gsink) {
    auto& sort_strategy = *gsink.sort_strategies[gsink.child];
    local_partition = sort_strategy.GetLocalSinkState(context);
  }

  LocalStatePtr local_partition;

  bool SupportsReuse() const override { return true; }

  void Reset(ExecutionContext& context, GlobalSinkState& gstate_p) override {
    auto& gstate = downCast<AsOfGlobalSinkState>(gstate_p);
    if (local_partition) {
      auto& sort_strategy = gstate.sort_strategies[gstate.child];
      local_partition = sort_strategy->GetLocalSinkState(context);
    } else {
      local_partition.reset();
    }
  }
};

//===--------------------------------------------------------------------===//
// GetGlobalSinkState
//===--------------------------------------------------------------------===//
std::unique_ptr<GlobalSinkState> PhysicalAsOfJoin::GetGlobalSinkState(
  ClientContext& context) const {
  return std::make_unique<AsOfGlobalSinkState>(context, *this);
}

//===--------------------------------------------------------------------===//
// GetLocalSinkState
//===--------------------------------------------------------------------===//
std::unique_ptr<LocalSinkState> PhysicalAsOfJoin::GetLocalSinkState(
  ExecutionContext& context) const {
  auto& gsink = downCast<AsOfGlobalSinkState>(*sink_state);
  return std::make_unique<AsOfLocalSinkState>(context, gsink);
}

//===--------------------------------------------------------------------===//
// RequiredPartitionInfo
//===--------------------------------------------------------------------===//
OperatorPartitionInfo PhysicalAsOfJoin::RequiredPartitionInfo() const {
  if (partition_infos.empty() ||
      !partition_infos[child].RequiresPartitionColumns()) {
    return PhysicalOperator::RequiredPartitionInfo();
  }

  return partition_infos[child];
}

//===--------------------------------------------------------------------===//
// NextBatch
//===--------------------------------------------------------------------===//
SinkNextBatchType PhysicalAsOfJoin::NextBatch(
  ExecutionContext& context, OperatorSinkNextBatchInput& batch) const {
  if (partition_infos.empty()) {
    return PhysicalOperator::NextBatch(context, batch);
  }

  auto& gstate = downCast<AsOfGlobalSinkState>(batch.global_state);
  auto& lstate = downCast<AsOfLocalSinkState>(batch.local_state);

  // Transfer the partition key (if any) to the strategy state
  lstate.local_partition->partition_info.batch_index =
    lstate.partition_info.batch_index;
  lstate.local_partition->partition_info.partition_data =
    lstate.partition_info.partition_data;

  auto& sort_strategy = *gstate.sort_strategies[gstate.child];
  auto& strategy_sink = *gstate.strategy_sinks[gstate.child];

  OperatorSinkNextBatchInput child_batch{strategy_sink, *lstate.local_partition,
                                         batch.interrupt_state};
  return sort_strategy.NextBatch(context, child_batch);
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
SinkResultType PhysicalAsOfJoin::Sink(ExecutionContext& context,
                                      DataChunk& chunk,
                                      OperatorSinkInput& sink) const {
  auto& gstate = downCast<AsOfGlobalSinkState>(sink.global_state);
  auto& lstate = downCast<AsOfLocalSinkState>(sink.local_state);

  auto& sort_strategy = *gstate.sort_strategies[gstate.child];
  auto& strategy_sink = *gstate.strategy_sinks[gstate.child];

  OperatorSinkInput hsink{strategy_sink, *lstate.local_partition,
                          sink.interrupt_state};
  return sort_strategy.Sink(context, chunk, hsink);
}

//===--------------------------------------------------------------------===//
// Combine
//===--------------------------------------------------------------------===//
SinkCombineResultType PhysicalAsOfJoin::Combine(
  ExecutionContext& context, OperatorSinkCombineInput& combine) const {
  auto& gstate = downCast<AsOfGlobalSinkState>(combine.global_state);
  auto& lstate = downCast<AsOfLocalSinkState>(combine.local_state);

  auto& sort_strategy = *gstate.sort_strategies[gstate.child];
  auto& strategy_sink = *gstate.strategy_sinks[gstate.child];

  OperatorSinkCombineInput hcombine{strategy_sink, *lstate.local_partition,
                                    combine.interrupt_state};
  return sort_strategy.Combine(context, hcombine);
}

//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//
SinkFinalizeType PhysicalAsOfJoin::Finalize(
  Pipeline& pipeline, Event& event, ClientContext& client,
  OperatorSinkFinalizeInput& finalize) const {
  auto& gstate = downCast<AsOfGlobalSinkState>(finalize.global_state);
  auto& sort_strategy = *gstate.sort_strategies[gstate.child];

  // The data is all in so we can synchronise the two partitionings.
  auto& tgt_groups = *gstate.GetOrCreatePartition(client, 1 - gstate.child);
  auto& src_groups = *gstate.strategy_sinks[gstate.child];
  sort_strategy.Synchronize(client, src_groups, tgt_groups);

  // Finalize all the partitions
  SinkFinalizeType result = SinkFinalizeType::READY;
  absl::MutexLock sinks_guard(gstate.lock);
  auto& partition_sink = gstate.strategy_sinks[gstate.child];
  OperatorSinkFinalizeInput hfinalize{*partition_sink,
                                      finalize.interrupt_state};
  result = sort_strategy.Finalize(client, hfinalize);

  // Switch sides
  gstate.child = 1 - gstate.child;

  return result;
}

//===--------------------------------------------------------------------===//
// ExecuteInternal
//===--------------------------------------------------------------------===//
OperatorResultType PhysicalAsOfJoin::ExecuteInternal(
  ExecutionContext& context, DataChunk& input, DataChunk& chunk,
  GlobalOperatorState& gstate, OperatorState& lstate_p) const {
  return OperatorResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
enum class AsOfJoinSourceStage : uint8_t {
  INIT,
  SORT,
  MATERIALIZE,
  LEFT,
  RIGHT,
  DONE,
};

struct AsOfSourceTask {
  AsOfSourceTask() {}

  AsOfJoinSourceStage stage = AsOfJoinSourceStage::DONE;
  //! The hash group
  idx_t group_idx = 0;
  //! The thread index (for local state)
  idx_t thread_idx = 0;
  //! The total block index count
  idx_t max_idx = 0;
  //! The first block index count
  idx_t begin_idx = 0;
  //! The last block index count
  idx_t end_idx = 0;
};

class AsOfSide {
 public:
  AsOfSide(ClientContext& client, const SortStrategy& strategy,
           const SortStrategy::SortedGroup& group,
           std::span<const irs::KeyRange> ranges)
    : sorted(group.sort.GetSortedRows(client, group.sink, ranges)),
      partition(
        group.sort.Format().PlanFor(ranges.first(group.partition_keys))),
      has_partitions(group.partition_keys != 0) {
    D_ASSERT(ranges.size() ==
             group.sort.Format().Columns().OrderTypes().size());
    columns.reserve(strategy.scan_ids.size());
    for (const auto column : strategy.scan_ids) {
      columns.push_back(group.sort.OutputColumns()[column]);
    }
  }

  std::unique_ptr<irs::SortedRows> sorted;
  const irs::RowFormat::Plan partition;
  const bool has_partitions;
  std::vector<column_t> columns;
};

class AsOfReader {
 public:
  explicit AsOfReader(const AsOfSide& side)
    : side(side),
      rows(*side.sorted),
      keys(side.sorted->KeyRows()),
      gatherer(side.sorted->Format(), side.columns) {}

  idx_t Count() const { return side.sorted->Size(); }

  const AsOfSide& side;
  irs::SortedRows::Reader rows;
  const irs::RowFormat::Plan::Rows keys;
  irs::RowGatherer gatherer;
};

class AsOfHashGroup {
 public:
  using HashGroupPtr = std::unique_ptr<AsOfSide>;
  using ChunkRow = SortStrategy::ChunkRow;

  template<typename T>
  static T BinValue(T n, T val) {
    return ((n + (val - 1)) / val);
  }

  AsOfHashGroup(const PhysicalAsOfJoin& op, const ChunkRow& left_stats,
                const ChunkRow& right_stats, const idx_t group_idx,
                const idx_t bin_idx);

  //! Is this a right join (do we have a RIGHT stage?)
  inline bool IsRightOuter() const { return right_outer.Enabled(); }

  //! The processing stage for this group
  AsOfJoinSourceStage GetStage() const { return stage; }

  //! The total number of tasks we will execute
  idx_t GetTaskCount() const {
    return stage_begin[size_t(AsOfJoinSourceStage::DONE)];
  }

  //! The number of left chunks
  inline idx_t LeftChunks() const { return left_stats.chunks; }

  //! The number of right chunks
  inline idx_t RightChunks() const { return right_stats.chunks; }

  // Set up the task parameters
  idx_t InitTasks(idx_t per_thread);

  //! The maximum number of chunks that we will scan for each state
  idx_t MaximumChunks() const { return std::max(LeftChunks(), RightChunks()); }

  //! Try to move to the next stage
  bool TryPrepareNextStage();
  //! Try to get another task for this group
  bool TryNextTask(AsOfSourceTask& task);
  void StartMerges(ClientContext& client);
  //! The left and right runs that no task needs any more
  using FinishedRuns = std::array<HashGroupPtr, 2>;
  //! Finish the given task, handing over the runs it was the last to need.
  //! Returns true if there are no more tasks.
  bool FinishTask(AsOfSourceTask& task, FinishedRuns& finished_runs);

  //! The parent operator
  const PhysicalAsOfJoin& op;
  //! The global group number (so we can find the task
  const idx_t group_idx;
  //! The sink bin (so we can find the bin within the sink state)
  const idx_t bin_idx;
  //! The number of left chunks/rows
  const ChunkRow left_stats;
  //! The number of right chunks/rows
  const ChunkRow right_stats;
  //! The left hash partition data
  HashGroupPtr left_group;
  //! The right hash partition data
  HashGroupPtr right_group;
  absl::Mutex merge_lock;
  bool merges_started = false;
  //! The right outer join markers
  OuterJoinMarker right_outer;
  // The processing stage for this group
  AsOfJoinSourceStage stage;
  //! The the number of blocks per thread.
  idx_t per_thread = 0;
  //! The the number of tasks per stage.
  std::vector<idx_t> stage_tasks;
  //! The the first task in the stage.
  std::vector<idx_t> stage_begin;
  //! The next task to process
  idx_t next_task = 0;
  //! Count of sorting tasks completed
  std::atomic<idx_t> sorted;
  //! Count of materialization tasks completed
  std::atomic<idx_t> materialized;
  //! Count of left side tasks completed
  std::atomic<idx_t> left_completed;
  //! Count of right side tasks completed
  std::atomic<idx_t> right_completed;
};

AsOfHashGroup::AsOfHashGroup(const PhysicalAsOfJoin& op,
                             const ChunkRow& left_stats,
                             const ChunkRow& right_stats, const idx_t group_idx,
                             const idx_t bin_idx)
  : op(op),
    group_idx(group_idx),
    bin_idx(bin_idx),
    left_stats(left_stats),
    right_stats(right_stats),
    right_outer(IsRightOuterJoin(op.join_type)),
    stage(AsOfJoinSourceStage::INIT),
    sorted(0),
    materialized(0),
    left_completed(0),
    right_completed(0) {
  right_outer.Initialize(right_stats.count);
}

idx_t AsOfHashGroup::InitTasks(idx_t per_thread_p) {
  per_thread = per_thread_p;

  // INIT
  stage_tasks.emplace_back(0);

  // SORT
  auto materialize_tasks = BinValue(LeftChunks(), per_thread);
  materialize_tasks += BinValue(RightChunks(), per_thread);
  stage_tasks.emplace_back(materialize_tasks);

  // MATERIALIZE
  stage_tasks.emplace_back(materialize_tasks);

  // LEFT
  const auto left_tasks = BinValue(LeftChunks(), per_thread);
  stage_tasks.emplace_back(left_tasks);

  // RIGHT
  const auto right_chunks = IsRightOuter() ? RightChunks() : 0;
  const auto right_tasks = BinValue(right_chunks, per_thread);
  stage_tasks.emplace_back(right_tasks);

  // DONE
  stage_tasks.emplace_back(0);

  // Accumulate task counts so we can find boundaries reliably
  idx_t begin = 0;
  for (const auto& stage_task : stage_tasks) {
    stage_begin.emplace_back(begin);
    begin += stage_task;
  }

  stage = AsOfJoinSourceStage(1);

  return GetTaskCount();
}

bool AsOfHashGroup::TryPrepareNextStage() {
  switch (stage) {
    case AsOfJoinSourceStage::INIT:
      stage = AsOfJoinSourceStage::SORT;
      return true;
    case AsOfJoinSourceStage::SORT:
      if (sorted >= stage_tasks[size_t(stage)]) {
        stage = AsOfJoinSourceStage::MATERIALIZE;
        return true;
      }
      break;
    case AsOfJoinSourceStage::MATERIALIZE:
      if (materialized >= stage_tasks[size_t(stage)]) {
        if (stage_tasks[size_t(AsOfJoinSourceStage::LEFT)]) {
          stage = AsOfJoinSourceStage::LEFT;
        } else if (stage_tasks[size_t(AsOfJoinSourceStage::RIGHT)]) {
          stage = AsOfJoinSourceStage::RIGHT;
        } else {
          stage = AsOfJoinSourceStage::DONE;
        }
        return true;
      }
      break;
    case AsOfJoinSourceStage::LEFT:
      if (left_completed >= stage_tasks[size_t(stage)]) {
        stage = stage_tasks[size_t(AsOfJoinSourceStage::RIGHT)]
                  ? AsOfJoinSourceStage::RIGHT
                  : AsOfJoinSourceStage::DONE;
        return true;
      }
      break;
    case AsOfJoinSourceStage::RIGHT:
      if (right_completed >= stage_tasks[size_t(stage)]) {
        stage = AsOfJoinSourceStage::DONE;
        return true;
      }
      break;
    case AsOfJoinSourceStage::DONE:
      return true;
  }

  return false;
}

bool AsOfHashGroup::TryNextTask(AsOfSourceTask& task) {
  if (next_task >= GetTaskCount()) {
    return false;
  }

  // Search for where we are in the task list
  for (idx_t stage = idx_t(AsOfJoinSourceStage::INIT);
       stage <= idx_t(AsOfJoinSourceStage::DONE); ++stage) {
    if (next_task < stage_begin[stage]) {
      task.stage = AsOfJoinSourceStage(stage - 1);
      task.thread_idx = next_task - stage_begin[size_t(task.stage)];
      break;
    }
  }

  if (task.stage != GetStage()) {
    return false;
  }

  task.group_idx = group_idx;
  task.begin_idx = 0;
  task.end_idx = 0;

  switch (task.stage) {
    case AsOfJoinSourceStage::SORT:
    case AsOfJoinSourceStage::MATERIALIZE:
      task.begin_idx = task.thread_idx * per_thread;
      task.max_idx = LeftChunks() + RightChunks();
      task.end_idx = std::min<idx_t>(task.begin_idx + per_thread, task.max_idx);
      break;
    case AsOfJoinSourceStage::LEFT:
      if (left_group) {
        task.begin_idx = task.thread_idx * per_thread;
        task.max_idx = LeftChunks();
        task.end_idx =
          std::min<idx_t>(task.begin_idx + per_thread, task.max_idx);
      }
      break;
    case AsOfJoinSourceStage::RIGHT:
      if (right_group) {
        task.begin_idx = task.thread_idx * per_thread;
        task.max_idx = RightChunks();
        task.end_idx =
          std::min<idx_t>(task.begin_idx + per_thread, task.max_idx);
      }
      break;
    case AsOfJoinSourceStage::INIT:
    case AsOfJoinSourceStage::DONE:
      break;
  }

  ++next_task;

  return true;
}

bool AsOfHashGroup::FinishTask(AsOfSourceTask& task,
                               FinishedRuns& finished_runs) {
  // Inside the lock
  switch (task.stage) {
    case AsOfJoinSourceStage::SORT:
    case AsOfJoinSourceStage::MATERIALIZE:
      break;
    case AsOfJoinSourceStage::LEFT:
      if (left_completed >= stage_tasks[size_t(task.stage)]) {
        finished_runs[0] = std::move(left_group);
        if (!IsRightOuter()) {
          finished_runs[1] = std::move(right_group);
        }
      }
      break;
    case AsOfJoinSourceStage::RIGHT:
      if (right_completed >= stage_tasks[size_t(task.stage)]) {
        finished_runs[1] = std::move(right_group);
      }
      break;
    case AsOfJoinSourceStage::INIT:
    case AsOfJoinSourceStage::DONE:
      break;
  }

  return (sorted + materialized + left_completed + right_completed) >=
         GetTaskCount();
}

class AsOfLocalSourceState;

class AsOfGlobalSourceState : public GlobalSourceState {
 public:
  using AsOfHashGroupPtr = std::unique_ptr<AsOfHashGroup>;
  using AsOfHashGroups = std::vector<AsOfHashGroupPtr>;
  using HashedSourceStatePtr = std::unique_ptr<GlobalSourceState>;
  using Task = AsOfSourceTask;
  using TaskPtr = optional_ptr<Task>;
  using PartitionBlock = std::pair<idx_t, idx_t>;

  AsOfGlobalSourceState(ClientContext& client, const PhysicalAsOfJoin& op);

  //! Are there any more tasks?
  bool HasMoreTasks() const { return !stopped && started < total_tasks; }
  bool HasUnfinishedTasks() const { return !stopped && finished < total_tasks; }

  //! Finish the current task (if any), advance the stages of the active groups
  //! and try to get the next task. Runs under the lock so that a caller can
  //! decide to block on failure without missing an unblock. The caller frees
  //! the finished runs once it has released the lock.
  bool TryNextTaskLocked(TaskPtr& task, Task& task_local,
                         AsOfHashGroup::FinishedRuns& finished_runs)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);

  //! Stop producing tasks
  std::atomic<bool> stopped;
  //! The parent operator
  const PhysicalAsOfJoin& op;
  //! The source states for the hashed sort
  std::array<HashedSourceStatePtr, 2> hashed_sources;
  //! The hash groups
  AsOfHashGroups asof_groups;
  //! The sorted list of (blocks, group_idx) pairs
  std::vector<PartitionBlock> partition_blocks;
  //! The ordered set of active groups
  std::vector<idx_t> active_groups;
  //! The next group to start
  std::atomic<idx_t> next_group;
  //! The total number of tasks
  idx_t total_tasks = 0;
  //! The number of started tasks
  std::atomic<idx_t> started;
  //! The number of tasks finished.
  std::atomic<idx_t> finished;
  //! The progress of the tasks
  TaskProgress task_progress;

 public:
  idx_t MaxThreads() override { return total_tasks; }

 protected:
  //! Build task list
  void CreateTaskList(ClientContext& client);
  //! Finish a task, handing over the runs it was the last to need
  void FinishTask(TaskPtr task, AsOfHashGroup::FinishedRuns& finished_runs);
};

AsOfGlobalSourceState::AsOfGlobalSourceState(ClientContext& client,
                                             const PhysicalAsOfJoin& op)
  : stopped(false), op(op), next_group(0), started(0), finished(0) {
  //  Take ownership of the hash groups
  auto& gsink = downCast<AsOfGlobalSinkState>(*op.sink_state);

  using ChunkRow = SortStrategy::ChunkRow;
  using ChunkRows = SortStrategy::ChunkRows;
  std::array<ChunkRows, 2> child_groups;

  // We know that the two sides have the same number of bins because we
  // synchronised in both directions.
  for (idx_t child = 0; child < child_groups.size(); ++child) {
    auto& sort_strategy = *gsink.sort_strategies[child];
    auto& strategy_sink = gsink.strategy_sinks[child];
    auto hashed_source =
      sort_strategy.GetGlobalSourceState(client, *strategy_sink);
    child_groups[child] = sort_strategy.GetChunkRows(*hashed_source);
    hashed_sources[child] = std::move(hashed_source);
  }

  // Pivot into AsOfHashGroups using the unified partition key set.
  auto& lhs_groups = child_groups[0];
  auto& rhs_groups = child_groups[1];
  const auto group_count =
    std::max<idx_t>(lhs_groups.size(), rhs_groups.size());
  for (idx_t bin_idx = 0; bin_idx < group_count; ++bin_idx) {
    ChunkRow lhs_stats;
    if (bin_idx < lhs_groups.size()) {
      lhs_stats = lhs_groups[bin_idx];
    }
    ChunkRow rhs_stats;
    if (bin_idx < rhs_groups.size()) {
      rhs_stats = rhs_groups[bin_idx];
    }
    const idx_t group_idx = asof_groups.size();
    auto asof_group = std::make_unique<AsOfHashGroup>(op, lhs_stats, rhs_stats,
                                                      group_idx, bin_idx);
    asof_groups.emplace_back(std::move(asof_group));
  }

  CreateTaskList(client);
}

void AsOfGlobalSourceState::CreateTaskList(ClientContext& client) {
  //    Sort the groups from largest to smallest
  if (asof_groups.empty()) {
    return;
  }

  // Count chunks, not rows (otherwise left and right raggedness could give the
  // wrong answer
  for (idx_t group_idx = 0; group_idx < asof_groups.size(); ++group_idx) {
    auto& asof_hash_group = asof_groups[group_idx];
    if (!asof_hash_group) {
      continue;
    }
    partition_blocks.emplace_back(asof_hash_group->MaximumChunks(), group_idx);
  }
  absl::c_sort(partition_blocks, std::greater<PartitionBlock>());
  const auto& max_block = partition_blocks.front();

  // Schedule the largest group on as many threads as possible
  const auto threads = TaskScheduler::QueryThreads(client);

  const auto per_thread = AsOfHashGroup::BinValue(max_block.first, threads);
  if (!per_thread) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("No blocks per AsOf thread! ", threads, " threads, ",
              partition_blocks.size(), " groups, ", max_block.first,
              " blocks, ", max_block.second, " hash group"));
  }

  for (const auto& b : partition_blocks) {
    total_tasks += asof_groups[b.second]->InitTasks(per_thread);
  }
}

void AsOfHashGroup::StartMerges(ClientContext& client) {
  absl::MutexLock guard(merge_lock);
  if (merges_started) {
    return;
  }
  auto& gsink = downCast<AsOfGlobalSinkState>(*op.sink_state);
  const std::array<idx_t, 2> chunks{LeftChunks(), RightChunks()};
  std::array<std::optional<SortStrategy::SortedGroup>, 2> groups;
  std::vector<irs::KeyRange> ranges;
  for (idx_t child = 0; child < groups.size(); ++child) {
    if (!chunks[child]) {
      continue;
    }
    groups[child].emplace(gsink.sort_strategies[child]->GetSortedGroup(
      bin_idx, *gsink.strategy_sinks[child]));
    const auto own_ranges =
      groups[child]->sort.GetKeyRanges(groups[child]->sink);
    ranges.resize(own_ranges.size());
    for (idx_t key = 0; key < ranges.size(); ++key) {
      ranges[key].Add(own_ranges[key]);
    }
  }
  const std::array<HashGroupPtr*, 2> sides{&left_group, &right_group};
  for (idx_t child = 0; child < groups.size(); ++child) {
    if (groups[child]) {
      *sides[child] = std::make_unique<AsOfSide>(
        client, *gsink.sort_strategies[child], *groups[child], ranges);
    }
  }
  merges_started = true;
}

class AsOfProbeBuffer {
 public:
  using Orders = std::vector<BoundOrderByNode>;
  using Task = AsOfSourceTask;
  using TaskPtr = optional_ptr<Task>;

  AsOfProbeBuffer(ClientContext& client, const PhysicalAsOfJoin& op,
                  AsOfGlobalSourceState& gsource);

 public:
  // Comparison utilities
  static bool IsStrictComparison(ExpressionType comparison) {
    switch (comparison) {
      case ExpressionType::COMPARE_LESSTHAN:
      case ExpressionType::COMPARE_GREATERTHAN:
        return true;
      case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
        return false;
      default:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("Unsupported comparison type for ASOF join"));
    }
  }

  void ResolveJoin(idx_t* matches);
  bool InSamePartition(const irs::ordering::WordRow& left,
                       const irs::ordering::WordRow& right) const;

  void BeginLeftScan(TaskPtr task);
  bool NextLeft();
  void ScanLeft();
  void EndLeftScan();

  // resolve joins that output max N elements (SEMI, ANTI, MARK)
  void ResolveSimpleJoin(ExecutionContext& context, DataChunk& chunk);
  // resolve joins that can potentially output N*M elements (LEFT, LEFT, FULL)
  void ResolveComplexJoin(ExecutionContext& context, DataChunk& chunk);
  // Chunk may be empty
  void GetData(ExecutionContext& context, DataChunk& chunk);
  bool HasMoreData() const {
    return !fetch_next_left || (task->begin_idx < task->end_idx);
  }

  ClientContext& client;
  const PhysicalAsOfJoin& op;
  //! The source state
  AsOfGlobalSourceState& gsource;
  //! Is the inequality strict?
  const bool strict;
  bool fetch_next_left;
  //! The current hash group
  optional_ptr<AsOfHashGroup> asof_hash_group;
  //! The task we are processing
  TaskPtr task;

  // LHS scanning
  OuterJoinMarker left_outer;
  std::optional<AsOfReader> left;
  idx_t left_base = 0;
  idx_t left_count = 0;
  idx_t left_end = 0;
  DataChunk lhs_payload;
  ExpressionExecutor lhs_executor;
  DataChunk lhs_keys;
  ValidityMask lhs_valid_mask;
  SelectionVector lhs_match_sel;

  // RHS scanning
  optional_ptr<OuterJoinMarker> right_outer;
  std::optional<AsOfReader> right;
  idx_t right_pos = 0;
  DataChunk rhs_input;

  // Predicate evaluation
  idx_t lhs_match_count;
};

AsOfProbeBuffer::AsOfProbeBuffer(ClientContext& client,
                                 const PhysicalAsOfJoin& op,
                                 AsOfGlobalSourceState& gsource)
  : client(client),
    op(op),
    gsource(gsource),
    strict(IsStrictComparison(op.comparison_type)),
    fetch_next_left(true),
    left_outer(IsLeftOuterJoin(op.join_type)),
    lhs_executor(client) {
  lhs_keys.Initialize(client, op.join_key_types);
  for (const auto& cond : op.conditions) {
    lhs_executor.AddExpression(cond.GetLHS());
  }

  lhs_payload.Initialize(client, op.children[0].get().GetTypes());
  rhs_input.Initialize(client, op.children[1].get().GetTypes());

  lhs_match_sel.Initialize();
  left_outer.Initialize(STANDARD_VECTOR_SIZE);
}

void AsOfProbeBuffer::BeginLeftScan(TaskPtr task_p) {
  task = task_p;
  asof_hash_group = gsource.asof_groups[task->group_idx].get();
  D_ASSERT(asof_hash_group->left_group);
  left.emplace(*asof_hash_group->left_group);
  left_base = task->begin_idx * STANDARD_VECTOR_SIZE;
  left_end =
    std::min<idx_t>(task->end_idx * STANDARD_VECTOR_SIZE, left->Count());

  // We are only probing the corresponding right side bin, which may be empty
  right_pos = 0;
  if (asof_hash_group->right_group) {
    right_outer = &asof_hash_group->right_outer;
    right.emplace(*asof_hash_group->right_group);
  }
}

bool AsOfProbeBuffer::NextLeft() { return task->begin_idx < task->end_idx; }

void AsOfProbeBuffer::ScanLeft() {
  // Scan the next sorted chunk
  lhs_payload.Reset();
  left->rows.Locate(left_base, left_count, left->gatherer.Rows());
  left->gatherer.Gather(left_count, lhs_payload);
  left_base += left_count;
  task->begin_idx =
    left_base == left_end ? task->end_idx : left_base / STANDARD_VECTOR_SIZE;

  // Compute the join keys
  lhs_keys.Reset();
  lhs_executor.Execute(lhs_payload, lhs_keys);

  // Combine the NULLs
  const auto count = lhs_payload.size();
  lhs_valid_mask.Reset();
  for (auto col_idx : op.null_sensitive) {
    const auto& col = lhs_keys.data[col_idx];
    lhs_valid_mask.Combine(col, count);
  }

  // Filter out NULL matches
  if (lhs_valid_mask.CanHaveNull()) {
    const auto match_count = lhs_match_count;
    lhs_match_count = 0;
    for (idx_t i = 0; i < match_count; ++i) {
      const auto idx = lhs_match_sel.get_index(i);
      if (lhs_valid_mask.RowIsValidUnsafe(idx)) {
        lhs_match_sel.set_index(lhs_match_count++, idx);
      }
    }
  }
}

void AsOfProbeBuffer::EndLeftScan() {
  D_ASSERT(task->stage == AsOfJoinSourceStage::LEFT);
  D_ASSERT(asof_hash_group);
  asof_hash_group->left_completed++;

  right.reset();
  right_outer = nullptr;
  left.reset();
}

bool AsOfProbeBuffer::InSamePartition(
  const irs::ordering::WordRow& left_row,
  const irs::ordering::WordRow& right_row) const {
  if (!right->side.has_partitions) {
    return true;
  }
  const irs::RowFormat::Plan::Rows left_keys{left->side.partition};
  const irs::RowFormat::Plan::Rows right_keys{right->side.partition};
  const auto left_key = left->side.partition.SortKeys().ItemOf(left_row.row);
  const auto right_key = right->side.partition.SortKeys().ItemOf(right_row.row);
  return left_key.word == right_key.word &&
         !right_keys.Less(right_key, left_keys, left_key, 0);
}

void AsOfProbeBuffer::ResolveJoin(idx_t* matches) {
  left->rows.Forget();
  left_count = std::min<idx_t>(left_end - left_base, STANDARD_VECTOR_SIZE);

  // If there was no right partition, there are no matches
  lhs_match_count = 0;
  if (!right) {
    return;
  }
  right->rows.Forget();

  // Searching for right <= left
  for (idx_t i = 0; i < left_count; ++i) {
    if (right->rows.HoldsMany()) {
      left_count = i;
      break;
    }
    const auto left_row = left->rows.At(left_base + i);
    const auto comes_before = [&](const irs::ordering::WordRow& right_row) {
      if (right_row.word != left_row.word) {
        return right_row.word < left_row.word;
      }
      return strict ? right->keys.Less(right_row, left->keys, left_row, 0)
                    : !left->keys.Less(left_row, right->keys, right_row, 0);
    };
    // If right > left, then there is no match
    const auto end =
      right->rows.RowsBefore(right_pos, right->Count(), comes_before);
    if (end == right_pos) {
      continue;
    }
    right_pos = end - 1;

    // Check partitions for strict equality
    if (!InSamePartition(left_row, right->rows.At(right_pos))) {
      continue;
    }

    // Emit match data
    if (matches) {
      matches[i] = right_pos;
    }
    lhs_match_sel.set_index(lhs_match_count++, i);
  }
}

void AsOfProbeBuffer::ResolveSimpleJoin(ExecutionContext& context,
                                        DataChunk& chunk) {
  // perform the actual join
  ResolveJoin(nullptr);

  // Scan the lhs values (after comparing keys) and filter out the LHS NULLs
  ScanLeft();

  // Convert the match selection to simple join mask
  bool found_match[STANDARD_VECTOR_SIZE] = {false};
  for (idx_t i = 0; i < lhs_match_count; ++i) {
    found_match[lhs_match_sel.get_index(i)] = true;
  }

  // now construct the result based on the join result
  switch (op.join_type) {
    case JoinType::SEMI:
      PhysicalJoin::ConstructSemiJoinResult(lhs_payload, chunk, found_match);
      break;
    case JoinType::ANTI:
      PhysicalJoin::ConstructAntiJoinResult(lhs_payload, chunk, found_match);
      break;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Unimplemented join type for AsOf join"));
  }
}

void AsOfProbeBuffer::ResolveComplexJoin(ExecutionContext& context,
                                         DataChunk& chunk) {
  // perform the actual join
  idx_t matches[STANDARD_VECTOR_SIZE];
  ResolveJoin(matches);

  // Scan the lhs values (after comparing keys) and filter out the LHS NULLs
  ScanLeft();

  // Extract the rhs input columns from the match
  rhs_input.Reset();
  if (lhs_match_count) {
    const auto rhs_rows = right->gatherer.Rows();
    for (idx_t i = 0; i < lhs_match_count; ++i) {
      rhs_rows[i] = right->rows.Row(matches[lhs_match_sel[i]]);
    }
    right->gatherer.Gather(lhs_match_count, rhs_input);
  }

  // Slice the left payload into the result
  for (column_t i = 0; i < lhs_payload.ColumnCount(); ++i) {
    chunk.data[i].Slice(lhs_payload.data[i], lhs_match_sel, lhs_match_count);
  }

  // Reference the projected right payload into the result
  for (column_t col_idx = 0; col_idx < op.right_projection_map.size();
       ++col_idx) {
    const auto rhs_idx = op.right_projection_map[col_idx];
    const auto& source = rhs_input.data[rhs_idx];
    auto& target = chunk.data[lhs_payload.ColumnCount() + col_idx];
    target.Reference(source);
  }

  // Update the match masks for the rows we ended up with
  left_outer.Reset();
  for (idx_t i = 0; i < lhs_match_count; ++i) {
    const auto idx = lhs_match_sel.get_index(i);
    left_outer.SetMatch(idx);
    const auto first = matches[idx];
    right_outer->SetMatch(first);
  }

  // If we are doing a left join, come back for the NULLs
  fetch_next_left = !left_outer.Enabled();
}

void AsOfProbeBuffer::GetData(ExecutionContext& context, DataChunk& chunk) {
  // Handle dangling left join results from current chunk
  if (!fetch_next_left) {
    fetch_next_left = true;
    if (left_outer.Enabled()) {
      // left join: before we move to the next chunk, see if we need to output
      // any vectors that didn't have a match found
      left_outer.ConstructLeftJoinResult(lhs_payload, chunk);
      left_outer.Reset();
    }
    return;
  }

  // Stop if there is no more data
  if (!NextLeft()) {
    return;
  }

  switch (op.join_type) {
    case JoinType::SEMI:
    case JoinType::ANTI:
    case JoinType::MARK:
      // simple joins can have max STANDARD_VECTOR_SIZE matches per chunk
      ResolveSimpleJoin(context, chunk);
      break;
    case JoinType::LEFT:
    case JoinType::INNER:
    case JoinType::RIGHT:
    case JoinType::OUTER:
      ResolveComplexJoin(context, chunk);
      break;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Unimplemented type for as-of join!"));
  }
}

std::unique_ptr<GlobalSourceState> PhysicalAsOfJoin::GetGlobalSourceState(
  ClientContext& client) const {
  return std::make_unique<AsOfGlobalSourceState>(client, *this);
}

class AsOfLocalSourceState : public LocalSourceState {
 public:
  using Task = AsOfSourceTask;
  using TaskPtr = optional_ptr<Task>;

  AsOfLocalSourceState(ExecutionContext& context,
                       AsOfGlobalSourceState& gsource,
                       const PhysicalAsOfJoin& op);

  //! Task management
  bool TaskFinished() const;
  //! Release the local state of the current task (if any) and record its
  //! completion in its hash group
  void FinishTask();
  //! Set up the local state for executing a task acquired through
  //! AsOfGlobalSourceState::TryNextTaskLocked
  void InitializeTask();

  void ExecuteSortTask(ExecutionContext& context, DataChunk& chunk,
                       OperatorSourceInput& source);
  void ExecuteMaterializeTask(ExecutionContext& context, DataChunk& chunk,
                              OperatorSourceInput& source);
  void ExecuteLeftTask(ExecutionContext& context, DataChunk& chunk,
                       OperatorSourceInput& source);
  void ExecuteRightTask(ExecutionContext& context, DataChunk& chunk,
                        OperatorSourceInput& source);

  void ExecuteTask(ExecutionContext& context, DataChunk& chunk,
                   OperatorSourceInput& source) {
    switch (task->stage) {
      case AsOfJoinSourceStage::SORT:
        ExecuteSortTask(context, chunk, source);
        break;
      case AsOfJoinSourceStage::MATERIALIZE:
        ExecuteMaterializeTask(context, chunk, source);
        break;
      case AsOfJoinSourceStage::LEFT:
        ExecuteLeftTask(context, chunk, source);
        break;
      case AsOfJoinSourceStage::RIGHT:
        ExecuteRightTask(context, chunk, source);
        break;
      case AsOfJoinSourceStage::INIT:
      case AsOfJoinSourceStage::DONE:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Invalid state for AsOf Task"));
    }
  }

  void BeginRightScan();
  void EndRightScan();

  AsOfGlobalSourceState& gsource;
  ExecutionContext& context;

  //! The left side partition being probed
  AsOfProbeBuffer probe_buffer;

  //! The task this thread is working on
  TaskPtr task;
  //! The task storage
  Task task_local;
  //! The start of the range of the current task, and the progress reported for
  //! it
  idx_t task_begin = 0;
  TaskProgressTracker task_progress;
  //! The read cursor
  std::optional<AsOfReader> reader;
  //! The right outer buffer
  DataChunk rhs_chunk;
  //! Pointer to the right marker
  const bool* rhs_matches = {};

  //! Whether this task has produced any rows yet.
  //! A task that has produced rows must not block waiting for other tasks: the
  //! sink may be waiting for it.
  bool produced = false;
};

AsOfLocalSourceState::AsOfLocalSourceState(ExecutionContext& context,
                                           AsOfGlobalSourceState& gsource,
                                           const PhysicalAsOfJoin& op)
  : gsource(gsource),
    context(context),
    probe_buffer(context.client, op, gsource) {
  rhs_chunk.Initialize(context.client, op.children[1].get().GetTypes());
}

bool AsOfLocalSourceState::TaskFinished() const {
  if (!task) {
    return true;
  }

  if (task->stage == AsOfJoinSourceStage::LEFT &&
      !probe_buffer.fetch_next_left) {
    return false;
  }

  return task->begin_idx >= task->end_idx;
}

void AsOfLocalSourceState::BeginRightScan() {
  const auto hash_bin = task->group_idx;

  auto& asof_groups = gsource.asof_groups;
  if (hash_bin >= asof_groups.size()) {
    return;
  }

  auto& right_group = asof_groups[hash_bin]->right_group;
  D_ASSERT(right_group);
  reader.emplace(*right_group);

  rhs_matches = asof_groups[hash_bin]->right_outer.GetMatches();
}

void AsOfLocalSourceState::EndRightScan() {
  D_ASSERT(task->stage == AsOfJoinSourceStage::RIGHT);

  auto& asof_groups = gsource.asof_groups;
  const auto hash_bin = task->group_idx;
  const auto& asof_hash_group = asof_groups[hash_bin];
  asof_hash_group->right_completed++;
}

std::unique_ptr<LocalSourceState> PhysicalAsOfJoin::GetLocalSourceState(
  ExecutionContext& context, GlobalSourceState& gstate) const {
  auto& gsource = downCast<AsOfGlobalSourceState>(gstate);
  return std::make_unique<AsOfLocalSourceState>(context, gsource, *this);
}

void AsOfGlobalSourceState::FinishTask(
  TaskPtr task, AsOfHashGroup::FinishedRuns& finished_runs) {
  // Inside the lock
  if (!task) {
    return;
  }

  ++finished;

  const auto group_idx = task->group_idx;
  auto& finished_hash_group = asof_groups[group_idx];
  D_ASSERT(finished_hash_group);

  if (finished_hash_group->FinishTask(*task, finished_runs)) {
    // Remove it from the active groups
    std::erase(active_groups, group_idx);
  }
}

void AsOfLocalSourceState::FinishTask() {
  D_ASSERT(TaskFinished());
  // Because downstream operators may be using our internal buffers,
  // we can't "finish" a task until we are about to get the next one.
  if (!task) {
    return;
  }
  task_progress.Finish(gsource.task_progress);
  switch (task->stage) {
    case AsOfJoinSourceStage::SORT:
      gsource.asof_groups[task_local.group_idx]->sorted++;
      break;
    case AsOfJoinSourceStage::MATERIALIZE:
      gsource.asof_groups[task_local.group_idx]->materialized++;
      break;
    case AsOfJoinSourceStage::LEFT:
      probe_buffer.EndLeftScan();
      break;
    case AsOfJoinSourceStage::RIGHT:
      EndRightScan();
      break;
    case AsOfJoinSourceStage::INIT:
    case AsOfJoinSourceStage::DONE:
      break;
  }
}

void AsOfLocalSourceState::InitializeTask() {
  task_begin = task->begin_idx;
  task_progress.Start(1);

  switch (task->stage) {
    case AsOfJoinSourceStage::SORT:
    case AsOfJoinSourceStage::MATERIALIZE:
      break;
    case AsOfJoinSourceStage::LEFT:
      probe_buffer.BeginLeftScan(*task);
      break;
    case AsOfJoinSourceStage::RIGHT:
      BeginRightScan();
      break;
    case AsOfJoinSourceStage::INIT:
    case AsOfJoinSourceStage::DONE:
      break;
  }
}

bool AsOfGlobalSourceState::TryNextTaskLocked(
  TaskPtr& task, Task& task_local, AsOfHashGroup::FinishedRuns& finished_runs) {
  FinishTask(task, finished_runs);
  task = nullptr;

  if (!HasMoreTasks()) {
    return false;
  }

  // Run through the active groups looking for one that can assign a task
  for (const auto& group_idx : active_groups) {
    auto& asof_group = asof_groups[group_idx];
    if (asof_group->TryPrepareNextStage()) {
      UnblockTasks();
    }
    if (asof_group->TryNextTask(task_local)) {
      task = task_local;
      ++started;
      return true;
    }
  }

  // All active groups are busy or blocked, so start the next one (if any)
  while (next_group < partition_blocks.size()) {
    const auto group_idx = partition_blocks[next_group++].second;
    auto& asof_group = asof_groups[group_idx];
    if (!asof_group->TryNextTask(task_local)) {
      // Group has no tasks (empty?)
      continue;
    }

    active_groups.emplace_back(group_idx);
    task = task_local;
    ++started;
    return true;
  }

  return false;
}

void AsOfLocalSourceState::ExecuteSortTask(ExecutionContext& context,
                                           DataChunk& chunk,
                                           OperatorSourceInput& source) {
  auto& asof_group = *gsource.asof_groups[task_local.group_idx];

  // Left or right?
  const idx_t child = task_local.begin_idx >= asof_group.LeftChunks();
  auto& gsink = downCast<AsOfGlobalSinkState>(*gsource.op.sink_state);
  auto& sort_strategy = *gsink.sort_strategies[child];
  auto& hashed_sink = gsink.strategy_sinks[child];

  OperatorSinkFinalizeInput finalize{*hashed_sink, source.interrupt_state};
  sort_strategy.SortColumnData(context, asof_group.bin_idx, finalize);

  // Mark this range as done
  task->begin_idx = task->end_idx;
}

void AsOfLocalSourceState::ExecuteMaterializeTask(ExecutionContext& context,
                                                  DataChunk& chunk,
                                                  OperatorSourceInput& source) {
  auto& asof_group = *gsource.asof_groups[task_local.group_idx];
  asof_group.StartMerges(context.client);
  for (const auto& side :
       {std::ref(asof_group.left_group), std::ref(asof_group.right_group)}) {
    if (side.get()) {
      side.get()->sorted->Merge();
    }
  }

  // Mark this range as done
  task->begin_idx = task->end_idx;
}

void AsOfLocalSourceState::ExecuteLeftTask(ExecutionContext& context,
                                           DataChunk& chunk,
                                           OperatorSourceInput& source) {
  while (probe_buffer.HasMoreData()) {
    probe_buffer.GetData(context, chunk);
    if (chunk.size()) {
      return;
    }
  }
}

ProgressData PhysicalAsOfJoin::GetProgress(ClientContext& context,
                                           GlobalSourceState& gsource_p) const {
  auto& gsource = downCast<AsOfGlobalSourceState>(gsource_p);
  const auto count = gsource.total_tasks;
  if (!count) {
    ProgressData res;
    res.SetInvalid();
    return res;
  }
  return gsource.task_progress.GetProgress(count);
}

SourceResultType PhysicalAsOfJoin::GetDataInternal(
  ExecutionContext& context, DataChunk& chunk,
  OperatorSourceInput& input) const {
  auto& gsource = downCast<AsOfGlobalSourceState>(input.global_state);
  auto& lsource = downCast<AsOfLocalSourceState>(input.local_state);

  // Any call to GetData must produce tuples, otherwise the pipeline executor
  // thinks that we're done Therefore, we loop until we've produced tuples, or
  // until the operator is actually done
  while (gsource.HasUnfinishedTasks() && chunk.size() == 0) {
    if (lsource.TaskFinished()) {
      {
        AsOfHashGroup::FinishedRuns finished_runs;
        absl::MutexLock guard(gsource.lock);
        lsource.FinishTask();
        if (!gsource.TryNextTaskLocked(lsource.task, lsource.task_local,
                                       finished_runs)) {
          return gsource.BlockOrFinishSource(
            input.interrupt_state, gsource.HasMoreTasks(), lsource.produced);
        }
      }
      // Set up the task outside the lock
      lsource.InitializeTask();
    }
    absl::Cleanup stop = [&] { gsource.stopped = true; };
    lsource.ExecuteTask(context, chunk, input);
    std::move(stop).Cancel();
    if (lsource.task) {
      auto& task = *lsource.task;
      auto done = task.begin_idx > lsource.task_begin
                    ? task.begin_idx - lsource.task_begin
                    : 0;
      auto total = task.end_idx > lsource.task_begin
                     ? task.end_idx - lsource.task_begin
                     : 0;
      lsource.task_progress.Update(gsource.task_progress, done, total);
    }
    if (chunk.size() != 0) {
      lsource.produced = true;
    }
  }

  return chunk.size() > 0 ? SourceResultType::HAVE_MORE_OUTPUT
                          : SourceResultType::FINISHED;
}

void AsOfLocalSourceState::ExecuteRightTask(ExecutionContext& context,
                                            DataChunk& chunk,
                                            OperatorSourceInput& input) {
  const auto& op = gsource.op;
  while (task->begin_idx < task->end_idx) {
    const auto begin = task->begin_idx++ * STANDARD_VECTOR_SIZE;
    const auto end =
      std::min<idx_t>(begin + STANDARD_VECTOR_SIZE, reader->Count());
    reader->rows.Forget();

    // figure out which tuples didn't find a match in the RHS
    const auto rows = reader->gatherer.Rows();
    idx_t result_count = 0;
    for (idx_t row = begin; row < end; ++row) {
      if (!rhs_matches[row]) {
        rows[result_count++] = reader->rows.Row(row);
      }
    }
    if (!result_count) {
      continue;
    }

    // if there were any tuples that didn't find a match, output them
    rhs_chunk.Reset();
    reader->gatherer.Gather(result_count, rhs_chunk);
    const idx_t left_column_count = op.children[0].get().GetTypes().size();
    for (idx_t col_idx = 0; col_idx < left_column_count; ++col_idx) {
      ConstantVector::SetNull(chunk.data[col_idx], count_t(result_count));
    }
    for (idx_t col_idx = 0; col_idx < op.right_projection_map.size();
         ++col_idx) {
      chunk.data[left_column_count + col_idx].Reference(
        rhs_chunk.data[op.right_projection_map[col_idx]]);
    }
    return;
  }

  // Exhausted the task data
  reader.reset();
}

//===--------------------------------------------------------------------===//
// Pipeline Construction
//===--------------------------------------------------------------------===//
void PhysicalAsOfJoin::BuildPipelines(Pipeline& current,
                                      MetaPipeline& meta_pipeline) {
  D_ASSERT(children.size() == 2);
  if (meta_pipeline.HasRecursiveCTE()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("AsOf joins are not supported in recursive CTEs yet"));
  }
  op_state.reset();
  sink_state.reset();
  child = 1;

  // becomes a source after both children fully sink their data
  meta_pipeline.GetState().SetPipelineSource(current, *this);

  // Create one child meta pipeline that will hold the LHS and RHS pipelines
  auto& child_meta_pipeline =
    meta_pipeline.CreateChildMetaPipeline(current, *this);

  // Build out RHS first because that is the order the join planner expects.
  auto rhs_pipeline = child_meta_pipeline.GetBasePipeline();
  children[1].get().BuildPipelines(*rhs_pipeline, child_meta_pipeline);

  // Build out LHS
  auto& lhs_pipeline = child_meta_pipeline.CreatePipeline();
  children[0].get().BuildPipelines(lhs_pipeline, child_meta_pipeline);

  // Despite having the same sink, LHS and everything created after it need
  // their own (same) PipelineFinishEvent
  child_meta_pipeline.AddFinishEvent(lhs_pipeline);
}

}  // namespace duckdb
