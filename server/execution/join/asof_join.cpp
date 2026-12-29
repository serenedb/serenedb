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

#include <absl/synchronization/mutex.h>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/execution/collection/row_operations.hpp"
#include "server/execution/join/outer_join_marker.hpp"
#include "server/execution/pipeline/event.hpp"
#include "server/execution/pipeline/meta_pipeline.hpp"
#include "server/execution/sort/sorted_rows.hpp"
#include "server/execution/sort/strategy.hpp"
#include "server/execution/staged_source.hpp"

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
        throw NotImplementedException(
          "Unsupported join condition for ASOF join");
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
  SORT,
  MATERIALIZE,
  LEFT,
  RIGHT,
  DONE,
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

  AsOfHashGroup(const PhysicalAsOfJoin& op, const ChunkRow& left_stats,
                const ChunkRow& right_stats, const idx_t bin_idx);

  //! Is this a right join (do we have a RIGHT stage?)
  inline bool IsRightOuter() const { return right_outer.Enabled(); }

  //! The number of left chunks
  inline idx_t LeftChunks() const { return left_stats.chunks; }

  //! The number of right chunks
  inline idx_t RightChunks() const { return right_stats.chunks; }

  //! The maximum number of chunks that we will scan for each state
  idx_t MaximumChunks() const { return std::max(LeftChunks(), RightChunks()); }

  void StartMerges(ClientContext& client);

  //! The parent operator
  const PhysicalAsOfJoin& op;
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
};

AsOfHashGroup::AsOfHashGroup(const PhysicalAsOfJoin& op,
                             const ChunkRow& left_stats,
                             const ChunkRow& right_stats, const idx_t bin_idx)
  : op(op),
    bin_idx(bin_idx),
    left_stats(left_stats),
    right_stats(right_stats),
    right_outer(IsRightOuterJoin(op.join_type)) {
  right_outer.Initialize(right_stats.count);
}

class AsOfGlobalSourceState
  : public StagedGlobalSourceState<AsOfJoinSourceStage> {
 public:
  AsOfGlobalSourceState(ClientContext& client, const PhysicalAsOfJoin& op);

  //! The parent operator
  const PhysicalAsOfJoin& op;
  //! The hash groups
  std::vector<std::unique_ptr<AsOfHashGroup>> asof_groups;
  idx_t blocks_per_task = 0;

 protected:
  void StageFinished(const Task& last) final {
    auto& asof_group = *asof_groups[last.group];
    const bool left_joined = last.stage == AsOfJoinSourceStage::LEFT;
    if (left_joined) {
      asof_group.left_group.reset();
    }
    if (last.stage == AsOfJoinSourceStage::RIGHT ||
        (left_joined && !asof_group.IsRightOuter())) {
      asof_group.right_group.reset();
    }
  }
};

AsOfGlobalSourceState::AsOfGlobalSourceState(ClientContext& client,
                                             const PhysicalAsOfJoin& op)
  : op(op) {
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
    const auto hashed_source =
      sort_strategy.GetGlobalSourceState(client, *strategy_sink);
    child_groups[child] = sort_strategy.GetChunkRows(*hashed_source);
  }

  // Pivot into AsOfHashGroups using the unified partition key set.
  auto& lhs_groups = child_groups[0];
  auto& rhs_groups = child_groups[1];
  const auto group_count =
    std::max<idx_t>(lhs_groups.size(), rhs_groups.size());
  idx_t max_blocks = 0;
  for (idx_t bin_idx = 0; bin_idx < group_count; ++bin_idx) {
    ChunkRow lhs_stats;
    if (bin_idx < lhs_groups.size()) {
      lhs_stats = lhs_groups[bin_idx];
    }
    ChunkRow rhs_stats;
    if (bin_idx < rhs_groups.size()) {
      rhs_stats = rhs_groups[bin_idx];
    }
    if ((!lhs_stats.chunks && !IsRightOuterJoin(op.join_type)) ||
        (!rhs_stats.chunks && op.EmptyResultIfRHSIsEmpty())) {
      continue;
    }
    asof_groups.push_back(
      std::make_unique<AsOfHashGroup>(op, lhs_stats, rhs_stats, bin_idx));
    max_blocks = std::max(max_blocks, asof_groups.back()->MaximumChunks());
  }
  if (!max_blocks) {
    return;
  }

  // Schedule the largest group on as many threads as possible
  blocks_per_task =
    irs::math::DivCeil64(max_blocks, TaskScheduler::QueryThreads(client));

  std::vector<Group> groups;
  groups.reserve(asof_groups.size());
  for (const auto& asof_group : asof_groups) {
    const auto left =
      irs::math::DivCeil64(asof_group->LeftChunks(), blocks_per_task);
    const auto right =
      irs::math::DivCeil64(asof_group->RightChunks(), blocks_per_task);
    const auto both = std::max(left, right);
    groups.push_back({
      .size = asof_group->MaximumChunks(),
      .tasks = {both, both, left, asof_group->IsRightOuter() ? right : 0},
    });
  }
  tasks = Tasks{groups};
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
  AsOfProbeBuffer(ClientContext& client, const PhysicalAsOfJoin& op);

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
        throw NotImplementedException(
          "Unsupported comparison type for ASOF join");
    }
  }

  void ResolveJoin(idx_t* matches);
  bool InSamePartition(const irs::ordering::WordRow& left,
                       const irs::ordering::WordRow& right) const;

  void BeginLeftScan(AsOfHashGroup& asof_group, idx_t begin, idx_t end);
  void ScanLeft();
  void EndLeftScan();

  // resolve joins that output max N elements (SEMI, ANTI, MARK)
  void ResolveSimpleJoin(ExecutionContext& context, DataChunk& chunk);
  // resolve joins that can potentially output N*M elements (LEFT, LEFT, FULL)
  void ResolveComplexJoin(ExecutionContext& context, DataChunk& chunk);
  // Chunk may be empty
  void GetData(ExecutionContext& context, DataChunk& chunk);
  bool HasMoreData() const { return !fetch_next_left || left_base < left_end; }

  ClientContext& client;
  const PhysicalAsOfJoin& op;
  //! Is the inequality strict?
  const bool strict;
  bool fetch_next_left;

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
                                 const PhysicalAsOfJoin& op)
  : client(client),
    op(op),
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

void AsOfProbeBuffer::BeginLeftScan(AsOfHashGroup& asof_group, idx_t begin,
                                    idx_t end) {
  left.emplace(*asof_group.left_group);
  left_base = begin;
  left_end = std::min(end, left->Count());

  // We are only probing the corresponding right side bin, which may be empty
  right_pos = 0;
  if (asof_group.right_group) {
    right_outer = &asof_group.right_outer;
    right.emplace(*asof_group.right_group);
  }
}

void AsOfProbeBuffer::ScanLeft() {
  // Scan the next sorted chunk
  lhs_payload.Reset();
  left->rows.Locate(left_base, left_count, left->gatherer.Rows());
  left->gatherer.Gather(left_count, lhs_payload);
  left_base += left_count;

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
      throw NotImplementedException("Unimplemented join type for AsOf join");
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
      throw NotImplementedException("Unimplemented type for as-of join!");
  }
}

std::unique_ptr<GlobalSourceState> PhysicalAsOfJoin::GetGlobalSourceState(
  ClientContext& client) const {
  return std::make_unique<AsOfGlobalSourceState>(client, *this);
}

class AsOfLocalSourceState
  : public StagedLocalSourceState<AsOfJoinSourceStage> {
 public:
  AsOfLocalSourceState(ClientContext& client, AsOfGlobalSourceState& gsource,
                       const PhysicalAsOfJoin& op);

  void StartTask();
  bool ExecuteTask(ExecutionContext& context, DataChunk& chunk,
                   InterruptState& interrupt);
  void FinishTask();

  void ExecuteSortTask(ExecutionContext& context, InterruptState& interrupt);
  void ExecuteMaterializeTask(ExecutionContext& context);
  bool ExecuteLeftTask(ExecutionContext& context, DataChunk& chunk);
  bool ExecuteRightTask(DataChunk& chunk);

  AsOfGlobalSourceState& gsource;

  optional_ptr<AsOfHashGroup> asof_group;
  idx_t begin_row = 0;

  //! The left side partition being probed
  AsOfProbeBuffer probe_buffer;

  //! The read cursor
  std::optional<AsOfReader> reader;
  idx_t right_row = 0;
  idx_t right_end = 0;
  //! The right outer buffer
  DataChunk rhs_chunk;
  //! Pointer to the right marker
  const bool* rhs_matches = {};
};

AsOfLocalSourceState::AsOfLocalSourceState(ClientContext& client,
                                           AsOfGlobalSourceState& gsource,
                                           const PhysicalAsOfJoin& op)
  : gsource(gsource), probe_buffer(client, op) {
  rhs_chunk.Initialize(client, op.children[1].get().GetTypes());
}

std::unique_ptr<LocalSourceState> PhysicalAsOfJoin::GetLocalSourceState(
  ExecutionContext& context, GlobalSourceState& gstate) const {
  auto& gsource = downCast<AsOfGlobalSourceState>(gstate);
  return std::make_unique<AsOfLocalSourceState>(context.client, gsource, *this);
}

void AsOfLocalSourceState::StartTask() {
  asof_group = gsource.asof_groups[task->group].get();
  const auto rows_per_task = gsource.blocks_per_task * STANDARD_VECTOR_SIZE;
  begin_row = task->index * rows_per_task;
  const auto end_row = begin_row + rows_per_task;
  if (task->stage == AsOfJoinSourceStage::LEFT) {
    probe_buffer.BeginLeftScan(*asof_group, begin_row, end_row);
  } else if (task->stage == AsOfJoinSourceStage::RIGHT) {
    reader.emplace(*asof_group->right_group);
    right_row = begin_row;
    right_end = std::min(end_row, reader->Count());
    rhs_matches = asof_group->right_outer.GetMatches();
  }
}

bool AsOfLocalSourceState::ExecuteTask(ExecutionContext& context,
                                       DataChunk& chunk,
                                       InterruptState& interrupt) {
  switch (task->stage) {
    case AsOfJoinSourceStage::SORT:
      ExecuteSortTask(context, interrupt);
      return false;
    case AsOfJoinSourceStage::MATERIALIZE:
      ExecuteMaterializeTask(context);
      return false;
    case AsOfJoinSourceStage::LEFT:
      return ExecuteLeftTask(context, chunk);
    case AsOfJoinSourceStage::RIGHT:
      return ExecuteRightTask(chunk);
    case AsOfJoinSourceStage::DONE:
      break;
  }
  SDB_UNREACHABLE();
}

void AsOfLocalSourceState::FinishTask() {
  probe_buffer.EndLeftScan();
  reader.reset();
}

void AsOfLocalSourceState::ExecuteSortTask(ExecutionContext& context,
                                           InterruptState& interrupt) {
  auto& gsink = downCast<AsOfGlobalSinkState>(*gsource.op.sink_state);
  const std::array<idx_t, 2> chunks{asof_group->LeftChunks(),
                                    asof_group->RightChunks()};
  for (idx_t child = 0; child < chunks.size(); ++child) {
    if (!chunks[child]) {
      continue;
    }
    OperatorSinkFinalizeInput finalize{*gsink.strategy_sinks[child], interrupt};
    gsink.sort_strategies[child]->SortColumnData(context, asof_group->bin_idx,
                                                 finalize);
  }
}

void AsOfLocalSourceState::ExecuteMaterializeTask(ExecutionContext& context) {
  asof_group->StartMerges(context.client);
  for (const auto& side :
       {std::ref(asof_group->left_group), std::ref(asof_group->right_group)}) {
    if (side.get()) {
      side.get()->sorted->Merge();
    }
  }
}

bool AsOfLocalSourceState::ExecuteLeftTask(ExecutionContext& context,
                                           DataChunk& chunk) {
  while (probe_buffer.HasMoreData() && chunk.size() == 0) {
    probe_buffer.GetData(context, chunk);
  }
  task_progress.Update(gsource.task_progress,
                       probe_buffer.left_base - begin_row,
                       probe_buffer.left_end - begin_row);
  return probe_buffer.HasMoreData();
}

ProgressData PhysicalAsOfJoin::GetProgress(ClientContext& context,
                                           GlobalSourceState& gsource_p) const {
  return downCast<AsOfGlobalSourceState>(gsource_p).GetProgress();
}

SourceResultType PhysicalAsOfJoin::GetDataInternal(
  ExecutionContext& context, DataChunk& chunk,
  OperatorSourceInput& input) const {
  auto& gsource = downCast<AsOfGlobalSourceState>(input.global_state);
  auto& lsource = downCast<AsOfLocalSourceState>(input.local_state);
  return gsource.GetData(context, chunk, lsource, input.interrupt_state);
}

bool AsOfLocalSourceState::ExecuteRightTask(DataChunk& chunk) {
  const auto& op = gsource.op;
  while (right_row < right_end) {
    const auto end =
      std::min<idx_t>(right_row + STANDARD_VECTOR_SIZE, right_end);
    reader->rows.Forget();

    // figure out which tuples didn't find a match in the RHS
    const auto rows = reader->gatherer.Rows();
    idx_t result_count = 0;
    for (idx_t row = right_row; row < end; ++row) {
      if (!rhs_matches[row]) {
        rows[result_count++] = reader->rows.Row(row);
      }
    }
    right_row = end;
    task_progress.Update(gsource.task_progress, right_row - begin_row,
                         right_end - begin_row);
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
    break;
  }
  return right_row < right_end;
}

//===--------------------------------------------------------------------===//
// Pipeline Construction
//===--------------------------------------------------------------------===//
void PhysicalAsOfJoin::BuildPipelines(Pipeline& current,
                                      MetaPipeline& meta_pipeline) {
  D_ASSERT(children.size() == 2);
  if (meta_pipeline.HasRecursiveCTE()) {
    throw NotImplementedException(
      "AsOf joins are not supported in recursive CTEs yet");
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
