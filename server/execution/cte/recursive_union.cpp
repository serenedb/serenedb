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

#include <absl/algorithm/container.h>

#include <bit>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/execution/collection/radix_partitioning.hpp"
#include "server/execution/cte/recursive_union_state.hpp"
#include "server/execution/scan/column_data_scan.hpp"

namespace duckdb {

struct RecursiveCTEDistinctPartition {
  RecursiveCTEDistinctPartition(ClientContext& context,
                                const std::vector<LogicalType>& types)
    : ht(context, BufferAllocator::Get(context), types) {}

  absl::Mutex lock;
  GroupedAggregateHashTable ht;
};

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
RecursiveCTEUnionState::RecursiveCTEUnionState(ClientContext& context,
                                               const PhysicalRecursiveCTE& op)
  : RecursiveCTEState(context, op), intermediate_table(context, op.GetTypes()) {
  if (!op.UnionAll()) {
    ht = std::make_unique<GroupedAggregateHashTable>(
      context, BufferAllocator::Get(context), op.distinct_types);
  }
  if (op.recurring_table) {
    // the recurring collection is owned by the operator and must start empty
    // for every invocation: a nested recursion re-entered per outer iteration,
    // and a re-executed prepared plan, would otherwise read the previous
    // invocation's rows
    op.recurring_table->Reset();
  }
}

RecursiveCTEUnionState::~RecursiveCTEUnionState() { LogMetrics({}); }

class RecursiveCTEUnionLocalState : public LocalSinkState {
 public:
  RecursiveCTEUnionLocalState(ClientContext& context,
                              const PhysicalRecursiveCTE& op)
    : op(op),
      hashes(LogicalType::HASH),
      partition_hashes(LogicalType::HASH),
      dummy_addresses(LogicalType::POINTER),
      new_groups(STANDARD_VECTOR_SIZE) {
    output = std::make_unique<ColumnDataCollection>(context, op.GetTypes());
    output->InitializeAppend(append_state);
    if (!op.UnionAll()) {
      partition_chunk.Initialize(Allocator::Get(context), op.GetTypes());
    }
  }

  const PhysicalRecursiveCTE& op;
  std::unique_ptr<ColumnDataCollection> output;
  ColumnDataAppendState append_state;
  Vector hashes;
  Vector partition_hashes;
  Vector dummy_addresses;
  SelectionVector new_groups;
  DataChunk partition_chunk;
  std::vector<SelectionVector> partition_selections;
  std::vector<idx_t> partition_counts;

  void InitializePartitions(idx_t partition_count) {
    if (partition_selections.size() == partition_count) {
      return;
    }
    partition_selections.clear();
    partition_selections.reserve(partition_count);
    for (idx_t partition_idx = 0; partition_idx < partition_count;
         partition_idx++) {
      partition_selections.emplace_back(STANDARD_VECTOR_SIZE);
    }
    partition_counts.resize(partition_count);
  }

  bool SupportsReuse() const override { return true; }

  void Reset(ExecutionContext& context, GlobalSinkState& gstate) override {
    auto& recursive_state = downCast<RecursiveCTEUnionState>(gstate);
    if (op.UnionAll() && !recursive_state.UsesLocalUnionAllOutput()) {
      return;
    }
    output->ResetForReuse();
    output->InitializeAppend(append_state);
  }
};

std::unique_ptr<LocalSinkState> RecursiveCTEUnionState::GetLocalSinkState(
  ExecutionContext& context) const {
  return std::make_unique<RecursiveCTEUnionLocalState>(context.client, op);
}

void RecursiveCTEUnionState::InitializeSharedOutputAppend() {
  CurrentOutputTable().InitializeAppend(CurrentOutputAppendState());
}

void RecursiveCTEUnionState::AppendOutput(DataChunk& chunk) {
  const auto collect_metrics = metrics.Enabled();
  const auto before_lock = collect_metrics ? TimePoint::Tick() : TimePoint();
  absl::MutexLock guard(intermediate_table_lock);
  const auto after_lock = collect_metrics ? TimePoint::Tick() : TimePoint();
  CurrentOutputTable().Append(CurrentOutputAppendState(), chunk);
  if (collect_metrics) {
    const auto after_work = TimePoint::Tick();
    RecordSinkMetrics(
      NumericCast<idx_t>(TimePoint::ElapsedNanos(before_lock, after_lock)),
      NumericCast<idx_t>(TimePoint::ElapsedNanos(after_lock, after_work)),
      chunk.size());
  }
}

void RecursiveCTEUnionState::CombineOutput(ColumnDataCollection& output) {
  const auto collect_metrics = metrics.Enabled();
  const auto before_lock = collect_metrics ? TimePoint::Tick() : TimePoint();
  absl::MutexLock guard(intermediate_table_lock);
  const auto after_lock = collect_metrics ? TimePoint::Tick() : TimePoint();
  const auto row_count = output.Count();
  CurrentOutputTable().Combine(output);
  if (collect_metrics) {
    const auto after_work = TimePoint::Tick();
    RecordSinkMetrics(
      NumericCast<idx_t>(TimePoint::ElapsedNanos(before_lock, after_lock)),
      NumericCast<idx_t>(TimePoint::ElapsedNanos(after_lock, after_work)),
      row_count);
  }
}

void RecursiveCTEUnionState::SinkSerialDistinct(
  DataChunk& chunk, RecursiveCTEUnionLocalState& lstate) {
  D_ASSERT(ht);
  const auto collect_metrics = metrics.Enabled();
  const auto candidate_count = chunk.size();
  const auto before_lock = collect_metrics ? TimePoint::Tick() : TimePoint();
  idx_t new_group_count;
  {
    absl::MutexLock guard(intermediate_table_lock);
    const auto after_lock = collect_metrics ? TimePoint::Tick() : TimePoint();
    if (collect_metrics) {
      metrics.RecordHashRows(candidate_count);
    }
    new_group_count =
      ht->FindOrCreateGroups(chunk, lstate.dummy_addresses, lstate.new_groups);
    chunk.Slice(lstate.new_groups, new_group_count);
    if (collect_metrics) {
      const auto after_work = TimePoint::Tick();
      GetEpochMetrics().RecordDistinctGrouping(
        candidate_count, new_group_count,
        NumericCast<idx_t>(TimePoint::ElapsedNanos(after_lock, after_work)));
      RecordSinkMetrics(
        NumericCast<idx_t>(TimePoint::ElapsedNanos(before_lock, after_lock)),
        NumericCast<idx_t>(TimePoint::ElapsedNanos(after_lock, after_work)),
        candidate_count);
    }
  }
  if (new_group_count > 0) {
    lstate.output->Append(lstate.append_state, chunk);
  }
}

void RecursiveCTEUnionState::SinkDistinct(DataChunk& chunk,
                                          RecursiveCTEUnionLocalState& lstate,
                                          bool emit_rows,
                                          bool record_sink_metrics) {
  auto& partitions = distinct_partitions;
  D_ASSERT(!partitions.empty());
  D_ASSERT((partitions.size() & (partitions.size() - 1)) == 0);
  lstate.InitializePartitions(partitions.size());
  absl::c_fill(lstate.partition_counts, 0);

  chunk.Hash(lstate.hashes);
  lstate.hashes.Flatten();
  auto hash_data = FlatVector::GetData<hash_t>(lstate.hashes);
  const auto radix_bits = std::countr_zero(partitions.size());
  for (idx_t row_idx = 0; row_idx < chunk.size(); row_idx++) {
    const auto partition_idx =
      RadixPartitioning::ApplyMask(hash_data[row_idx], radix_bits);
    auto& partition_count = lstate.partition_counts[partition_idx];
    lstate.partition_selections[partition_idx].set_index(partition_count++,
                                                         row_idx);
  }

  for (idx_t partition_idx = 0; partition_idx < partitions.size();
       partition_idx++) {
    const auto partition_count = lstate.partition_counts[partition_idx];
    if (partition_count == 0) {
      continue;
    }
    lstate.partition_chunk.Reset();
    lstate.partition_chunk.Slice(
      chunk, lstate.partition_selections[partition_idx], partition_count);
    lstate.partition_hashes.Slice(lstate.hashes,
                                  lstate.partition_selections[partition_idx],
                                  partition_count);
    auto& partition = *partitions[partition_idx];
    const auto collect_sink_metrics = metrics.Enabled() && record_sink_metrics;
    const auto before_lock =
      collect_sink_metrics ? TimePoint::Tick() : TimePoint();
    idx_t new_group_count;
    {
      absl::MutexLock guard(partition.lock);
      const auto after_lock =
        collect_sink_metrics ? TimePoint::Tick() : TimePoint();
      if (metrics.Enabled()) {
        metrics.RecordHashRows(partition_count);
      }
      new_group_count = partition.ht.FindOrCreateGroups(
        lstate.partition_chunk, lstate.partition_hashes, lstate.dummy_addresses,
        lstate.new_groups);
      lstate.partition_chunk.Slice(lstate.new_groups, new_group_count);
      if (collect_sink_metrics) {
        const auto after_work = TimePoint::Tick();
        GetEpochMetrics().RecordDistinctGrouping(
          partition_count, new_group_count,
          NumericCast<idx_t>(TimePoint::ElapsedNanos(after_lock, after_work)));
        RecordSinkMetrics(
          NumericCast<idx_t>(TimePoint::ElapsedNanos(before_lock, after_lock)),
          NumericCast<idx_t>(TimePoint::ElapsedNanos(after_lock, after_work)),
          partition_count);
      }
    }
    if (emit_rows && new_group_count > 0) {
      lstate.output->Append(lstate.append_state, lstate.partition_chunk);
    }
  }
}

void RecursiveCTEUnionState::PromoteDistinctState(ClientContext& context,
                                                  idx_t partition_count) {
  D_ASSERT(!op.UsingKey() && !op.UnionAll());
  if (!distinct_partitions.empty() || partition_count <= 1) {
    return;
  }
  D_ASSERT(ht);
  const auto migrated_rows = ht->Count();
  const auto promotion_start =
    metrics.Enabled() ? TimePoint::Tick() : TimePoint();
  distinct_partitions.reserve(partition_count);
  for (idx_t partition_idx = 0; partition_idx < partition_count;
       partition_idx++) {
    distinct_partitions.push_back(
      std::make_unique<RecursiveCTEDistinctPartition>(context,
                                                      op.distinct_types));
  }

  RecursiveCTEUnionLocalState migration_state(context, op);
  DataChunk groups;
  groups.Initialize(Allocator::Get(context), op.distinct_types);
  DataChunk payload;
  AggregateHTScanState scan_state;
  ht->InitializeScan(scan_state);
  while (ht->Scan(scan_state, groups, payload)) {
    context.InterruptCheck();
    if (groups.size() > 0) {
      SinkDistinct(groups, migration_state, false, false);
    }
  }
  ht.reset();
  if (metrics.Enabled()) {
    const auto promotion_end = TimePoint::Tick();
    const auto elapsed_us = NumericCast<idx_t>(
      TimePoint::ElapsedMicros(promotion_start, promotion_end));
    metrics.LogDistinctPromotion(partition_count, migrated_rows, elapsed_us);
  }
}

SinkResultType RecursiveCTEUnionState::Sink(ExecutionContext& context,
                                            DataChunk& chunk,
                                            OperatorSinkInput& input) {
  if (op.UnionAll()) {
    if (!UsesLocalUnionAllOutput()) {
      AppendOutput(chunk);
      return SinkResultType::NEED_MORE_INPUT;
    }
    auto& lstate = downCast<RecursiveCTEUnionLocalState>(input.local_state);
    D_ASSERT(lstate.output);
    lstate.output->Append(lstate.append_state, chunk);
    return SinkResultType::NEED_MORE_INPUT;
  }
  auto& lstate = downCast<RecursiveCTEUnionLocalState>(input.local_state);
  D_ASSERT(lstate.output);
  if (!HasDistinctPartitions()) {
    SinkSerialDistinct(chunk, lstate);
  } else {
    SinkDistinct(chunk, lstate);
  }
  return SinkResultType::NEED_MORE_INPUT;
}

SinkCombineResultType RecursiveCTEUnionState::Combine(
  ExecutionContext& context, OperatorSinkCombineInput& input) {
  if (op.UnionAll() && !UsesLocalUnionAllOutput()) {
    return SinkCombineResultType::FINISHED;
  }
  auto& lstate = downCast<RecursiveCTEUnionLocalState>(input.local_state);
  D_ASSERT(lstate.output);
  CombineOutput(*lstate.output);
  return SinkCombineResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
ColumnDataCollection& RecursiveCTEUnionState::CurrentOutputTable() {
  if (!output_is_working) {
    return intermediate_table;
  }
  D_ASSERT(op.working_table);
  return *op.working_table;
}

ColumnDataCollection& RecursiveCTEUnionState::CurrentInputTable() {
  if (output_is_working) {
    return intermediate_table;
  }
  D_ASSERT(op.working_table);
  return *op.working_table;
}

const ColumnDataCollection& RecursiveCTEUnionState::CurrentInputTable() const {
  if (output_is_working) {
    return intermediate_table;
  }
  D_ASSERT(op.working_table);
  return *op.working_table;
}

idx_t RecursiveCTEUnionState::RecurringStateRows() const {
  D_ASSERT(op.recurring_table);
  return op.recurring_table->Count();
}

idx_t RecursiveCTEUnionState::RecurringStateChunks() const {
  D_ASSERT(op.recurring_table);
  return op.recurring_table->ChunkCount();
}

ColumnDataAppendState& RecursiveCTEUnionState::CurrentOutputAppendState() {
  if (!output_is_working) {
    return intermediate_append_state;
  }
  return working_append_state;
}

void RecursiveCTEUnionState::AdvanceIterationBuffers() {
  output_is_working = !output_is_working;
}

void RecursiveCTEUnionState::ResetCurrentOutputTableForReuse() {
  CurrentOutputTable().ResetForReuse();
}

void RecursiveCTEUnionState::RebindRecursiveScans() {
  auto& input_table = CurrentInputTable();
  for (auto& scan_ref : op.recursive_scans) {
    auto& scan = scan_ref.get();
    scan.collection = input_table;
  }
}

void RecursiveCTEUnionState::InitializeOutputScan(
  RecursiveCTEUnionGlobalSourceState& source) {
  auto& output = CurrentOutputTable();
  output.InitializeScan(source.scan);
  source.chunks.clear();
  RecursiveCTEUnionGlobalSourceState::OutputChunk chunk;
  while (output.NextScanIndex(source.scan.scan_state, chunk.chunk_index,
                              chunk.segment_index, chunk.row_index)) {
    source.chunks.push_back(chunk);
  }
  source.next_chunk.store(0, std::memory_order_relaxed);
  source.StartIteration(output.Count());
}

void RecursiveCTEUnionState::PrepareNextIteration() {
  auto& frontier = CurrentOutputTable();
  const auto frontier_rows = frontier.Count();

  if (op.ref_recurring && frontier_rows != 0) {
    op.recurring_table->Append(frontier);
  }

  AdvanceIterationBuffers();
  ResetCurrentOutputTableForReuse();
  RebindRecursiveScans();

  if (op.UnionAll() || frontier_rows == 0) {
    return;
  }
  if (distinct_partitions.empty()) {
    const auto desired_capacity =
      GroupedAggregateHashTable::GetCapacityForCount(ht->Count() +
                                                     frontier_rows);
    if (desired_capacity > ht->Capacity()) {
      ht->Resize(desired_capacity);
    }
    return;
  }
  const auto expected_per_partition =
    (frontier_rows + distinct_partitions.size() - 1) /
    distinct_partitions.size();
  for (auto& partition : distinct_partitions) {
    const auto desired_capacity =
      GroupedAggregateHashTable::GetCapacityForCount(partition->ht.Count() +
                                                     expected_per_partition);
    if (desired_capacity > partition->ht.Capacity()) {
      partition->ht.Resize(desired_capacity);
    }
  }
}

SourceResultType RecursiveCTEUnionState::GetData(ExecutionContext& context,
                                                 DataChunk& chunk,
                                                 OperatorSourceInput& input) {
  using Phase = RecursiveCTEUnionSourcePhase;
  auto& source =
    downCast<RecursiveCTEUnionGlobalSourceState>(input.global_state);
  auto& local = downCast<RecursiveCTEUnionLocalSourceState>(input.local_state);
  while (true) {
    if (local.phase == Phase::INITIAL) {
      absl::MutexLock guard(source.lock);
      if (source.phase == Phase::ADVANCING) {
        return source.BlockSource(input.interrupt_state);
      }
      if (source.phase == Phase::FINISHED) {
        return SourceResultType::FINISHED;
      }
      if (source.phase == Phase::INITIAL) {
        InitializeOutputScan(source);
        source.phase = Phase::SCANNING;
      }
      source.active_scans++;
      local.phase = Phase::SCANNING;
    }
    if (local.phase == Phase::SCANNING) {
      const auto chunk_idx =
        source.next_chunk.fetch_add(1, std::memory_order_relaxed);
      if (chunk_idx < source.chunks.size()) {
        const auto& entry = source.chunks[chunk_idx];
        CurrentOutputTable().ScanAtIndex(source.scan, local.scan_state, chunk,
                                         entry.chunk_index, entry.segment_index,
                                         entry.row_index);
        source.AddEmittedRows(chunk.size());
        return SourceResultType::HAVE_MORE_OUTPUT;
      }
      local.scan_state.current_chunk_state.handles.clear();
      {
        absl::MutexLock guard(source.lock);
        if (--source.active_scans > 0) {
          local.phase = Phase::INITIAL;
          return source.BlockSource(input.interrupt_state);
        }
        if (!source.CanBlock()) {
          source.Finish();
          source.phase = Phase::FINISHED;
          return SourceResultType::FINISHED;
        }
        source.phase = Phase::ADVANCING;
      }
      local.phase = Phase::ADVANCING;
      PrepareNextIteration();
    }

    if (op.ExecuteRecursivePipelines(context, input.interrupt_state) ==
        RecursiveEpochResult::BLOCKED) {
      return SourceResultType::BLOCKED;
    }

    const auto has_output = CurrentOutputTable().Count() != 0;
    std::vector<InterruptState> woken_tasks;
    {
      absl::MutexLock guard(source.lock);
      if (has_output) {
        InitializeOutputScan(source);
        source.phase = Phase::SCANNING;
        source.active_scans++;
        woken_tasks = source.TakeBlockedTasks(source.chunks.size() - 1);
      } else {
        source.Finish();
        source.phase = Phase::FINISHED;
        woken_tasks = source.TakeBlockedTasks();
      }
    }
    for (auto& task : woken_tasks) {
      task.Callback();
    }
    if (!has_output) {
      return SourceResultType::FINISHED;
    }
    local.phase = Phase::SCANNING;
  }
}

}  // namespace duckdb
