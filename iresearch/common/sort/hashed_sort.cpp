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

#include "iresearch/common/sorting/hashed_sort.hpp"

#include <algorithm>
#include <bit>

#include "iresearch/common/fault_points.hpp"
#include "iresearch/common/radix_partitioning.hpp"
#include "iresearch/common/sorting/hash_grouping.hpp"
#include "iresearch/common/sorting/partition_key_tracker.hpp"
#include "iresearch/common/sorting/sorted_run.hpp"
#include "iresearch/common/types/hyperloglog.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/parallel/thread_context.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// HashedSortGroup
//===--------------------------------------------------------------------===//
class HashedSortGroup {
 public:
  using Orders = std::vector<BoundOrderByNode>;
  using Types = std::vector<LogicalType>;

  HashedSortGroup(ClientContext& client, Sort& sort, idx_t group_idx);

  const idx_t group_idx;
  std::atomic<idx_t> count;

  // Sink
  Sort& sort;
  std::unique_ptr<GlobalSinkState> sort_global;
  std::vector<HashGrouping::Batch> batches;

  // Source
  std::unique_ptr<HashGrouping> grouping;
  absl::Mutex scan_lock;
  TupleDataParallelScanState parallel_scan;
  std::atomic<idx_t> tasks_completed;
  std::unique_ptr<GlobalSourceState> sort_source;
  std::unique_ptr<ColumnDataCollection> direct_column_data;
  std::vector<std::unique_ptr<ColumnDataCollection>> direct_column_fragments;
};

HashedSortGroup::HashedSortGroup(ClientContext& client, Sort& sort,
                                 idx_t group_idx)
  : group_idx(group_idx), count(0), sort(sort), tasks_completed(0) {
  sort_global = sort.GetGlobalSinkState(client);
}

struct HashedSortBatchEnd {
  idx_t batch;
  std::vector<idx_t> rows;
};

class BatchEndSplitter : public PartitionedTupleDataRepartitionKeyTracker {
 public:
  BatchEndSplitter(std::vector<HashedSortBatchEnd>& ends_p,
                   const idx_t from_bits_p,
                   const PartitionedTupleData& target_p,
                   std::unique_ptr<RepartitionKeyTracker> key_tracker_p)
    : ends(ends_p),
      from_bits(from_bits_p),
      target(target_p),
      key_tracker(std::move(key_tracker_p)) {
    split.reserve(ends.size());
    for (const auto& end : ends) {
      split.emplace_back(
        end.batch, std::vector<idx_t>(RadixPartitioning::NumberOfPartitions(
                     target.GetRadixBits())));
    }
  }

  void RepartitionChunk(TupleDataCollection& source_partition,
                        TupleDataChunkState& source_chunk,
                        PartitionedTupleDataAppendState& target_append,
                        const idx_t count) final {
    if (key_tracker) {
      key_tracker->RepartitionChunk(source_partition, source_chunk,
                                    target_append, count);
    }
    const auto hashes =
      FlatVector::GetData<hash_t>(*target_append.utility_vector);
    const auto source = RadixPartitioning::ApplyMask(hashes[0], from_bits);
    if (source != partition) {
      partition = source;
      partition_rows = 0;
      split_count = 0;
    }
    const auto chunk_begin = partition_rows;
    partition_rows += count;
    const auto first = split_count;
    while (split_count < ends.size() &&
           ends[split_count].rows[partition] <= partition_rows) {
      ++split_count;
    }
    if (split_count == first) {
      return;
    }

    const auto to_bits = target.GetRadixBits();
    const auto fanout =
      RadixPartitioning::NumberOfPartitions(to_bits - from_bits);
    const auto offset = partition * fanout;
    const auto last_rows = split[split_count - 1].rows.data();
    for (idx_t i = offset; i < offset + fanout; ++i) {
      last_rows[i] = target.GetRowCount(target_append, i);
    }
    auto row = partition_rows;
    for (auto i = split_count; i-- > first;) {
      const auto rows = split[i].rows.data();
      if (i + 1 < split_count) {
        std::copy_n(split[i + 1].rows.data() + offset, fanout, rows + offset);
      }
      for (const auto end = ends[i].rows[partition]; row > end; --row) {
        --rows[RadixPartitioning::ApplyMask(hashes[row - chunk_begin - 1],
                                            to_bits)];
      }
    }
  }

  void Finish() { ends = std::move(split); }

 private:
  std::vector<HashedSortBatchEnd>& ends;
  const idx_t from_bits;
  const PartitionedTupleData& target;
  const std::unique_ptr<RepartitionKeyTracker> key_tracker;
  std::vector<HashedSortBatchEnd> split;
  idx_t partition = DConstants::INVALID_INDEX;
  idx_t partition_rows = 0;
  idx_t split_count = 0;
};

//===--------------------------------------------------------------------===//
// HashedSortGlobalSinkState
//===--------------------------------------------------------------------===//
class HashedSortGlobalSinkState : public GlobalSinkState {
 public:
  using HashGroupPtr = std::unique_ptr<HashedSortGroup>;
  using Orders = std::vector<BoundOrderByNode>;
  using Types = std::vector<LogicalType>;

  using GroupingPartition = std::unique_ptr<PartitionedTupleData>;
  using GroupingAppend = std::unique_ptr<PartitionedTupleDataAppendState>;

  HashedSortGlobalSinkState(ClientContext& client,
                            const HashedSort& hashed_sort);

  // OVER(PARTITION BY...) (hash grouping)
  std::unique_ptr<PartitionedTupleData> CreatePartition(idx_t new_bits) const;
  std::unique_ptr<RepartitionKeyTracker> CreateRepartitionKeyTracker(
    PartitionKeyTracker& tracker) const;
  void SyncPartitioning(const HashedSortGlobalSinkState& other);
  void UpdateLocalPartition(GroupingPartition& local_partition,
                            GroupingAppend& partition_append,
                            optional_ptr<PartitionKeyTracker> local_tracker,
                            std::vector<HashedSortBatchEnd>& batch_ends);
  void CombineLocalPartition(GroupingPartition& local_partition,
                             GroupingAppend& local_append,
                             optional_ptr<PartitionKeyTracker> local_tracker,
                             const HashBinTracker& local_bins,
                             std::vector<HashedSortBatchEnd>& batch_ends,
                             idx_t last_batch);
  ProgressData GetSinkProgress(ClientContext& context,
                               const ProgressData source_progress) const;
  bool CanBypassSort(idx_t hash_bin) const;

  //! System and query state
  ClientContext& client;
  const HashedSort& hashed_sort;
  BufferManager& buffer_manager;
  Allocator& allocator;
  mutable absl::Mutex lock;

  // OVER(PARTITION BY...) (hash grouping)
  GroupingPartition grouping_data;
  //! Payload plus hash column
  std::shared_ptr<TupleDataLayout> grouping_types_ptr;
  std::unique_ptr<PartitionKeyTracker> single_key_tracker;
  HashBinTracker hash_bins;
  //! The number of radix bits if this partition is being synced with another
  idx_t fixed_bits;

  // OVER(...) (sorting)
  std::vector<HashGroupPtr> hash_groups;

  // Threading
  idx_t max_bits;
  std::atomic<idx_t> count;

 private:
  void Rehash(idx_t cardinality);
  void Repartition(GroupingPartition& local_partition,
                   GroupingAppend& local_append,
                   optional_ptr<PartitionKeyTracker> local_tracker,
                   std::vector<HashedSortBatchEnd>& batch_ends, idx_t new_bits);
  void AddBatches(idx_t group_idx, idx_t rows,
                  const std::vector<HashedSortBatchEnd>& batch_ends,
                  idx_t last_batch);
};

HashedSortGlobalSinkState::HashedSortGlobalSinkState(
  ClientContext& client, const HashedSort& hashed_sort)
  : client(client),
    hashed_sort(hashed_sort),
    buffer_manager(BufferManager::GetBufferManager(client)),
    allocator(Allocator::Get(client)),
    fixed_bits(0),
    max_bits(1),
    count(0) {
  if (hashed_sort.can_bypass_single_key_sort) {
    single_key_tracker = std::make_unique<PartitionKeyTracker>(
      allocator, hashed_sort.partition_key_types);
  }

  const auto memory_per_thread = PhysicalOperator::GetMaxThreadMemory(client);
  const auto thread_pages = std::bit_floor(
    memory_per_thread / (4 * buffer_manager.GetBlockAllocSize()));
  while (max_bits < 8 && (thread_pages >> max_bits) > 1) {
    ++max_bits;
  }

  grouping_types_ptr = std::make_shared<TupleDataLayout>();
  auto& payload_types = hashed_sort.payload_types;
  auto types = payload_types;
  types.push_back(LogicalType::HASH);
  grouping_types_ptr->Initialize(types,
                                 TupleDataValidityType::CAN_HAVE_NULL_VALUES);
  Rehash(hashed_sort.estimated_cardinality);
}

std::unique_ptr<PartitionedTupleData>
HashedSortGlobalSinkState::CreatePartition(idx_t new_bits) const {
  auto& payload_types = hashed_sort.payload_types;
  const auto hash_col_idx = payload_types.size();
  return std::make_unique<PartitionedTupleData>(
    buffer_manager, grouping_types_ptr, MemoryTag::WINDOW, new_bits,
    hash_col_idx, client);
}

std::unique_ptr<RepartitionKeyTracker>
HashedSortGlobalSinkState::CreateRepartitionKeyTracker(
  PartitionKeyTracker& tracker) const {
  return std::make_unique<RepartitionKeyTracker>(
    allocator, tracker, hashed_sort.partition_key_types,
    hashed_sort.partition_key_ids);
}

void HashedSortGlobalSinkState::Rehash(idx_t cardinality) {
  // Have we started to combine? Then just live with it.
  if (fixed_bits) {
    return;
  }
  // Is the average partition size too large?
  const idx_t partition_size = DEFAULT_ROW_GROUP_SIZE;
  const auto bits = grouping_data ? grouping_data->GetRadixBits() : 0;
  auto new_bits = bits ? bits : 4;
  while (new_bits < max_bits &&
         (cardinality / RadixPartitioning::NumberOfPartitions(new_bits)) >
           partition_size) {
    new_bits = std::min(new_bits + 2, max_bits);
  }

  // Repartition the grouping data
  if (new_bits != bits) {
    grouping_data = CreatePartition(new_bits);
    if (single_key_tracker) {
      single_key_tracker->Reset(new_bits);
    }
  }
}

void HashedSortGlobalSinkState::Repartition(
  GroupingPartition& local_partition, GroupingAppend& local_append,
  optional_ptr<PartitionKeyTracker> local_tracker,
  std::vector<HashedSortBatchEnd>& batch_ends, const idx_t new_bits) {
  auto new_partition = CreatePartition(new_bits);
  local_partition->FlushAppendState(*local_append);
  std::unique_ptr<RepartitionKeyTracker> key_tracker;
  if (local_tracker) {
    local_tracker->Reset(new_bits);
    key_tracker = CreateRepartitionKeyTracker(*local_tracker);
  }
  if (batch_ends.empty()) {
    local_partition->Repartition(client, *new_partition, key_tracker.get());
  } else {
    BatchEndSplitter splitter(batch_ends, local_partition->GetRadixBits(),
                              *new_partition, std::move(key_tracker));
    local_partition->Repartition(client, *new_partition, &splitter);
    splitter.Finish();
  }

  local_partition = std::move(new_partition);
  local_append = std::make_unique<PartitionedTupleDataAppendState>();
  local_partition->InitializeAppendState(*local_append);
}

void HashedSortGlobalSinkState::UpdateLocalPartition(
  GroupingPartition& local_partition, GroupingAppend& partition_append,
  optional_ptr<PartitionKeyTracker> local_tracker,
  std::vector<HashedSortBatchEnd>& batch_ends) {
  // First call: initialize the local partition
  if (!local_partition) {
    absl::MutexLock guard(lock);
    local_partition = CreatePartition(grouping_data->GetRadixBits());
    partition_append = std::make_unique<PartitionedTupleDataAppendState>();
    local_partition->InitializeAppendState(*partition_append);
    if (local_tracker) {
      local_tracker->Reset(local_partition->GetRadixBits());
    }
    return;
  }

  // Check bits under lock, repartition outside lock, then check again
  while (true) {
    idx_t new_bits;
    {
      absl::MutexLock guard(lock);
      Rehash(count);
      new_bits = grouping_data->GetRadixBits();
    }

    if (local_partition->GetRadixBits() == new_bits) {
      return;  // Already in sync
    }
    Repartition(local_partition, partition_append, local_tracker, batch_ends,
                new_bits);
  }
}

void HashedSortGlobalSinkState::SyncPartitioning(
  const HashedSortGlobalSinkState& other) {
  fixed_bits = other.grouping_data ? other.grouping_data->GetRadixBits() : 0;

  const auto old_bits = grouping_data ? grouping_data->GetRadixBits() : 0;
  if (fixed_bits != old_bits) {
    grouping_data = CreatePartition(fixed_bits);
    if (single_key_tracker) {
      single_key_tracker->Reset(fixed_bits);
    }
  }
}

void HashedSortGlobalSinkState::AddBatches(
  const idx_t group_idx, const idx_t rows,
  const std::vector<HashedSortBatchEnd>& batch_ends, const idx_t last_batch) {
  auto& batches = hash_groups[group_idx]->batches;
  const auto base = batches.empty() ? 0 : batches.back().end;
  idx_t begin = 0;
  const auto add = [&](const idx_t end, const idx_t batch) {
    if (begin < end) {
      batches.push_back({base + begin, base + end, batch});
      begin = end;
    }
  };
  for (const auto& end : batch_ends) {
    D_ASSERT(end.rows.size() == hash_groups.size());
    add(end.rows[group_idx], end.batch);
  }
  add(rows, last_batch);
}

void HashedSortGlobalSinkState::CombineLocalPartition(
  GroupingPartition& local_partition, GroupingAppend& local_append,
  optional_ptr<PartitionKeyTracker> local_tracker,
  const HashBinTracker& local_bins, std::vector<HashedSortBatchEnd>& batch_ends,
  const idx_t last_batch) {
  if (!local_partition) {
    return;
  }
  local_partition->FlushAppendState(*local_append);

  // Make sure grouping_data doesn't change under us.
  // Combine has an internal mutex, so this is single-threaded anyway.
  absl::MutexLock guard(lock);
  if (local_partition->GetRadixBits() != grouping_data->GetRadixBits()) {
    Repartition(local_partition, local_append, local_tracker, batch_ends,
                grouping_data->GetRadixBits());
  }
  fixed_bits = true;

  // We now know the number of hash_groups (some may be empty)
  auto& groups = local_partition->GetPartitions();
  if (hash_groups.empty()) {
    hash_groups.resize(groups.size());
  }

  // Create missing HashedSortGroups inside the mutex
  for (idx_t group_idx = 0; group_idx < groups.size(); ++group_idx) {
    const auto rows = groups[group_idx]->Count();
    if (!rows) {
      continue;
    }

    auto& hash_group = hash_groups[group_idx];
    if (!hash_group) {
      hash_group =
        std::make_unique<HashedSortGroup>(client, *hashed_sort.sort, group_idx);
    }
    if (hashed_sort.group_partitions) {
      AddBatches(group_idx, rows, batch_ends, last_batch);
    }
  }

  // Combine the thread data into the global data
  if (single_key_tracker && local_tracker) {
    single_key_tracker->Combine(*local_tracker);
  }
  if (hashed_sort.group_partitions) {
    hash_bins.Combine(local_bins, grouping_data->GetRadixBits());
  }
  grouping_data->Combine(*local_partition);
}

bool HashedSortGlobalSinkState::CanBypassSort(idx_t hash_bin) const {
  return single_key_tracker && single_key_tracker->CanBypass(hash_bin);
}

ProgressData HashedSortGlobalSinkState::GetSinkProgress(
  ClientContext& client, const ProgressData source) const {
  // the hash groups are sorted after the sink has finished
  return source;
}

SinkFinalizeType HashedSort::Finalize(
  ClientContext& client, OperatorSinkFinalizeInput& finalize) const {
  auto& gsink = downCast<HashedSortGlobalSinkState>(finalize.global_state);

  // Did we get any data?
  if (!gsink.count) {
    return SinkFinalizeType::NO_OUTPUT_POSSIBLE;
  }

  const auto group_in_memory =
    group_partitions && !SDB_FAILURE_ARMED("force_external");
  const auto max_group_size = PhysicalOperator::GetMaxThreadMemory(client);
  const auto max_sort_rows = std::max<idx_t>(
    DEFAULT_ROW_GROUP_SIZE, gsink.count / TaskScheduler::QueryThreads(client));

  // OVER(PARTITION BY...)
  auto& partitions = gsink.grouping_data->GetPartitions();
  D_ASSERT(!gsink.hash_groups.empty());
  for (hash_t hash_bin = 0; hash_bin < partitions.size(); ++hash_bin) {
    auto& partition = *partitions[hash_bin];
    if (!partition.Count()) {
      continue;
    }

    auto& hash_group = gsink.hash_groups[hash_bin];
    if (!hash_group) {
      continue;
    }

    if (group_in_memory && partition.SizeInBytes() <= max_group_size) {
      hash_group->grouping = std::make_unique<HashGrouping>(
        client, *this, partition, std::move(hash_group->batches), max_sort_rows,
        gsink.hash_bins.HasSingleHash(hash_bin));
    }

    // Prepare to scan into the sort
    auto& parallel_scan = hash_group->parallel_scan;
    partition.InitializeScan(parallel_scan, partition_ids);
  }

  return SinkFinalizeType::READY;
}

ProgressData HashedSort::GetSinkProgress(ClientContext& client,
                                         GlobalSinkState& gstate,
                                         const ProgressData source) const {
  auto& gsink = downCast<HashedSortGlobalSinkState>(gstate);
  return gsink.GetSinkProgress(client, source);
}

//===--------------------------------------------------------------------===//
// HashedSortLocalSinkState
//===--------------------------------------------------------------------===//
class HashedSortLocalSinkState : public LocalSinkState {
 public:
  using LocalSortStatePtr = std::unique_ptr<LocalSinkState>;
  using GroupingPartition = std::unique_ptr<PartitionedTupleData>;
  using GroupingAppend = std::unique_ptr<PartitionedTupleDataAppendState>;

  HashedSortLocalSinkState(ExecutionContext& context,
                           const HashedSort& hashed_sort);

  //! Global state
  const HashedSort& hashed_sort;
  Allocator& allocator;

  //! Shared expression evaluation
  ExpressionExecutor hash_exec;
  ExpressionExecutor sort_exec;
  DataChunk group_chunk;
  DataChunk sort_chunk;
  DataChunk payload_chunk;

  //! Compute the hash values
  void Hash(DataChunk& input_chunk, Vector& hash_vector);
  //! Merge the state into the global state.
  void Combine(ExecutionContext& context);

  //! OVER(PARTITION BY...) (hash grouping)
  GroupingPartition local_grouping;
  GroupingAppend grouping_append;
  std::vector<HashedSortBatchEnd> batch_ends;
  idx_t batch = 0;
  HashBinTracker hash_bins;
  std::unique_ptr<PartitionKeyTracker> single_key_tracker;

  //! (optional) HyperLogLog state
  optional_ptr<ParallelHyperLogLogLocalState> hll;
};

HashedSortLocalSinkState::HashedSortLocalSinkState(
  ExecutionContext& context, const HashedSort& hashed_sort)
  : hashed_sort(hashed_sort),
    allocator(Allocator::Get(context.client)),
    hash_exec(context.client),
    sort_exec(context.client) {
  std::vector<LogicalType> group_types;
  group_types.reserve(hashed_sort.partitions.size());
  for (idx_t prt_idx = 0; prt_idx < hashed_sort.partitions.size(); prt_idx++) {
    auto& pexpr = *hashed_sort.partitions[prt_idx].expression.get();
    group_types.push_back(hashed_sort.partition_key_types[prt_idx]);
    hash_exec.AddExpression(pexpr);
  }

  std::vector<LogicalType> sort_types;
  for (const auto& expr : hashed_sort.sort_exprs) {
    sort_types.emplace_back(expr->GetReturnType());
    sort_exec.AddExpression(*expr);
  }
  sort_chunk.Initialize(context.client, sort_types);

  auto hash_types = hashed_sort.payload_types;
  group_chunk.Initialize(allocator, group_types);
  hash_types.emplace_back(LogicalType::HASH);
  payload_chunk.Initialize(allocator, hash_types);

  if (hashed_sort.can_bypass_single_key_sort) {
    single_key_tracker =
      std::make_unique<PartitionKeyTracker>(allocator, group_types);
  }
}

void HashedSort::Synchronize(ClientContext& client,
                             const GlobalSinkState& source,
                             GlobalSinkState& target) const {
  auto& src = downCast<HashedSortGlobalSinkState>(source);
  auto& tgt = downCast<HashedSortGlobalSinkState>(target);
  tgt.SyncPartitioning(src);
}

void HashedSortLocalSinkState::Hash(DataChunk& input_chunk,
                                    Vector& hash_vector) {
  D_ASSERT(group_chunk.ColumnCount() > 0);

  // OVER(PARTITION BY...) (hash grouping)
  group_chunk.Reset();
  hash_exec.Execute(input_chunk, group_chunk);
  const idx_t count = group_chunk.size();
  VectorOperations::Hash(group_chunk.data[0], hash_vector, count);
  for (idx_t prt_idx = 1; prt_idx < group_chunk.ColumnCount(); ++prt_idx) {
    VectorOperations::CombineHash(hash_vector, group_chunk.data[prt_idx],
                                  count);
  }
}

SinkNextBatchType HashedSort::NextBatch(
  ExecutionContext& context, OperatorSinkNextBatchInput& batch) const {
  auto& lstate = downCast<HashedSortLocalSinkState>(batch.local_state);
  if (group_partitions && lstate.local_grouping) {
    lstate.batch_ends.emplace_back(
      lstate.batch,
      lstate.local_grouping->GetRowCounts(*lstate.grouping_append));
  }
  if (lstate.partition_info.batch_index.IsValid()) {
    lstate.batch = lstate.partition_info.batch_index.GetIndex();
  }
  return SinkNextBatchType::READY;
}

SinkResultType HashedSort::Sink(ExecutionContext& context,
                                DataChunk& input_chunk,
                                OperatorSinkInput& sink) const {
  auto& gstate = downCast<HashedSortGlobalSinkState>(sink.global_state);
  auto& lstate = downCast<HashedSortLocalSinkState>(sink.local_state);
  gstate.count += input_chunk.size();

  // Payload prefix is the input data
  auto& payload_chunk = lstate.payload_chunk;
  payload_chunk.Reset();
  for (column_t i = 0; i < input_chunk.ColumnCount(); ++i) {
    payload_chunk.data[i].Reference(input_chunk.data[i]);
  }

  // Compute any sort columns that are not references and append them to the end
  // of the payload
  auto& sort_chunk = lstate.sort_chunk;
  auto& sort_exec = lstate.sort_exec;
  if (!sort_exprs.empty()) {
    sort_chunk.Reset();
    sort_exec.Execute(input_chunk, sort_chunk);
    for (column_t i = 0; i < sort_chunk.ColumnCount(); ++i) {
      payload_chunk.data[input_chunk.ColumnCount() + i].Reference(
        sort_chunk.data[i]);
    }
  }

  // Append a forced payload column
  if (force_payload) {
    auto& vec =
      payload_chunk.data[input_chunk.ColumnCount() + sort_chunk.ColumnCount()];
    D_ASSERT(vec.GetType().id() == LogicalTypeId::BOOLEAN);
    ConstantVector::SetNull(vec, count_t(input_chunk.size()));
  }

  payload_chunk.SetChildCardinality(input_chunk.size());

  // OVER(PARTITION BY...)
  auto& hash_vector = payload_chunk.data.back();
  lstate.Hash(input_chunk, hash_vector);

  // Update HLL state with hashes if necessary
  if (lstate.hll) {
    lstate.hll->Update(hash_vector);
  }

  auto& local_grouping = lstate.local_grouping;
  auto& grouping_append = lstate.grouping_append;
  gstate.UpdateLocalPartition(local_grouping, grouping_append,
                              lstate.single_key_tracker.get(),
                              lstate.batch_ends);
  local_grouping->Append(*grouping_append, payload_chunk);
  if (group_partitions) {
    lstate.hash_bins.Update(hash_vector, input_chunk.size(),
                            local_grouping->GetRadixBits());
  }
  if (lstate.single_key_tracker) {
    lstate.single_key_tracker->Update(lstate.group_chunk, hash_vector,
                                      input_chunk.size());
  }

  return SinkResultType::NEED_MORE_INPUT;
}

SinkCombineResultType HashedSort::Combine(
  ExecutionContext& context, OperatorSinkCombineInput& combine) const {
  auto& gstate = downCast<HashedSortGlobalSinkState>(combine.global_state);
  auto& lstate = downCast<HashedSortLocalSinkState>(combine.local_state);

  // OVER(PARTITION BY...)
  auto& local_grouping = lstate.local_grouping;
  if (!local_grouping) {
    return SinkCombineResultType::FINISHED;
  }

  // Flush our data and lock the bit count
  auto& grouping_append = lstate.grouping_append;
  gstate.CombineLocalPartition(
    local_grouping, grouping_append, lstate.single_key_tracker.get(),
    lstate.hash_bins, lstate.batch_ends, lstate.batch);

  return SinkCombineResultType::FINISHED;
}

static void BuildDirectColumnData(ClientContext& client,
                                  const std::vector<LogicalType>& payload_types,
                                  TupleDataCollection& partition,
                                  HashedSortGroup& hash_group) {
  DataChunk chunk;
  partition.InitializeScanChunk(hash_group.parallel_scan.scan_state, chunk);
  TupleDataLocalScanState local_scan;
  partition.InitializeScan(local_scan);

  auto local_column_data = std::make_unique<ColumnDataCollection>(
    client, payload_types, ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR);
  ColumnDataAppendState append_state;
  local_column_data->InitializeAppend(append_state);

  idx_t combined = 0;
  while (partition.Scan(hash_group.parallel_scan, local_scan, chunk)) {
    local_column_data->Append(append_state, chunk);
    combined += chunk.size();
  }

  absl::MutexLock direct_guard(hash_group.scan_lock);
  if (combined) {
    hash_group.direct_column_fragments.emplace_back(
      std::move(local_column_data));
    hash_group.count += combined;
  }
}

#ifdef D_ASSERT_IS_ENABLED
static idx_t ExpectedChunkCount(idx_t count) {
  return (count + STANDARD_VECTOR_SIZE - 1) / STANDARD_VECTOR_SIZE;
}
#endif

static void PackDirectColumnData(HashedSortGroup& hash_group) {
  absl::MutexLock direct_guard(hash_group.scan_lock);
  if (hash_group.direct_column_data) {
    return;
  }

  auto& fragments = hash_group.direct_column_fragments;
  if (fragments.empty()) {
    return;
  }

  auto result = std::move(fragments[0]);

  // Downstream source tasks address hash groups by packed chunk index.
  for (idx_t fragment_idx = 1; fragment_idx < fragments.size();
       fragment_idx++) {
    result->Append(*fragments[fragment_idx]);
  }

  D_ASSERT(result->Count() == hash_group.count);
  D_ASSERT(result->ChunkCount() == ExpectedChunkCount(hash_group.count));
  hash_group.direct_column_data = std::move(result);
  fragments.clear();
}

void HashedSort::SortColumnData(ExecutionContext& context, hash_t hash_bin,
                                OperatorSinkFinalizeInput& finalize) const {
  auto& gstate = downCast<HashedSortGlobalSinkState>(finalize.global_state);

  // Loop over the partitions and add them to each hash group's global sort
  // state
  auto& partitions = gstate.grouping_data->GetPartitions();
  if (hash_bin >= partitions.size()) {
    return;
  }

  auto& partition = *partitions[hash_bin];
  if (!partition.Count()) {
    return;
  }

  auto& hash_group = *gstate.hash_groups[hash_bin];

  if (hash_group.grouping && hash_group.grouping->Run()) {
    return;
  }

  if (gstate.CanBypassSort(hash_bin)) {
    BuildDirectColumnData(context.client, payload_types, partition, hash_group);
    return;
  }

  auto& parallel_scan = hash_group.parallel_scan;
  DataChunk chunk;
  partition.InitializeScanChunk(parallel_scan.scan_state, chunk);
  TupleDataLocalScanState local_scan;
  partition.InitializeScan(local_scan);

  auto sort_local = sort->GetLocalSinkState(context);
  OperatorSinkInput sink{*hash_group.sort_global, *sort_local,
                         finalize.interrupt_state};
  idx_t combined = 0;
  while (partition.Scan(hash_group.parallel_scan, local_scan, chunk)) {
    sort->Sink(context, chunk, sink);
    combined += chunk.size();
  }

  OperatorSinkCombineInput combine{*hash_group.sort_global, *sort_local,
                                   finalize.interrupt_state};
  sort->Combine(context, combine);
  hash_group.count += combined;

  // Whoever finishes last can Finalize
  absl::MutexLock finalize_guard(hash_group.scan_lock);
  if (hash_group.count == partition.Count() && !hash_group.sort_source) {
    OperatorSinkFinalizeInput lfinalize{*hash_group.sort_global,
                                        finalize.interrupt_state};
    sort->Finalize(context.client, lfinalize);
    hash_group.sort_source =
      sort->GetGlobalSourceState(context.client, *hash_group.sort_global);
  }
}

//===--------------------------------------------------------------------===//
// HashedSortGlobalSourceState
//===--------------------------------------------------------------------===//
class HashedSortGlobalSourceState : public GlobalSourceState {
 public:
  using HashGroupPtr = std::unique_ptr<ColumnDataCollection>;
  using SortedRunPtr = std::unique_ptr<SortedRun>;
  using ChunkRow = HashedSort::ChunkRow;
  using ChunkRows = HashedSort::ChunkRows;

  HashedSortGlobalSourceState(ClientContext& client,
                              HashedSortGlobalSinkState& gsink);

  HashedSortGlobalSinkState& gsink;
  ChunkRows chunk_rows;
};

HashedSortGlobalSourceState::HashedSortGlobalSourceState(
  ClientContext& client, HashedSortGlobalSinkState& gsink)
  : gsink(gsink) {
  if (!gsink.count) {
    return;
  }

  auto& partitions = gsink.grouping_data->GetPartitions();
  for (hash_t hash_bin = 0; hash_bin < partitions.size(); ++hash_bin) {
    ChunkRow chunk_row;

    auto& hash_group = gsink.hash_groups[hash_bin];
    if (hash_group) {
      chunk_row.count = partitions[hash_bin]->Count();
      chunk_row.chunks =
        (chunk_row.count + STANDARD_VECTOR_SIZE - 1) / STANDARD_VECTOR_SIZE;
    }

    chunk_rows.emplace_back(chunk_row);
  }
}

//===--------------------------------------------------------------------===//
// HashedSort
//===--------------------------------------------------------------------===//
void HashedSort::GenerateOrderings(
  Orders& partitions, Orders& orders,
  const std::vector<std::unique_ptr<Expression>>& partition_bys,
  const Orders& order_bys,
  const std::vector<std::unique_ptr<BaseStatistics>>& partition_stats) {
  // we sort by both 1) partition by expression list and 2) order by expressions
  const auto partition_cols = partition_bys.size();
  for (idx_t prt_idx = 0; prt_idx < partition_cols; prt_idx++) {
    auto& pexpr = partition_bys[prt_idx];

    if (partition_stats.empty() || !partition_stats[prt_idx]) {
      orders.emplace_back(OrderType::ASCENDING, OrderByNullType::NULLS_FIRST,
                          pexpr->Copy(), nullptr);
    } else {
      orders.emplace_back(OrderType::ASCENDING, OrderByNullType::NULLS_FIRST,
                          pexpr->Copy(), partition_stats[prt_idx]->ToUnique());
    }
    partitions.emplace_back(orders.back().Copy());
  }

  for (const auto& order : order_bys) {
    orders.emplace_back(order.Copy());
  }
}

HashedSort::HashedSort(
  ClientContext& client,
  const std::vector<std::unique_ptr<Expression>>& partition_bys,
  const std::vector<BoundOrderByNode>& order_bys, const Types& input_types,
  const std::vector<std::unique_ptr<BaseStatistics>>& partition_stats,
  idx_t estimated_cardinality, bool require_payload, bool group_partitions)
  : SortStrategy(input_types),
    estimated_cardinality(estimated_cardinality),
    group_partitions(group_partitions) {
  GenerateOrderings(partitions, orders, partition_bys, order_bys,
                    partition_stats);
  partition_key_count = partitions.size();
  can_bypass_single_key_sort =
    partition_key_count > 0 && order_bys.empty() && !group_partitions;
  partition_key_types.reserve(partition_key_count);
  for (idx_t key_idx = 0; key_idx < partition_key_count; key_idx++) {
    partition_key_types.push_back(
      partitions[key_idx].expression->GetReturnType());
  }

  // We have to compute ordering expressions ourselves and materialise them.
  // To do this, we scan the orders and add generate extra payload columns that
  // we can reference.
  for (auto& order : orders) {
    auto& expr = *order.expression;
    if (expr.GetExpressionClass() == ExpressionClass::BOUND_REF) {
      auto& ref = downCast<BoundReferenceExpression>(expr);
      sort_ids.emplace_back(ref.Index());
      continue;
    }

    // Real expression - replace with a ref and save the expression
    auto saved = std::move(order.expression);
    const auto type = saved->GetReturnType();
    const auto idx = payload_types.size();
    order.expression = std::make_unique<BoundReferenceExpression>(type, idx);
    sort_ids.emplace_back(idx);
    payload_types.emplace_back(type);
    sort_exprs.emplace_back(std::move(saved));
  }
  for (idx_t key_idx = 0; key_idx < partition_key_count; key_idx++) {
    partition_key_ids.push_back(sort_ids[key_idx]);
  }

  // If a payload column is required, check whether there is one already
  if (require_payload) {
    // Watch out for duplicate sort keys!
    irs::containers::FlatHashSet<column_t> sort_set(sort_ids.begin(),
                                                    sort_ids.end());
    force_payload = (sort_set.size() >= payload_types.size());
    if (force_payload) {
      payload_types.emplace_back(LogicalType::BOOLEAN);
    }
  }

  // Remember the full set of materialised partition columns
  for (column_t i = 0; i < payload_types.size(); ++i) {
    partition_ids.emplace_back(i);
  }

  std::vector<idx_t> projection_map;
  sort = std::make_unique<Sort>(client, orders, payload_types, projection_map);
}

std::unique_ptr<GlobalSinkState> HashedSort::GetGlobalSinkState(
  ClientContext& client) const {
  return std::make_unique<HashedSortGlobalSinkState>(client, *this);
}

std::unique_ptr<LocalSinkState> HashedSort::GetLocalSinkState(
  ExecutionContext& context) const {
  return std::make_unique<HashedSortLocalSinkState>(context, *this);
}

void HashedSort::RegisterHyperLogLog(
  LocalSinkState& local_state, ParallelHyperLogLogLocalState& hll_state) const {
  auto& lstate = downCast<HashedSortLocalSinkState>(local_state);
  lstate.hll = hll_state;
}

std::unique_ptr<GlobalSourceState> HashedSort::GetGlobalSourceState(
  ClientContext& client, GlobalSinkState& sink) const {
  return std::make_unique<HashedSortGlobalSourceState>(
    client, downCast<HashedSortGlobalSinkState>(sink));
}

const HashedSort::ChunkRows& HashedSort::GetHashGroups(
  GlobalSourceState& gstate) const {
  auto& gsource = downCast<HashedSortGlobalSourceState>(gstate);
  return gsource.chunk_rows;
}

static SourceResultType MaterializeHashGroupData(ExecutionContext& context,
                                                 idx_t hash_bin,
                                                 bool build_runs,
                                                 OperatorSourceInput& source) {
  auto& gsource = downCast<HashedSortGlobalSourceState>(source.global_state);
  auto& gsink = gsource.gsink;
  auto& hash_group = *gsink.hash_groups[hash_bin];

  D_ASSERT(!build_runs || !gsink.CanBypassSort(hash_bin));

  // OVER(PARTITION BY...)
  if (gsink.grouping_data) {
    absl::MutexLock reset_guard(hash_group.scan_lock);
    auto& partitions = gsink.grouping_data->GetPartitions();
    if (hash_bin < partitions.size()) {
      // Release the memory now that we have finished scanning it.
      partitions[hash_bin].reset();
    }
  }

  if (hash_group.grouping && hash_group.grouping->result) {
    return SourceResultType::FINISHED;
  }

  if (!build_runs && gsink.CanBypassSort(hash_bin)) {
    PackDirectColumnData(hash_group);
    return SourceResultType::FINISHED;
  }

  auto& sort = hash_group.sort;
  auto& sort_global = *hash_group.sort_source;
  auto sort_local = sort.GetLocalSourceState(context, sort_global);

  OperatorSourceInput input{sort_global, *sort_local, source.interrupt_state};
  if (build_runs) {
    return sort.MaterializeSortedRun(context, input);
  } else {
    return sort.MaterializeColumnData(context, input);
  }
}

SourceResultType HashedSort::MaterializeColumnData(
  ExecutionContext& execution, idx_t hash_bin,
  OperatorSourceInput& source) const {
  return MaterializeHashGroupData(execution, hash_bin, false, source);
}

HashedSort::HashGroupPtr HashedSort::GetColumnData(
  idx_t hash_bin, OperatorSourceInput& source) const {
  auto& gsource = downCast<HashedSortGlobalSourceState>(source.global_state);
  auto& gsink = gsource.gsink;
  auto& hash_group = *gsink.hash_groups[hash_bin];

  if (hash_group.grouping && hash_group.grouping->result) {
    return std::move(hash_group.grouping->result);
  }

  if (gsink.CanBypassSort(hash_bin)) {
    auto result = std::move(hash_group.direct_column_data);
    if (result && result->Count() == hash_group.count) {
      return result;
    }
    return nullptr;
  }

  auto& sort = hash_group.sort;
  auto& sort_global = *hash_group.sort_source;

  OperatorSourceInput input{sort_global, source.local_state,
                            source.interrupt_state};
  auto result = sort.GetColumnData(input);
  hash_group.sort_source.reset();

  // Just because MaterializeColumnData returned FINISHED doesn't mean that the
  // same thread will get the result...
  if (result && result->Count() == hash_group.count) {
    return result;
  }

  return nullptr;
}

std::vector<idx_t> HashedSort::GetPartitionBegins(
  idx_t hash_bin, OperatorSourceInput& source) const {
  auto& gsource = downCast<HashedSortGlobalSourceState>(source.global_state);
  auto& hash_group = *gsource.gsink.hash_groups[hash_bin];
  return hash_group.grouping ? std::move(hash_group.grouping->partition_begins)
                             : std::vector<idx_t>();
}

SourceResultType HashedSort::MaterializeSortedRun(
  ExecutionContext& context, idx_t hash_bin,
  OperatorSourceInput& source) const {
  return MaterializeHashGroupData(context, hash_bin, true, source);
}

HashedSort::SortedRunPtr HashedSort::GetSortedRun(
  ClientContext& client, idx_t hash_bin, OperatorSourceInput& source) const {
  auto& gsource = downCast<HashedSortGlobalSourceState>(source.global_state);
  auto& gsink = gsource.gsink;
  auto& hash_group = *gsink.hash_groups[hash_bin];

  D_ASSERT(!gsink.CanBypassSort(hash_bin));

  auto& sort = hash_group.sort;
  auto& sort_global = *hash_group.sort_source;

  auto result = sort.GetSortedRun(sort_global);
  if (!result) {
    D_ASSERT(hash_group.count == 0);
    result = std::make_unique<SortedRun>(client, sort, false);
  }

  hash_group.sort_source.reset();

  return result;
}

}  // namespace duckdb
