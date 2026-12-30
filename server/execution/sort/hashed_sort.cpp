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

#include "server/execution/sort/hashed_sort.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <bit>
#include <limits>
#include <utility>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/statistics/hyperloglog.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/collection/radix_partitioning.hpp"
#include "server/execution/sort/hash_grouping.hpp"
#include "server/execution/sort/partition_key_tracker.hpp"
#include "server/execution/thread_context.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// HashedSortGroup
//===--------------------------------------------------------------------===//
class HashedSortGroup {
 public:
  explicit HashedSortGroup(Sort& sort) : sort(sort) {}

  GlobalSinkState& GetSortSink(ClientContext& client);
  GlobalSourceState& GetSortSource(ClientContext& client,
                                   InterruptState& interrupt);

  // Sink
  Sort& sort;
  idx_t count = 0;
  irs::TrackedVector<HashGrouping::Batch> batches;

  // Source
  std::unique_ptr<HashGrouping> grouping;
  absl::Mutex scan_lock;
  TupleDataParallelScanState parallel_scan;
  std::atomic<idx_t> next_chunk{0};
  std::unique_ptr<GlobalSourceState> sort_source;
  std::unique_ptr<ColumnDataCollection> direct_column_data;

 private:
  GlobalSinkState& SortSink(ClientContext& client)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(scan_lock) {
    if (!sort_global) {
      sort_global = sort.GetGlobalSinkState(client, count);
    }
    return *sort_global;
  }

  std::unique_ptr<GlobalSinkState> sort_global ABSL_GUARDED_BY(scan_lock);
};

GlobalSinkState& HashedSortGroup::GetSortSink(ClientContext& client) {
  absl::MutexLock guard(scan_lock);
  return SortSink(client);
}

GlobalSourceState& HashedSortGroup::GetSortSource(ClientContext& client,
                                                  InterruptState& interrupt) {
  absl::MutexLock guard(scan_lock);
  if (!sort_source) {
    auto& sort_sink = SortSink(client);
    OperatorSinkFinalizeInput finalize{sort_sink, interrupt};
    sort.Finalize(client, finalize);
    sort_source = sort.GetGlobalSourceState(client, sort_sink);
  }
  return *sort_source;
}

struct HashedSortBatchEnd {
  idx_t batch;
  irs::TrackedVector<idx_t> rows;
};

class BatchEndSplitter : public PartitionedTupleDataRepartitionKeyTracker {
 public:
  BatchEndSplitter(irs::TrackedVector<HashedSortBatchEnd>& ends_p,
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
        end.batch,
        irs::TrackedVector<idx_t>(
          RadixPartitioning::NumberOfPartitions(target.GetRadixBits())));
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
  irs::TrackedVector<HashedSortBatchEnd>& ends;
  const idx_t from_bits;
  const PartitionedTupleData& target;
  const std::unique_ptr<RepartitionKeyTracker> key_tracker;
  irs::TrackedVector<HashedSortBatchEnd> split;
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
                            irs::TrackedVector<HashedSortBatchEnd>& batch_ends);
  void CombineLocalPartition(GroupingPartition& local_partition,
                             GroupingAppend& local_append,
                             optional_ptr<PartitionKeyTracker> local_tracker,
                             const HashBinTracker& local_bins,
                             irs::TrackedVector<HashedSortBatchEnd>& batch_ends,
                             idx_t last_batch);
  bool CanBypassSort(idx_t hash_bin) const;
  void ReleasePartition(idx_t hash_bin);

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

  // OVER(...) (sorting)
  std::vector<HashGroupPtr> hash_groups;

  // Threading
  idx_t max_bits;
  std::atomic<idx_t> count;

 private:
  static constexpr idx_t NEVER = std::numeric_limits<idx_t>::max();

  void SetBits(idx_t bits);
  void Rehash(idx_t cardinality);
  void Repartition(GroupingPartition& local_partition,
                   GroupingAppend& local_append,
                   optional_ptr<PartitionKeyTracker> local_tracker,
                   irs::TrackedVector<HashedSortBatchEnd>& batch_ends,
                   idx_t new_bits);
  void AddBatches(idx_t group_idx, idx_t rows,
                  std::span<const HashedSortBatchEnd> batch_ends,
                  idx_t last_batch);

  std::atomic<idx_t> radix_bits{0};
  std::atomic<idx_t> rehash_count{0};
};

HashedSortGlobalSinkState::HashedSortGlobalSinkState(
  ClientContext& client, const HashedSort& hashed_sort)
  : client(client),
    hashed_sort(hashed_sort),
    buffer_manager(BufferManager::GetBufferManager(client)),
    allocator(Allocator::Get(client)),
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

void HashedSortGlobalSinkState::SetBits(const idx_t bits) {
  if (bits == radix_bits) {
    return;
  }
  grouping_data = CreatePartition(bits);
  if (single_key_tracker) {
    single_key_tracker->Reset(bits);
  }
  radix_bits = bits;
}

void HashedSortGlobalSinkState::Rehash(const idx_t cardinality) {
  // Is the average partition size too large?
  const auto rows_to_split = [](const idx_t bits) {
    return (DEFAULT_ROW_GROUP_SIZE + 1) *
           RadixPartitioning::NumberOfPartitions(bits);
  };
  auto bits = std::max<idx_t>(radix_bits, 4);
  while (bits < max_bits && cardinality >= rows_to_split(bits)) {
    bits = std::min(bits + 2, max_bits);
  }
  SetBits(bits);
  rehash_count = bits < max_bits ? rows_to_split(bits) : NEVER;
}

void HashedSortGlobalSinkState::Repartition(
  GroupingPartition& local_partition, GroupingAppend& local_append,
  optional_ptr<PartitionKeyTracker> local_tracker,
  irs::TrackedVector<HashedSortBatchEnd>& batch_ends, const idx_t new_bits) {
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
  irs::TrackedVector<HashedSortBatchEnd>& batch_ends) {
  if (count >= rehash_count) {
    absl::MutexLock guard(lock);
    if (count >= rehash_count) {
      Rehash(count);
    }
  }

  const idx_t bits = radix_bits;
  if (local_partition) {
    if (local_partition->GetRadixBits() != bits) {
      Repartition(local_partition, partition_append, local_tracker, batch_ends,
                  bits);
    }
    return;
  }

  // First call: initialize the local partition
  local_partition = CreatePartition(bits);
  partition_append = std::make_unique<PartitionedTupleDataAppendState>();
  local_partition->InitializeAppendState(*partition_append);
  if (local_tracker) {
    local_tracker->Reset(bits);
  }
}

void HashedSortGlobalSinkState::SyncPartitioning(
  const HashedSortGlobalSinkState& other) {
  SetBits(other.radix_bits);
  rehash_count = NEVER;
}

void HashedSortGlobalSinkState::AddBatches(
  const idx_t group_idx, const idx_t rows,
  std::span<const HashedSortBatchEnd> batch_ends, const idx_t last_batch) {
  auto& batches = hash_groups[group_idx]->batches;
  irs::containers::ReserveMore(batches, batch_ends.size() + 1);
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
  const HashBinTracker& local_bins,
  irs::TrackedVector<HashedSortBatchEnd>& batch_ends, const idx_t last_batch) {
  if (!local_partition) {
    return;
  }
  UpdateLocalPartition(local_partition, local_append, local_tracker,
                       batch_ends);
  local_partition->FlushAppendState(*local_append);

  // Make sure grouping_data doesn't change under us.
  // Combine has an internal mutex, so this is single-threaded anyway.
  absl::MutexLock guard(lock);
  if (local_partition->GetRadixBits() != radix_bits) {
    Repartition(local_partition, local_append, local_tracker, batch_ends,
                radix_bits);
  }
  rehash_count = NEVER;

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
      hash_group = std::make_unique<HashedSortGroup>(*hashed_sort.sort);
    }
    hash_group->count += rows;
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

void HashedSortGlobalSinkState::ReleasePartition(idx_t hash_bin) {
  absl::MutexLock guard(hash_groups[hash_bin]->scan_lock);
  grouping_data->GetPartitions()[hash_bin].reset();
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
  const idx_t threads = TaskScheduler::QueryThreads(client);
  const auto max_sort_rows =
    std::max<idx_t>(DEFAULT_ROW_GROUP_SIZE, gsink.count / threads);

  // OVER(PARTITION BY...)
  auto& partitions = gsink.grouping_data->GetPartitions();
  D_ASSERT(!gsink.hash_groups.empty());
  std::vector<hash_t> smallest_first;
  for (hash_t hash_bin = 0; hash_bin < partitions.size(); ++hash_bin) {
    if (partitions[hash_bin]->Count() != 0 && gsink.hash_groups[hash_bin]) {
      smallest_first.push_back(hash_bin);
    }
  }
  absl::c_sort(smallest_first, [&](const hash_t lhs, const hash_t rhs) {
    return partitions[lhs]->Count() < partitions[rhs]->Count();
  });
  idx_t smaller_rows = 0;
  for (const auto hash_bin : smallest_first) {
    auto& partition = *partitions[hash_bin];
    auto& hash_group = gsink.hash_groups[hash_bin];
    if (group_in_memory && partition.SizeInBytes() <= max_group_size) {
      hash_group->grouping = std::make_unique<HashGrouping>(
        client, *this, partition, std::move(hash_group->batches), max_sort_rows,
        smaller_rows / threads, gsink.hash_bins.HasSingleHash(hash_bin));
    }
    smaller_rows += partition.Count();

    // Prepare to scan into the sort
    auto& parallel_scan = hash_group->parallel_scan;
    partition.InitializeScan(parallel_scan, partition_ids);
  }

  return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// HashedSortLocalSinkState
//===--------------------------------------------------------------------===//
class HashedSortLocalSinkState : public LocalSinkState {
 public:
  using GroupingPartition = std::unique_ptr<PartitionedTupleData>;
  using GroupingAppend = std::unique_ptr<PartitionedTupleDataAppendState>;

  HashedSortLocalSinkState(ExecutionContext& context,
                           const HashedSort& hashed_sort);

  //! Global state
  const HashedSort& hashed_sort;
  Allocator& allocator;

  SortPayload payload;
  DataChunk hashed_rows;
  DataChunk partition_keys;

  //! OVER(PARTITION BY...) (hash grouping)
  GroupingPartition local_grouping;
  GroupingAppend grouping_append;
  irs::TrackedVector<HashedSortBatchEnd> batch_ends;
  idx_t batch = 0;
  HashBinTracker hash_bins;
  std::unique_ptr<PartitionKeyTracker> single_key_tracker;
  idx_t uncounted_rows = 0;

  //! (optional) HyperLogLog state
  optional_ptr<ParallelHyperLogLogLocalState> hll;
};

HashedSortLocalSinkState::HashedSortLocalSinkState(
  ExecutionContext& context, const HashedSort& hashed_sort)
  : hashed_sort(hashed_sort),
    allocator(Allocator::Get(context.client)),
    payload(context.client, hashed_sort.payload_types, hashed_sort.sort_exprs) {
  auto types = hashed_sort.payload_types;
  types.emplace_back(LogicalType::HASH);
  std::vector<bool> is_hash(types.size());
  is_hash.back() = true;
  hashed_rows.Initialize(allocator, types, is_hash);
  partition_keys.InitializeEmpty(hashed_sort.partition_key_types);

  if (hashed_sort.can_bypass_single_key_sort) {
    single_key_tracker = std::make_unique<PartitionKeyTracker>(
      allocator, hashed_sort.partition_key_types);
  }
}

void HashedSort::Synchronize(ClientContext& client,
                             const GlobalSinkState& source,
                             GlobalSinkState& target) const {
  auto& src = downCast<HashedSortGlobalSinkState>(source);
  auto& tgt = downCast<HashedSortGlobalSinkState>(target);
  tgt.SyncPartitioning(src);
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
  auto& lstate = downCast<HashedSortLocalSinkState>(sink.local_state);
  return SinkPayload(context, lstate.payload.Compute(input_chunk), sink);
}

SinkResultType HashedSort::SinkPayload(ExecutionContext& context,
                                       const DataChunk& payload,
                                       OperatorSinkInput& sink) const {
  static constexpr idx_t ROWS_TO_COUNT = 8 * STANDARD_VECTOR_SIZE;
  auto& gstate = downCast<HashedSortGlobalSinkState>(sink.global_state);
  auto& lstate = downCast<HashedSortLocalSinkState>(sink.local_state);
  const auto count = payload.size();
  lstate.uncounted_rows += count;
  if (lstate.uncounted_rows >= ROWS_TO_COUNT) {
    gstate.count += std::exchange(lstate.uncounted_rows, 0);
  }

  auto& hashed_rows = lstate.hashed_rows;
  hashed_rows.Reset();
  for (idx_t i = 0; i < payload.ColumnCount(); ++i) {
    hashed_rows.data[i].Reference(payload.data[i]);
  }

  // OVER(PARTITION BY...)
  auto& partition_keys = lstate.partition_keys;
  auto& hash_vector = hashed_rows.data.back();
  partition_keys.ReferenceColumns(payload, partition_key_ids);
  partition_keys.Hash(hash_vector);
  hashed_rows.SetChildCardinality(count);

  // Update HLL state with hashes if necessary
  if (lstate.hll) {
    lstate.hll->Update(hash_vector);
  }

  auto& local_grouping = lstate.local_grouping;
  auto& grouping_append = lstate.grouping_append;
  gstate.UpdateLocalPartition(local_grouping, grouping_append,
                              lstate.single_key_tracker.get(),
                              lstate.batch_ends);
  local_grouping->Append(*grouping_append, hashed_rows);
  if (group_partitions) {
    lstate.hash_bins.Update(hash_vector, count, local_grouping->GetRadixBits());
  }
  if (lstate.single_key_tracker) {
    lstate.single_key_tracker->Update(partition_keys, hash_vector, count);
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
  gstate.count += std::exchange(lstate.uncounted_rows, 0);
  auto& grouping_append = lstate.grouping_append;
  gstate.CombineLocalPartition(
    local_grouping, grouping_append, lstate.single_key_tracker.get(),
    lstate.hash_bins, lstate.batch_ends, lstate.batch);

  return SinkCombineResultType::FINISHED;
}

namespace {

void BuildDirectColumnData(ClientContext& client,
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

  while (partition.Scan(hash_group.parallel_scan, local_scan, chunk)) {
    local_column_data->Append(append_state, chunk);
  }
  if (local_column_data->Count() == 0) {
    return;
  }

  absl::MutexLock direct_guard(hash_group.scan_lock);
  if (hash_group.direct_column_data) {
    hash_group.direct_column_data->Combine(*local_column_data);
  } else {
    hash_group.direct_column_data = std::move(local_column_data);
  }
}

}  // namespace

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

  static constexpr idx_t SCAN_CHUNKS = 16;
  auto& sort_global = hash_group.GetSortSink(context.client);
  std::unique_ptr<LocalSinkState> sort_local;
  TupleDataScanState scan;
  DataChunk chunk;
  const auto chunks = partition.ChunkCount();
  idx_t next = 0;
  while (true) {
    const auto begin = hash_group.next_chunk.fetch_add(SCAN_CHUNKS);
    if (begin >= chunks) {
      break;
    }
    if (!sort_local) {
      sort_local = sort->GetLocalSinkState(context);
      partition.InitializeScan(scan, partition_ids);
      partition.InitializeScanChunk(scan, chunk);
    }
    OperatorSinkInput sink{sort_global, *sort_local, finalize.interrupt_state};
    for (; next < begin; ++next) {
      partition.NextChunk(scan);
    }
    for (; next < std::min(begin + SCAN_CHUNKS, chunks); ++next) {
      partition.Scan(scan, chunk);
      sort->Sink(context, chunk, sink);
    }
  }
  if (!sort_local) {
    return;
  }
  OperatorSinkCombineInput combine{sort_global, *sort_local,
                                   finalize.interrupt_state};
  sort->Combine(context, combine);
}

//===--------------------------------------------------------------------===//
// HashedSortGlobalSourceState
//===--------------------------------------------------------------------===//
class HashedSortGlobalSourceState : public GlobalSourceState {
 public:
  using ChunkRow = HashedSort::ChunkRow;
  using ChunkRows = HashedSort::ChunkRows;

  explicit HashedSortGlobalSourceState(HashedSortGlobalSinkState& gsink);

  HashedSortGlobalSinkState& gsink;
  ChunkRows chunk_rows;
};

HashedSortGlobalSourceState::HashedSortGlobalSourceState(
  HashedSortGlobalSinkState& gsink)
  : gsink(gsink) {
  if (!gsink.count) {
    return;
  }

  auto& partitions = gsink.grouping_data->GetPartitions();
  chunk_rows.reserve(partitions.size());
  for (hash_t hash_bin = 0; hash_bin < partitions.size(); ++hash_bin) {
    ChunkRow chunk_row;

    auto& hash_group = gsink.hash_groups[hash_bin];
    if (hash_group) {
      chunk_row.count = partitions[hash_bin]->Count();
      chunk_row.chunks =
        irs::math::DivCeil64(chunk_row.count, STANDARD_VECTOR_SIZE);
    }

    chunk_rows.emplace_back(chunk_row);
  }
}

//===--------------------------------------------------------------------===//
// HashedSort
//===--------------------------------------------------------------------===//
HashedSort::Orders HashedSort::GenerateOrderings(
  std::span<const std::unique_ptr<Expression>> partition_bys,
  std::span<const BoundOrderByNode> order_bys,
  std::span<const std::unique_ptr<BaseStatistics>> partition_stats) {
  // we sort by both 1) partition by expression list and 2) order by expressions
  Orders orders;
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
  }

  for (const auto& order : order_bys) {
    orders.emplace_back(order.Copy());
  }
  return orders;
}

HashedSort::HashedSort(
  ClientContext& client,
  std::span<const std::unique_ptr<Expression>> partition_bys,
  std::span<const BoundOrderByNode> order_bys, const Types& input_types,
  std::span<const std::unique_ptr<BaseStatistics>> partition_stats,
  idx_t estimated_cardinality, bool group_partitions)
  : SortStrategy(input_types),
    estimated_cardinality(estimated_cardinality),
    group_partitions(group_partitions),
    orders(GenerateOrderings(partition_bys, order_bys, partition_stats)),
    partition_key_count(partition_bys.size()) {
  can_bypass_single_key_sort =
    partition_key_count > 0 && order_bys.empty() && !group_partitions;
  partition_key_types.reserve(partition_key_count);
  for (const auto& partition_by : partition_bys) {
    partition_key_types.push_back(partition_by->GetReturnType());
  }

  AddSortColumns(orders);
  partition_key_ids.reserve(partition_key_count);
  for (idx_t key_idx = 0; key_idx < partition_key_count; key_idx++) {
    partition_key_ids.push_back(sort_ids[key_idx]);
  }

  // Remember the full set of materialised partition columns
  partition_ids.reserve(payload_types.size());
  for (column_t i = 0; i < payload_types.size(); ++i) {
    partition_ids.emplace_back(i);
  }

  sort = CreateSort(client, orders);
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
    downCast<HashedSortGlobalSinkState>(sink));
}

const HashedSort::ChunkRows& HashedSort::GetChunkRows(
  GlobalSourceState& gstate) const {
  auto& gsource = downCast<HashedSortGlobalSourceState>(gstate);
  return gsource.chunk_rows;
}

void HashedSort::MaterializeColumnData(ExecutionContext& context,
                                       idx_t hash_bin,
                                       OperatorSourceInput& source) const {
  auto& gsource = downCast<HashedSortGlobalSourceState>(source.global_state);
  auto& gsink = gsource.gsink;
  auto& hash_group = *gsink.hash_groups[hash_bin];
  gsink.ReleasePartition(hash_bin);

  if ((hash_group.grouping && hash_group.grouping->result) ||
      gsink.CanBypassSort(hash_bin)) {
    return;
  }

  auto& sort_global =
    hash_group.GetSortSource(context.client, source.interrupt_state);
  auto sort_local = sort->GetLocalSourceState(context, sort_global);
  OperatorSourceInput input{sort_global, *sort_local, source.interrupt_state};
  sort->MaterializeColumnData(context, input);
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
    return std::move(hash_group.direct_column_data);
  }

  OperatorSourceInput input{*hash_group.sort_source, source.local_state,
                            source.interrupt_state};
  auto result = sort->GetColumnData(input);
  D_ASSERT(result->Count() == gsource.chunk_rows[hash_bin].count);
  hash_group.sort_source.reset();
  return result;
}

irs::TrackedVector<idx_t> HashedSort::GetPartitionBegins(
  idx_t hash_bin, OperatorSourceInput& source) const {
  auto& gsource = downCast<HashedSortGlobalSourceState>(source.global_state);
  auto& hash_group = *gsource.gsink.hash_groups[hash_bin];
  return hash_group.grouping ? std::move(hash_group.grouping->partition_begins)
                             : irs::TrackedVector<idx_t>();
}

SortStrategy::SortedGroup HashedSort::GetSortedGroup(
  idx_t hash_bin, GlobalSinkState& gstate) const {
  auto& gsink = downCast<HashedSortGlobalSinkState>(gstate);
  D_ASSERT(!gsink.CanBypassSort(hash_bin));
  gsink.ReleasePartition(hash_bin);
  return {*sort, gsink.hash_groups[hash_bin]->GetSortSink(gsink.client),
          partition_key_count};
}

}  // namespace duckdb
