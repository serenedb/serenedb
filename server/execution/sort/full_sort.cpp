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

#include "server/execution/sort/full_sort.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <optional>
#include <ranges>
#include <set>
#include <span>
#include <string>
#include <string_view>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/create_sort_key.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/execution/collection/column_data_allocator.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/sort/hash_partition_table.hpp"
#include "server/execution/sort/row_order_check.hpp"

namespace duckdb {

struct FullSortRun : FullSort::Run {
  const LocalSinkState* owner;
  std::string first;
  std::string last;

  bool HasManyKeys() const { return first < last; }
};

struct FullSortRunOrder {
  bool operator()(const std::unique_ptr<FullSortRun>& lhs,
                  const std::unique_ptr<FullSortRun>& rhs) const {
    if (const auto order = lhs->first.compare(rhs->first)) {
      return order < 0;
    }
    if (lhs->HasManyKeys() != rhs->HasManyKeys()) {
      return rhs->HasManyKeys();
    }
    return lhs->IsEarlier(*rhs);
  }
};

using FullSortRuns =
  std::multiset<std::unique_ptr<FullSortRun>, FullSortRunOrder,
                irs::TrackedAllocator<std::unique_ptr<FullSortRun>>>;

//===--------------------------------------------------------------------===//
// FullSortGlobalSinkState
//===--------------------------------------------------------------------===//
class FullSortGlobalSinkState : public GlobalSinkState {
 public:
  FullSortGlobalSinkState(ClientContext& client, const FullSort& full_sort);

  bool CanPrecede(const FullSortRun& lhs, const FullSortRun& rhs) const
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  FullSortRuns::iterator AddRun(std::unique_ptr<FullSortRun> run);
  void ExtendRunFront(FullSortRuns::iterator run, std::string first);
  void ExtendRunBack(FullSortRuns::iterator run, const std::string& last);
  GlobalSourceState& GetSortSource(InterruptState& interrupt);

  enum class PartitionOrder : uint8_t {
    UNKNOWN,
    KEPT,
    FLIPPED,
  };

  std::atomic<bool> ordered;
  std::atomic<PartitionOrder> partition_order{PartitionOrder::UNKNOWN};
  //! System and query state
  ClientContext& client;
  const FullSort& full_sort;
  mutable absl::Mutex lock;

  // OVER(...) (sorting)
  const std::unique_ptr<GlobalSinkState> sort_global;
  std::unique_ptr<GlobalSourceState> sort_source;
  FullSortRuns runs;
  std::unique_ptr<ColumnDataCollection> collected;
  std::unique_ptr<ColumnDataCollection> unsorted;
  ColumnDataParallelScanState unsorted_scan;

  // Threading
  std::atomic<idx_t> count{0};
};

FullSortGlobalSinkState::FullSortGlobalSinkState(ClientContext& client,
                                                 const FullSort& full_sort)
  : ordered(full_sort.may_be_ordered),
    client(client),
    full_sort(full_sort),
    sort_global(full_sort.sort->GetGlobalSinkState(
      client, full_sort.estimated_cardinality)) {}

bool FullSortGlobalSinkState::CanPrecede(const FullSortRun& lhs,
                                         const FullSortRun& rhs) const {
  if (full_sort.HasOrder() || lhs.IsEarlier(rhs)) {
    return lhs.last <= rhs.first;
  }
  return lhs.last < rhs.first;
}

FullSortRuns::iterator FullSortGlobalSinkState::AddRun(
  std::unique_ptr<FullSortRun> run) {
  absl::MutexLock guard(lock);
  const auto added = runs.insert(std::move(run));
  const auto next = std::next(added);
  if ((added != runs.begin() && !CanPrecede(**std::prev(added), **added)) ||
      (next != runs.end() && !CanPrecede(**added, **next))) {
    ordered = false;
  }
  return added;
}

void FullSortGlobalSinkState::ExtendRunFront(const FullSortRuns::iterator run,
                                             std::string first) {
  absl::MutexLock guard(lock);
  std::swap((*run)->first, first);
  if (run != runs.begin() && !CanPrecede(**std::prev(run), **run)) {
    std::swap((*run)->first, first);
    ordered = false;
  }
}

void FullSortGlobalSinkState::ExtendRunBack(const FullSortRuns::iterator run,
                                            const std::string& last) {
  absl::MutexLock guard(lock);
  (*run)->last = last;
  const auto next = std::next(run);
  if (next != runs.end() && !CanPrecede(**run, **next)) {
    ordered = false;
  }
}

GlobalSourceState& FullSortGlobalSinkState::GetSortSource(
  InterruptState& interrupt) {
  absl::MutexLock guard(lock);
  if (!sort_source) {
    unsorted.reset();
    OperatorSinkFinalizeInput finalize{*sort_global, interrupt};
    full_sort.sort->Finalize(client, finalize);
    sort_source = full_sort.sort->GetGlobalSourceState(client, *sort_global);
  }
  return *sort_source;
}

SinkFinalizeType FullSort::Finalize(ClientContext& client,
                                    OperatorSinkFinalizeInput& finalize) const {
  auto& gsink = downCast<FullSortGlobalSinkState>(finalize.global_state);

  // Did we get any data?
  if (!gsink.count) {
    return SinkFinalizeType::NO_OUTPUT_POSSIBLE;
  }

  // OVER(ORDER BY...)
  std::unique_ptr<ColumnDataCollection> rows;
  for (const auto& run : gsink.runs) {
    if (rows) {
      rows->Combine(*run->rows);
    } else {
      rows = std::move(run->rows);
    }
  }
  gsink.runs.clear();
  if (gsink.ordered) {
    gsink.collected = std::move(rows);
  } else if (rows) {
    rows->InitializeScan(gsink.unsorted_scan);
    gsink.unsorted = std::move(rows);
  }

  return SinkFinalizeType::READY;
}

ProgressData FullSort::GetSinkProgress(
  const GlobalSinkState& gstate, const ProgressData& source_progress) const {
  const auto& gsink = downCast<FullSortGlobalSinkState>(gstate);
  return gsink.ordered
           ? source_progress
           : sort->GetSinkProgress(*gsink.sort_global, source_progress);
}

void FullSort::SortColumnData(ExecutionContext& context, hash_t hash_bin,
                              OperatorSinkFinalizeInput& finalize) const {
  auto& gsink = downCast<FullSortGlobalSinkState>(finalize.global_state);
  if (!gsink.unsorted) {
    return;
  }
  auto& sort_global = *gsink.sort_global;
  const auto sort_local = sort->GetLocalSinkState(context);
  OperatorSinkInput sink{sort_global, *sort_local, finalize.interrupt_state};
  DataChunk rows;
  gsink.unsorted->InitializeScanChunk(rows);
  ColumnDataLocalScanState scan;
  while (gsink.unsorted->Scan(gsink.unsorted_scan, scan, rows)) {
    sort->Sink(context, rows, sink);
  }
  OperatorSinkCombineInput combine{sort_global, *sort_local,
                                   finalize.interrupt_state};
  sort->Combine(context, combine);
}

//===--------------------------------------------------------------------===//
// FullSortRunCollector
//===--------------------------------------------------------------------===//
class FullSortRunCollector {
 public:
  FullSortRunCollector(ClientContext& client, const FullSort& full_sort,
                       const LocalSinkState& owner, idx_t batch);

  bool Collect(FullSortGlobalSinkState& gstate, DataChunk& rows);
  void FinishRuns(FullSortGlobalSinkState& gstate);
  void StartBatch(const idx_t index) { batch = index; }
  idx_t CollectedSize() const { return allocator->AllocationSize(); }

 private:
  using PartitionOrder = FullSortGlobalSinkState::PartitionOrder;

  static constexpr idx_t MIN_RUNS = 16;
  static constexpr idx_t CHUNKS_PER_RUN = 8;
  static constexpr idx_t CHUNKS_PER_PUBLISH = 8;
  static constexpr idx_t MAX_PIECES = 64;
  static constexpr idx_t MAX_PARTITIONS = 128;
  static constexpr idx_t MIN_PARTITION_ROWS = 1024;
  static constexpr idx_t MIN_FLIP_ROWS = 1024;

  struct OpenRun {
    std::optional<FullSortRuns::iterator> run;
    ColumnDataAppendState append;
    irs::TrackedVector<std::unique_ptr<ColumnDataCollection>> backward_pieces;
    std::string first;
    std::string last;
    idx_t unpublished_chunks = 0;
  };

  struct OpenPartition {
    OpenRun run;
    DataChunk buffer;
  };

  struct Boundary {
    std::string_view first;
    std::string_view last;
  };

  void ChooseOrders(FullSortGlobalSinkState& gstate, const DataChunk& rows);
  Boundary BoundaryOf(const DataChunk& rows);
  std::unique_ptr<ColumnDataCollection> NewCollection() const {
    return std::make_unique<ColumnDataCollection>(allocator,
                                                  full_sort.payload_types);
  }
  bool TryExtendRun(FullSortGlobalSinkState& gstate, OpenRun& open,
                    DataChunk& rows);
  void ExtendRun(FullSortGlobalSinkState& gstate, OpenRun& open,
                 DataChunk& rows);
  void ExtendRunBackwards(FullSortGlobalSinkState& gstate, OpenRun& open,
                          const DataChunk& rows);
  void PublishRun(FullSortGlobalSinkState& gstate, OpenRun& open);
  void FinishRun(FullSortGlobalSinkState& gstate, OpenRun& open);
  bool CollectPartitions(FullSortGlobalSinkState& gstate,
                         const DataChunk& rows);
  void AddToPartition(FullSortGlobalSinkState& gstate, OpenPartition& partition,
                      const DataChunk& rows, std::span<sel_t> added);
  void FlushPartition(FullSortGlobalSinkState& gstate,
                      OpenPartition& partition);
  void ForgetPartitions() {
    partitions.clear();
    partition_table.Clear();
    partitioned_rows = 0;
  }

  ClientContext& client;
  const FullSort& full_sort;
  const LocalSinkState& owner;
  std::shared_ptr<ColumnDataAllocator> allocator;
  OpenRun open_run;
  std::vector<std::unique_ptr<OpenPartition>> partitions;
  HashPartitionTable partition_table{8 * MAX_PARTITIONS};
  idx_t partitioned_rows = 0;
  SelectionVector partition_rows{STANDARD_VECTOR_SIZE};
  DataChunk partition_keys;
  Vector partition_hashes{LogicalType::HASH};
  SelectionVector backwards{STANDARD_VECTOR_SIZE};
  idx_t batch;
  idx_t run_count = 0;
  idx_t chunk_count = 0;
  DataChunk run_rows;
  std::vector<OrderModifiers> key_modifiers;
  SelectionVector boundary_sel{2};
  DataChunk boundary_rows;
  DataChunk boundary_keys;
  RowOrderCheck order_check;
  bool has_order = false;
  bool flips_partitions = false;
};

FullSortRunCollector::FullSortRunCollector(ClientContext& client,
                                           const FullSort& full_sort,
                                           const LocalSinkState& owner,
                                           const idx_t batch)
  : client(client),
    full_sort(full_sort),
    owner(owner),
    allocator(std::make_shared<ColumnDataAllocator>(
      client, ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR)),
    batch(batch),
    key_modifiers(FullSort::KeyModifiers(full_sort.orders)),
    order_check(FullSort::KeyTypes(full_sort.orders), key_modifiers,
                full_sort.sort_ids, full_sort.partition_key_count) {
  run_rows.InitializeEmpty(full_sort.payload_types);
  boundary_sel.set_index(0, 0);
  const auto key_types = FullSort::KeyTypes(full_sort.orders);
  boundary_rows.InitializeEmpty(key_types);
  partition_keys.InitializeEmpty(
    std::span(key_types).first(full_sort.partition_key_count));
  boundary_keys.Initialize(client, {LogicalType::BLOB});
}

void FullSortRunCollector::ChooseOrders(FullSortGlobalSinkState& gstate,
                                        const DataChunk& rows) {
  auto chosen = gstate.partition_order.load();
  if (chosen == PartitionOrder::UNKNOWN) {
    auto wanted = PartitionOrder::KEPT;
    if (full_sort.partition_key_count && rows.size() >= MIN_FLIP_ROWS) {
      order_check.Compare(rows);
      const auto flipped = order_check.Rows(true);
      if (order_check.Rows(false).down && (!flipped.down || !flipped.up)) {
        wanted = PartitionOrder::FLIPPED;
      }
    }
    if (gstate.partition_order.compare_exchange_strong(chosen, wanted)) {
      chosen = wanted;
    }
  }
  has_order = true;
  flips_partitions = chosen == PartitionOrder::FLIPPED;
  if (!flips_partitions) {
    return;
  }
  for (auto& modifiers :
       std::span(key_modifiers).first(full_sort.partition_key_count)) {
    D_ASSERT(modifiers == OrderModifiers(OrderType::ASCENDING,
                                         OrderByNullType::NULLS_FIRST));
    modifiers = {OrderType::DESCENDING, OrderByNullType::NULLS_LAST};
  }
}

bool FullSortRunCollector::TryExtendRun(FullSortGlobalSinkState& gstate,
                                        OpenRun& open, DataChunk& rows) {
  order_check.Compare(rows);
  const auto steps = order_check.Rows(flips_partitions);
  if (!steps.up && (steps.down || !open.backward_pieces.empty())) {
    ExtendRunBackwards(gstate, open, rows);
    return true;
  }
  if (!steps.down) {
    ExtendRun(gstate, open, rows);
    return true;
  }
  return false;
}

bool FullSortRunCollector::Collect(FullSortGlobalSinkState& gstate,
                                   DataChunk& rows) {
  if (!has_order) {
    ChooseOrders(gstate, rows);
  }
  if (!partitions.empty()) {
    return CollectPartitions(gstate, rows);
  }
  if (run_count <= MIN_RUNS + chunk_count / CHUNKS_PER_RUN) {
    ++chunk_count;
    if (TryExtendRun(gstate, open_run, rows)) {
      return true;
    }
    if (order_check.Rows(flips_partitions).down == 1) {
      const auto break_begin = order_check.BreakBegin(flips_partitions);
      run_rows.Slice(rows, 0, break_begin);
      ExtendRun(gstate, open_run, run_rows);
      run_rows.Slice(rows, break_begin, rows.size());
      ExtendRun(gstate, open_run, run_rows);
      return true;
    }
  }
  return full_sort.partition_key_count && CollectPartitions(gstate, rows);
}

bool FullSortRunCollector::CollectPartitions(FullSortGlobalSinkState& gstate,
                                             const DataChunk& rows) {
  const auto count = rows.size();
  const auto is_first = partitions.empty();
  partition_keys.ReferenceColumns(
    rows, std::span(full_sort.sort_ids).first(full_sort.partition_key_count));
  partition_keys.Hash(partition_hashes);
  UnifiedVectorFormat hashes;
  partition_hashes.ToUnifiedFormat(hashes);
  const auto hash_data = UnifiedVectorFormat::GetData<hash_t>(hashes);
  std::array<uint8_t, STANDARD_VECTOR_SIZE> row_partitions;
  std::array<uint16_t, MAX_PARTITIONS> partition_ends{};
  for (idx_t row = 0; row < count; ++row) {
    const auto partition =
      partition_table.Find(hash_data[hashes.sel->get_index(row)]);
    if (partition == MAX_PARTITIONS) {
      if (is_first) {
        ForgetPartitions();
        return false;
      }
      if (partitioned_rows < MAX_PARTITIONS * MIN_PARTITION_ROWS) {
        return false;
      }
      FinishRuns(gstate);
      ForgetPartitions();
      return CollectPartitions(gstate, rows);
    }
    row_partitions[row] = static_cast<uint8_t>(partition);
    ++partition_ends[partition];
  }
  const auto ends =
    std::span(partition_ends).first(partition_table.partitions.size());
  absl::c_partial_sum(ends, ends.begin());
  for (auto row = count; row-- > 0;) {
    partition_rows.set_index(--ends[row_partitions[row]], row);
  }

  partitions.reserve(ends.size());
  while (partitions.size() < ends.size()) {
    partitions.push_back(std::make_unique<OpenPartition>());
  }
  for (idx_t i = 0; i < ends.size(); ++i) {
    const idx_t begin = ends[i];
    const idx_t end = i + 1 < ends.size() ? ends[i + 1] : count;
    AddToPartition(gstate, *partitions[i], rows,
                   {partition_rows.data() + begin, end - begin});
  }
  if (is_first) {
    if (!absl::c_all_of(partitions, [&](const auto& partition) {
          order_check.Compare(partition->buffer);
          const auto steps = order_check.Rows(flips_partitions);
          return !steps.down || !steps.up;
        })) {
      ForgetPartitions();
      return false;
    }
    FinishRun(gstate, open_run);
  }
  partitioned_rows += count;
  return true;
}

void FullSortRunCollector::AddToPartition(FullSortGlobalSinkState& gstate,
                                          OpenPartition& partition,
                                          const DataChunk& rows,
                                          std::span<sel_t> added) {
  auto& buffer = partition.buffer;
  if (!buffer.ColumnCount()) {
    buffer.Initialize(client, full_sort.payload_types);
  }
  while (!added.empty()) {
    const auto count =
      std::min<idx_t>(added.size(), STANDARD_VECTOR_SIZE - buffer.size());
    buffer.Append(rows, SelectionVector(added.data(), count), count);
    added = added.subspan(count);
    if (buffer.size() == STANDARD_VECTOR_SIZE) {
      FlushPartition(gstate, partition);
    }
  }
}

void FullSortRunCollector::FlushPartition(FullSortGlobalSinkState& gstate,
                                          OpenPartition& partition) {
  if (!partition.buffer.size()) {
    return;
  }
  if (!TryExtendRun(gstate, partition.run, partition.buffer)) {
    gstate.ordered = false;
    ExtendRun(gstate, partition.run, partition.buffer);
  }
  partition.buffer.Reset();
}

void FullSortRunCollector::FinishRuns(FullSortGlobalSinkState& gstate) {
  FinishRun(gstate, open_run);
  for (const auto& partition : partitions) {
    FlushPartition(gstate, *partition);
    FinishRun(gstate, partition->run);
  }
}

void FullSortRunCollector::PublishRun(FullSortGlobalSinkState& gstate,
                                      OpenRun& open) {
  if (open.backward_pieces.empty()) {
    gstate.ExtendRunBack(*open.run, open.last);
  } else {
    gstate.ExtendRunFront(*open.run, open.first);
  }
  open.unpublished_chunks = 0;
}

void FullSortRunCollector::FinishRun(FullSortGlobalSinkState& gstate,
                                     OpenRun& open) {
  if (open.unpublished_chunks) {
    PublishRun(gstate, open);
  }
  for (auto& piece : open.backward_pieces | std::views::reverse) {
    (**open.run)->rows->Combine(*piece);
  }
  open.backward_pieces.clear();
  open.run.reset();
}

FullSortRunCollector::Boundary FullSortRunCollector::BoundaryOf(
  const DataChunk& rows) {
  boundary_sel.set_index(1, rows.size() - 1);
  boundary_rows.Reset();
  for (idx_t i = 0; i < boundary_rows.ColumnCount(); ++i) {
    boundary_rows.data[i].Slice(rows.data[full_sort.sort_ids[i]], boundary_sel,
                                2);
  }
  boundary_rows.SetChildCardinality(2);
  boundary_keys.Reset();
  CreateSortKeyHelpers::CreateSortKey(boundary_rows, key_modifiers,
                                      boundary_keys.data[0]);
  const auto keys = FlatVector::GetData<string_t>(boundary_keys.data[0]);
  return {keys[0].AsView(), keys[1].AsView()};
}

void FullSortRunCollector::ExtendRun(FullSortGlobalSinkState& gstate,
                                     OpenRun& open, DataChunk& rows) {
  const auto boundary = BoundaryOf(rows);
  if (open.run &&
      (!open.backward_pieces.empty() || open.last > boundary.first)) {
    FinishRun(gstate, open);
  }
  open.last = boundary.last;
  if (!open.run) {
    auto collection = NewCollection();
    open.append = ColumnDataAppendState();
    collection->InitializeAppend(open.append);
    open.run = gstate.AddRun(std::make_unique<FullSortRun>(
      FullSort::Run{batch, run_count, std::move(collection)}, &owner,
      std::string(boundary.first), open.last));
    ++run_count;
  } else if (++open.unpublished_chunks == CHUNKS_PER_PUBLISH) {
    PublishRun(gstate, open);
  }
  (**open.run)->rows->Append(open.append, rows);
}

void FullSortRunCollector::ExtendRunBackwards(FullSortGlobalSinkState& gstate,
                                              OpenRun& open,
                                              const DataChunk& rows) {
  idx_t added = 0;
  for (idx_t begin = rows.size(), end = begin; begin-- > 0;) {
    if (begin && order_check.IsPeer(begin)) {
      continue;
    }
    for (auto row = begin; row < end; ++row) {
      backwards.set_index(added++, row);
    }
    end = begin;
  }
  run_rows.Slice(rows, backwards, rows.size());
  const auto boundary = BoundaryOf(run_rows);
  if (open.run && (open.backward_pieces.empty() ||
                   open.backward_pieces.size() == MAX_PIECES ||
                   boundary.last > open.first ||
                   (!full_sort.HasOrder() && boundary.last == open.first))) {
    FinishRun(gstate, open);
  }
  open.first = boundary.first;
  if (!open.run) {
    open.run = gstate.AddRun(std::make_unique<FullSortRun>(
      FullSort::Run{batch, run_count, NewCollection()}, &owner, open.first,
      std::string(boundary.last)));
    ++run_count;
  } else if (++open.unpublished_chunks == CHUNKS_PER_PUBLISH) {
    PublishRun(gstate, open);
  }
  open.backward_pieces.emplace_back(NewCollection())->Append(run_rows);
}

//===--------------------------------------------------------------------===//
// FullSortLocalSinkState
//===--------------------------------------------------------------------===//
class FullSortLocalSinkState : public LocalSinkState {
 public:
  FullSortLocalSinkState(ClientContext& client, const FullSort& full_sort)
    : client(client),
      full_sort(full_sort),
      payload(client, full_sort.payload_types, full_sort.sort_exprs) {}

  bool Collect(FullSortGlobalSinkState& gstate) {
    if (!collector) {
      collector =
        std::make_unique<FullSortRunCollector>(client, full_sort, *this, batch);
    }
    return collector->Collect(gstate, payload.Rows());
  }
  void FinishRuns(FullSortGlobalSinkState& gstate) {
    if (collector) {
      collector->FinishRuns(gstate);
    }
  }
  void StartBatch(const idx_t index) {
    batch = index;
    if (collector) {
      collector->StartBatch(index);
    }
  }

  ClientContext& client;
  const FullSort& full_sort;
  SortPayload payload;
  idx_t count = 0;
  std::unique_ptr<FullSortRunCollector> collector;

  // OVER(ORDER BY...) (only sorting)
  std::unique_ptr<LocalSinkState> sort_local;

 private:
  idx_t batch = 0;
};

SinkNextBatchType FullSort::NextBatch(ExecutionContext& context,
                                      OperatorSinkNextBatchInput& batch) const {
  auto& gstate = downCast<FullSortGlobalSinkState>(batch.global_state);
  auto& lstate = downCast<FullSortLocalSinkState>(batch.local_state);
  lstate.FinishRuns(gstate);
  if (lstate.partition_info.batch_index.IsValid()) {
    lstate.StartBatch(lstate.partition_info.batch_index.GetIndex());
  }
  return SinkNextBatchType::READY;
}

bool FullSort::IsOrdered(const GlobalSinkState& gstate) const {
  return downCast<FullSortGlobalSinkState>(gstate).ordered;
}

idx_t FullSort::GetCollectedSize(const LocalSinkState& lstate) const {
  return downCast<FullSortLocalSinkState>(lstate).collector->CollectedSize();
}

irs::TrackedVector<FullSort::Run> FullSort::TakeRuns(
  GlobalSinkState& sink, optional_ptr<LocalSinkState> owner) const {
  auto& gstate = downCast<FullSortGlobalSinkState>(sink);
  if (owner) {
    downCast<FullSortLocalSinkState>(*owner).FinishRuns(gstate);
  }

  irs::TrackedVector<Run> taken;
  {
    absl::MutexLock guard(gstate.lock);
    std::erase_if(gstate.runs, [&](const std::unique_ptr<FullSortRun>& run) {
      if (owner && run->owner != owner.get()) {
        return false;
      }
      taken.push_back(std::move(*run));
      return true;
    });
  }
  absl::c_sort(
    taken, [](const Run& lhs, const Run& rhs) { return lhs.IsEarlier(rhs); });
  return taken;
}

DataChunk& FullSort::ComputePayload(DataChunk& input_chunk,
                                    LocalSinkState& lstate) const {
  return downCast<FullSortLocalSinkState>(lstate).payload.Compute(input_chunk);
}

bool FullSort::TryCollect(OperatorSinkInput& sink) const {
  auto& gstate = downCast<FullSortGlobalSinkState>(sink.global_state);
  auto& lstate = downCast<FullSortLocalSinkState>(sink.local_state);
  if (!gstate.ordered) {
    return false;
  }
  if (!lstate.Collect(gstate)) {
    gstate.ordered = false;
    return false;
  }
  lstate.count += lstate.payload.Rows().size();
  return true;
}

SinkResultType FullSort::Sink(ExecutionContext& context, DataChunk& input_chunk,
                              OperatorSinkInput& sink) const {
  auto& payload = ComputePayload(input_chunk, sink.local_state);
  if (TryCollect(sink)) {
    return SinkResultType::NEED_MORE_INPUT;
  }
  auto& gstate = downCast<FullSortGlobalSinkState>(sink.global_state);
  auto& lstate = downCast<FullSortLocalSinkState>(sink.local_state);
  lstate.FinishRuns(gstate);

  // OVER(ORDER BY...)
  lstate.count += input_chunk.size();

  auto& sort_local = lstate.sort_local;
  if (!sort_local) {
    sort_local = sort->GetLocalSinkState(context);
  }
  OperatorSinkInput input{*gstate.sort_global, *sort_local,
                          sink.interrupt_state};
  sort->Sink(context, payload, input);

  return SinkResultType::NEED_MORE_INPUT;
}

SinkCombineResultType FullSort::Combine(
  ExecutionContext& context, OperatorSinkCombineInput& combine) const {
  auto& gstate = downCast<FullSortGlobalSinkState>(combine.global_state);
  auto& lstate = downCast<FullSortLocalSinkState>(combine.local_state);

  // OVER(ORDER BY...)
  gstate.count += lstate.count;
  lstate.FinishRuns(gstate);
  if (!lstate.sort_local) {
    return SinkCombineResultType::FINISHED;
  }
  OperatorSinkCombineInput input{*gstate.sort_global, *lstate.sort_local,
                                 combine.interrupt_state};
  sort->Combine(context, input);
  lstate.sort_local.reset();
  return SinkCombineResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// FullSortGlobalSourceState
//===--------------------------------------------------------------------===//
class FullSortGlobalSourceState : public GlobalSourceState {
 public:
  explicit FullSortGlobalSourceState(FullSortGlobalSinkState& gsink);

  FullSortGlobalSinkState& gsink;
  FullSort::ChunkRows chunk_rows;
};

FullSortGlobalSourceState::FullSortGlobalSourceState(
  FullSortGlobalSinkState& gsink)
  : gsink(gsink) {
  if (!gsink.count) {
    return;
  }

  // One sorted group
  FullSort::ChunkRow chunk_row;
  chunk_row.count = gsink.count;
  chunk_row.chunks = gsink.collected ? gsink.collected->ChunkCount()
                                     : irs::math::DivCeil64(
                                         chunk_row.count, STANDARD_VECTOR_SIZE);
  chunk_rows.emplace_back(chunk_row);
}

//===--------------------------------------------------------------------===//
// FullSort
//===--------------------------------------------------------------------===//
FullSort::FullSort(ClientContext& client,
                   std::span<const BoundOrderByNode> order_bys,
                   const Types& input_types, bool may_be_ordered,
                   idx_t partition_key_count, idx_t estimated_cardinality)
  : SortStrategy(input_types),
    may_be_ordered(may_be_ordered),
    partition_key_count(partition_key_count),
    estimated_cardinality(estimated_cardinality) {
  orders.reserve(order_bys.size());
  for (const auto& order : order_bys) {
    orders.emplace_back(order.Copy());
  }
  AddSortColumns(orders);

  sort = CreateSort(client, orders);
}

std::unique_ptr<GlobalSinkState> FullSort::GetGlobalSinkState(
  ClientContext& client) const {
  return std::make_unique<FullSortGlobalSinkState>(client, *this);
}

std::unique_ptr<LocalSinkState> FullSort::GetLocalSinkState(
  ExecutionContext& context) const {
  return std::make_unique<FullSortLocalSinkState>(context.client, *this);
}

std::unique_ptr<GlobalSourceState> FullSort::GetGlobalSourceState(
  ClientContext& client, GlobalSinkState& sink) const {
  return std::make_unique<FullSortGlobalSourceState>(
    downCast<FullSortGlobalSinkState>(sink));
}

const FullSort::ChunkRows& FullSort::GetChunkRows(
  GlobalSourceState& gstate) const {
  auto& gsource = downCast<FullSortGlobalSourceState>(gstate);
  return gsource.chunk_rows;
}

void FullSort::MaterializeColumnData(ExecutionContext& context, idx_t hash_bin,
                                     OperatorSourceInput& source) const {
  auto& gsink = downCast<FullSortGlobalSourceState>(source.global_state).gsink;
  if (gsink.ordered) {
    return;
  }
  auto& sort_global = gsink.GetSortSource(source.interrupt_state);
  auto sort_local = sort->GetLocalSourceState(context, sort_global);
  OperatorSourceInput input{sort_global, *sort_local, source.interrupt_state};
  sort->MaterializeColumnData(context, input);
}

FullSort::HashGroupPtr FullSort::GetColumnData(
  idx_t hash_bin, OperatorSourceInput& source) const {
  auto& gsink = downCast<FullSortGlobalSourceState>(source.global_state).gsink;

  D_ASSERT(hash_bin == 0);
  if (gsink.ordered) {
    return std::move(gsink.collected);
  }

  OperatorSourceInput input{*gsink.sort_source, source.local_state,
                            source.interrupt_state};
  auto result = sort->GetColumnData(input);
  D_ASSERT(result->Count() == gsink.count);
  gsink.sort_source.reset();
  return result;
}

SortStrategy::SortedGroup FullSort::GetSortedGroup(
  idx_t hash_bin, GlobalSinkState& gstate) const {
  D_ASSERT(hash_bin == 0);
  return {*sort, *downCast<FullSortGlobalSinkState>(gstate).sort_global,
          partition_key_count};
}

}  // namespace duckdb
