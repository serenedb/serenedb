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

#include "iresearch/common/sorting/full_sort.hpp"

#include <absl/algorithm/container.h>

#include <array>
#include <numeric>
#include <optional>
#include <ranges>
#include <set>
#include <tuple>

#include "iresearch/common/sorting/row_order_check.hpp"
#include "iresearch/common/sorting/sorted_run.hpp"
#include "iresearch/common/types/column/column_data_allocator.hpp"
#include "iresearch/common/types/column/column_data_collection.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/common/value_operations/value_operations.hpp"
#include "iresearch/common/vector/constant_vector.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/function/create_sort_key.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"

namespace duckdb {

struct FullSortRun {
  const LocalSinkState* owner;
  std::unique_ptr<ColumnDataCollection> rows;
  Value first;
  Value last;
  idx_t batch;
  idx_t ordinal;

  auto Position() const { return std::tie(batch, ordinal); }
  bool HasManyKeys() const { return ValueOperations::LessThan(first, last); }
};

struct FullSortRunOrder {
  bool operator()(const std::unique_ptr<FullSortRun>& lhs,
                  const std::unique_ptr<FullSortRun>& rhs) const {
    if (ValueOperations::LessThan(lhs->first, rhs->first)) {
      return true;
    }
    if (ValueOperations::LessThan(rhs->first, lhs->first)) {
      return false;
    }
    return std::tuple(lhs->HasManyKeys(), lhs->Position()) <
           std::tuple(rhs->HasManyKeys(), rhs->Position());
  }
};

using FullSortRuns =
  std::multiset<std::unique_ptr<FullSortRun>, FullSortRunOrder>;

//===--------------------------------------------------------------------===//
// FullSortGroup
//===--------------------------------------------------------------------===//
class FullSortGroup {
 public:
  FullSortGroup(ClientContext& client, const Sort& sort);

  std::atomic<idx_t> count;

  // Sink
  std::unique_ptr<GlobalSinkState> sort_global;

  // Source
  std::unique_ptr<GlobalSourceState> sort_source;
};

FullSortGroup::FullSortGroup(ClientContext& client, const Sort& sort)
  : count(0) {
  sort_global = sort.GetGlobalSinkState(client);
}

//===--------------------------------------------------------------------===//
// FullSortGlobalSinkState
//===--------------------------------------------------------------------===//
class FullSortGlobalSinkState : public GlobalSinkState {
 public:
  using HashGroupPtr = std::unique_ptr<FullSortGroup>;

  FullSortGlobalSinkState(ClientContext& client, const FullSort& full_sort);

  // OVER(PARTITION BY...) (hash grouping)
  ProgressData GetSinkProgress(ClientContext& context,
                               const ProgressData source_progress);

  bool CanPrecede(const FullSortRun& lhs, const FullSortRun& rhs) const
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  FullSortRuns::iterator AddRun(std::unique_ptr<FullSortRun> run);
  void ExtendRunFront(FullSortRuns::iterator run, Value first);
  void ExtendRunBack(FullSortRuns::iterator run, Value last);
  void FinishSort(InterruptState& interrupt);

  //! System and query state
  ClientContext& client;
  const FullSort& full_sort;
  mutable absl::Mutex lock;

  // OVER(...) (sorting)
  HashGroupPtr hash_group;

  std::atomic<bool> ordered;
  std::atomic<const FullSort::Orders*> run_orders{nullptr};
  FullSortRuns runs;
  std::unique_ptr<ColumnDataCollection> collected;
  std::shared_ptr<ColumnDataCollection> unsorted;
  ColumnDataParallelScanState unsorted_scan;
  idx_t resorted = 0;

  // Threading
  std::atomic<idx_t> count;
  //! Keeps the sink progress monotonic
  MonotonicProgress sink_progress;
};

FullSortGlobalSinkState::FullSortGlobalSinkState(ClientContext& client,
                                                 const FullSort& full_sort)
  : client(client),
    full_sort(full_sort),
    ordered(full_sort.may_be_ordered),
    count(0) {
  // Sort early into a dedicated hash group if we only sort.
  hash_group = std::make_unique<FullSortGroup>(client, *full_sort.sort);
}

bool FullSortGlobalSinkState::CanPrecede(const FullSortRun& lhs,
                                         const FullSortRun& rhs) const {
  if (full_sort.HasOrder() || lhs.Position() < rhs.Position()) {
    return !ValueOperations::GreaterThan(lhs.last, rhs.first);
  }
  return ValueOperations::LessThan(lhs.last, rhs.first);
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
                                             Value first) {
  absl::MutexLock guard(lock);
  std::swap((*run)->first, first);
  if (run != runs.begin() && !CanPrecede(**std::prev(run), **run)) {
    std::swap((*run)->first, first);
    ordered = false;
  }
}

void FullSortGlobalSinkState::ExtendRunBack(const FullSortRuns::iterator run,
                                            Value last) {
  absl::MutexLock guard(lock);
  (*run)->last = std::move(last);
  const auto next = std::next(run);
  if (next != runs.end() && !CanPrecede(**run, **next)) {
    ordered = false;
  }
}

void FullSortGlobalSinkState::FinishSort(InterruptState& interrupt) {
  auto& sort = *full_sort.sort;
  auto& global_sink = *hash_group->sort_global;
  OperatorSinkFinalizeInput hfinalize{global_sink, interrupt};
  sort.Finalize(client, hfinalize);
  hash_group->sort_source = sort.GetGlobalSourceState(client, global_sink);
}

ProgressData FullSortGlobalSinkState::GetSinkProgress(
  ClientContext& client, const ProgressData source) {
  absl::MutexLock guard(lock);
  if (ordered) {
    return sink_progress.Update(source);
  }
  const auto sorted_count =
    hash_group ? full_sort.sort->GetSortedCount(*hash_group->sort_global) : 0;
  return Sort::GetSinkProgress(source, sorted_count, count, sink_progress);
}

SinkFinalizeType FullSort::Finalize(ClientContext& client,
                                    OperatorSinkFinalizeInput& finalize) const {
  auto& gsink = finalize.global_state.Cast<FullSortGlobalSinkState>();

  // Did we get any data?
  if (!gsink.count) {
    return SinkFinalizeType::NO_OUTPUT_POSSIBLE;
  }

  // OVER(ORDER BY...)
  std::unique_ptr<ColumnDataCollection> collected;
  for (auto& run : gsink.runs) {
    if (collected) {
      collected->Combine(*run->rows);
    } else {
      collected = std::move(run->rows);
    }
  }
  gsink.runs.clear();

  if (gsink.ordered) {
    gsink.collected = std::move(collected);
  } else if (collected) {
    collected->InitializeScan(gsink.unsorted_scan);
    gsink.unsorted = std::move(collected);
  } else {
    gsink.FinishSort(finalize.interrupt_state);
  }

  return SinkFinalizeType::READY;
}

void FullSort::SortColumnData(ExecutionContext& context, hash_t hash_bin,
                              OperatorSinkFinalizeInput& finalize) const {
  auto& gsink = finalize.global_state.Cast<FullSortGlobalSinkState>();
  std::shared_ptr<ColumnDataCollection> unsorted;
  {
    absl::MutexLock guard(gsink.lock);
    unsorted = gsink.unsorted;
  }
  if (!unsorted) {
    return;
  }

  auto& sort_global = *gsink.hash_group->sort_global;
  auto sort_local = sort->GetLocalSinkState(context);
  OperatorSinkInput sink{sort_global, *sort_local, finalize.interrupt_state};
  DataChunk chunk;
  unsorted->InitializeScanChunk(chunk);
  ColumnDataLocalScanState local_scan;
  idx_t sunk = 0;
  while (unsorted->Scan(gsink.unsorted_scan, local_scan, chunk)) {
    sort->Sink(context, chunk, sink);
    sunk += chunk.size();
  }
  OperatorSinkCombineInput combine{sort_global, *sort_local,
                                   finalize.interrupt_state};
  sort->Combine(context, combine);

  absl::MutexLock guard(gsink.lock);
  gsink.resorted += sunk;
  if (gsink.unsorted && gsink.resorted == unsorted->Count()) {
    gsink.unsorted.reset();
    gsink.FinishSort(finalize.interrupt_state);
  }
}

ProgressData FullSort::GetSinkProgress(ClientContext& client,
                                       GlobalSinkState& gstate,
                                       const ProgressData source) const {
  auto& gsink = gstate.Cast<FullSortGlobalSinkState>();
  return gsink.GetSinkProgress(client, source);
}

//===--------------------------------------------------------------------===//
// FullSortLocalSinkState
//===--------------------------------------------------------------------===//
// Formerly PartitionLocalSinkState
class FullSortLocalSinkState : public LocalSinkState {
 public:
  using LocalSortStatePtr = std::unique_ptr<LocalSinkState>;

  FullSortLocalSinkState(ExecutionContext& context, const FullSort& full_sort);

  //! Global state
  const FullSort& full_sort;

  //! Shared expression evaluation
  ExpressionExecutor sort_exec;
  DataChunk group_chunk;
  DataChunk sort_chunk;
  DataChunk payload_chunk;

  //! Compute the hash values
  void Hash(DataChunk& input_chunk, Vector& hash_vector);
  //! Merge the state into the global state.
  void Combine(ExecutionContext& context);

  // OVER(ORDER BY...) (only sorting)
  LocalSortStatePtr sort_local;

  void ComputePayload(DataChunk& input_chunk);
  bool Collect(FullSortGlobalSinkState& gstate);
  void FinishRuns(FullSortGlobalSinkState& gstate);
  void StartBatch(const idx_t index) { batch = index; }
  idx_t CollectedSize() const { return collected_allocator->SizeInBytes(); }

 private:
  static constexpr idx_t MIN_RUNS = 16;
  static constexpr idx_t CHUNKS_PER_RUN = 8;
  static constexpr idx_t CHUNKS_PER_PUBLISH = 8;
  static constexpr idx_t MAX_PIECES = 64;
  static constexpr idx_t MAX_PARTITIONS = 128;
  static constexpr idx_t MIN_PARTITION_ROWS = 1024;
  static constexpr idx_t MIN_FLIP_ROWS = 1024;
  static constexpr idx_t PARTITION_SLOTS = 4 * MAX_PARTITIONS;

  struct OpenRun {
    std::optional<FullSortRuns::iterator> run;
    ColumnDataAppendState append;
    std::vector<std::unique_ptr<ColumnDataCollection>> backward_pieces;
    Value first;
    Value last;
    idx_t unpublished_chunks = 0;
  };

  struct OpenPartition {
    hash_t hash;
    OpenRun run;
    DataChunk buffer;
  };

  void ChooseOrders(FullSortGlobalSinkState& gstate);
  bool IsOrdered(const DataChunk& rows);
  bool IsReversed(const DataChunk& rows);
  void ComputeBoundaryKeys(const DataChunk& rows);
  std::unique_ptr<ColumnDataCollection> NewCollection() const {
    return std::make_unique<ColumnDataCollection>(collected_allocator,
                                                  full_sort.payload_types);
  }
  bool TryExtendRun(FullSortGlobalSinkState& gstate, OpenRun& open,
                    DataChunk& rows);
  void ExtendRun(FullSortGlobalSinkState& gstate, OpenRun& open,
                 DataChunk& rows);
  void ExtendRunBackwards(FullSortGlobalSinkState& gstate, OpenRun& open);
  void PublishRun(FullSortGlobalSinkState& gstate, OpenRun& open);
  void FinishRun(FullSortGlobalSinkState& gstate, OpenRun& open);
  bool CollectPartitions(FullSortGlobalSinkState& gstate);
  idx_t FindPartition(hash_t hash);
  void AddToPartition(FullSortGlobalSinkState& gstate, OpenPartition& partition,
                      sel_t* rows, idx_t count);
  void FlushPartition(FullSortGlobalSinkState& gstate,
                      OpenPartition& partition);
  void ForgetPartitions() {
    partitions.clear();
    partition_slots.fill(0);
    partitioned_rows = 0;
  }

  OpenRun open_run;
  std::vector<std::unique_ptr<OpenPartition>> partitions;
  std::array<uint8_t, PARTITION_SLOTS> partition_slots{};
  idx_t partitioned_rows = 0;
  SelectionVector partition_rows{STANDARD_VECTOR_SIZE};
  DataChunk partition_keys;
  Vector partition_hashes{LogicalType::HASH};
  std::shared_ptr<ColumnDataAllocator> collected_allocator;
  SelectionVector backwards{STANDARD_VECTOR_SIZE};
  SelectionVector backwards_by_peers{STANDARD_VECTOR_SIZE};
  DataChunk reversed_rows;
  idx_t batch = 0;
  idx_t run_count = 0;
  idx_t chunk_count = 0;
  const FullSort::Orders* run_orders = nullptr;
  std::vector<OrderModifiers> key_modifiers;
  DataChunk run_rows;
  DataChunk boundary_rows;
  DataChunk boundary_keys;
  RowOrderCheck order_check;
};

FullSortLocalSinkState::FullSortLocalSinkState(ExecutionContext& context,
                                               const FullSort& full_sort)
  : full_sort(full_sort), sort_exec(context.client) {
  std::vector<LogicalType> sort_types;
  for (const auto& expr : full_sort.sort_exprs) {
    sort_types.emplace_back(expr->GetReturnType());
    sort_exec.AddExpression(*expr);
  }
  sort_chunk.Initialize(context.client, sort_types);

  auto payload_types = full_sort.payload_types;

  // OVER(ORDER BY...)
  auto& sort = *full_sort.sort;
  sort_local = sort.GetLocalSinkState(context);
  payload_chunk.Initialize(context.client, payload_types);
  std::vector<LogicalType> partition_types;
  partition_types.reserve(full_sort.partition_key_count);
  for (idx_t i = 0; i < full_sort.partition_key_count; ++i) {
    partition_types.push_back(payload_types[full_sort.sort_ids[i]]);
  }
  partition_keys.InitializeEmpty(partition_types);
  run_rows.InitializeEmpty(payload_types);
  std::vector<LogicalType> key_types;
  for (const auto& order : full_sort.orders) {
    key_types.push_back(order.expression->GetReturnType());
  }
  boundary_rows.InitializeEmpty(key_types);
  boundary_keys.Initialize(context.client, {LogicalType::BLOB});
  collected_allocator = std::make_shared<ColumnDataAllocator>(
    context.client, ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR);
  for (idx_t i = 0; i < STANDARD_VECTOR_SIZE; ++i) {
    backwards.set_index(i, STANDARD_VECTOR_SIZE - 1 - i);
  }
}

void FullSortLocalSinkState::ChooseOrders(FullSortGlobalSinkState& gstate) {
  const FullSort::Orders* chosen = gstate.run_orders;
  if (!chosen) {
    run_orders = &full_sort.orders;
    if (full_sort.partition_key_count &&
        payload_chunk.size() >= MIN_FLIP_ROWS && !IsOrdered(payload_chunk)) {
      run_orders = &full_sort.flipped_orders;
      if (!IsOrdered(payload_chunk) && !IsReversed(payload_chunk)) {
        run_orders = &full_sort.orders;
      }
    }
    if (gstate.run_orders.compare_exchange_strong(chosen, run_orders)) {
      chosen = run_orders;
    }
  }
  run_orders = chosen;
  for (const auto& order : *run_orders) {
    key_modifiers.emplace_back(order.type, order.null_order);
  }
}

bool FullSortLocalSinkState::IsOrdered(const DataChunk& rows) {
  order_check.Reset(rows.size());
  return !order_check.CountBreaks(*run_orders, full_sort.sort_ids, 0, rows);
}

bool FullSortLocalSinkState::IsReversed(const DataChunk& rows) {
  const auto count = rows.size();
  if (!reversed_rows.ColumnCount()) {
    reversed_rows.Initialize(sort_exec.GetContext(), full_sort.payload_types);
  }
  reversed_rows.Reset();
  reversed_rows.Append(
    rows,
    SelectionVector(backwards.data() + STANDARD_VECTOR_SIZE - count, count),
    count);
  if (!IsOrdered(reversed_rows)) {
    return false;
  }

  order_check.Reset(count);
  idx_t peers = 0;
  for (const auto sort_id : full_sort.sort_ids) {
    peers = order_check.KeepPeers(rows.data[sort_id]);
  }
  if (!peers) {
    return true;
  }
  std::array<bool, STANDARD_VECTOR_SIZE> follows_peer{};
  for (idx_t i = 0; i < peers; ++i) {
    follows_peer[order_check.Peer(i) + 1] = true;
  }
  idx_t added = 0;
  for (auto begin = count, end = count; begin-- > 0;) {
    if (follows_peer[begin]) {
      continue;
    }
    for (auto row = begin; row < end; ++row) {
      backwards_by_peers.set_index(added++, row);
    }
    end = begin;
  }
  reversed_rows.Reset();
  reversed_rows.Append(rows, backwards_by_peers, count);
  return true;
}

bool FullSortLocalSinkState::TryExtendRun(FullSortGlobalSinkState& gstate,
                                          OpenRun& open, DataChunk& rows) {
  const auto reads_backwards = !open.backward_pieces.empty();
  if (reads_backwards && IsReversed(rows)) {
    ExtendRunBackwards(gstate, open);
    return true;
  }
  if (IsOrdered(rows)) {
    ExtendRun(gstate, open, rows);
    return true;
  }
  if (!reads_backwards && IsReversed(rows)) {
    ExtendRunBackwards(gstate, open);
    return true;
  }
  return false;
}

bool FullSortLocalSinkState::Collect(FullSortGlobalSinkState& gstate) {
  if (!run_orders) {
    ChooseOrders(gstate);
  }
  if (!partitions.empty()) {
    return CollectPartitions(gstate);
  }
  const auto count = payload_chunk.size();
  if (run_count <= MIN_RUNS + chunk_count / CHUNKS_PER_RUN) {
    ++chunk_count;
    if (TryExtendRun(gstate, open_run, payload_chunk)) {
      return true;
    }
    order_check.Reset(count);
    if (order_check.CountBreaks(*run_orders, full_sort.sort_ids, 0,
                                payload_chunk) == 1) {
      const auto break_begin = order_check.BreakBegin();
      run_rows.Slice(payload_chunk, 0, break_begin);
      ExtendRun(gstate, open_run, run_rows);
      run_rows.Slice(payload_chunk, break_begin, count);
      ExtendRun(gstate, open_run, run_rows);
      return true;
    }
  }
  return full_sort.partition_key_count && CollectPartitions(gstate);
}

idx_t FullSortLocalSinkState::FindPartition(const hash_t hash) {
  auto slot = hash % PARTITION_SLOTS;
  while (partition_slots[slot]) {
    const idx_t partition = partition_slots[slot] - 1;
    if (partitions[partition]->hash == hash) {
      return partition;
    }
    slot = (slot + 1) % PARTITION_SLOTS;
  }
  const auto partition = partitions.size();
  if (partition < MAX_PARTITIONS) {
    partitions.emplace_back(std::make_unique<OpenPartition>(hash));
    partition_slots[slot] = static_cast<uint8_t>(partition + 1);
  }
  return partition;
}

bool FullSortLocalSinkState::CollectPartitions(
  FullSortGlobalSinkState& gstate) {
  const auto count = payload_chunk.size();
  const auto is_first = partitions.empty();
  for (idx_t i = 0; i < full_sort.partition_key_count; ++i) {
    partition_keys.data[i].Reference(payload_chunk.data[full_sort.sort_ids[i]]);
  }
  VectorOperations::Hash(partition_keys.data, partition_hashes, count);
  UnifiedVectorFormat hashes;
  partition_hashes.ToUnifiedFormat(hashes);
  const auto hash_data = UnifiedVectorFormat::GetData<hash_t>(hashes);
  std::array<uint8_t, STANDARD_VECTOR_SIZE> row_partitions;
  std::array<idx_t, MAX_PARTITIONS> ends{};
  for (idx_t row = 0; row < count; ++row) {
    const auto partition = FindPartition(hash_data[hashes.sel->get_index(row)]);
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
      return CollectPartitions(gstate);
    }
    row_partitions[row] = static_cast<uint8_t>(partition);
    ++ends[partition];
  }
  std::partial_sum(ends.begin(), ends.end(), ends.begin());
  for (auto row = count; row-- > 0;) {
    partition_rows.set_index(--ends[row_partitions[row]], row);
  }

  for (idx_t i = 0; i < partitions.size(); ++i) {
    const auto begin = ends[i];
    const auto end = i + 1 < partitions.size() ? ends[i + 1] : count;
    AddToPartition(gstate, *partitions[i], partition_rows.data() + begin,
                   end - begin);
  }
  if (is_first) {
    if (!absl::c_all_of(partitions, [&](const auto& partition) {
          return IsOrdered(partition->buffer) || IsReversed(partition->buffer);
        })) {
      ForgetPartitions();
      return false;
    }
    FinishRun(gstate, open_run);
  }
  partitioned_rows += count;
  return true;
}

void FullSortLocalSinkState::AddToPartition(FullSortGlobalSinkState& gstate,
                                            OpenPartition& partition,
                                            sel_t* rows, idx_t count) {
  auto& buffer = partition.buffer;
  if (!buffer.ColumnCount()) {
    buffer.Initialize(sort_exec.GetContext(), full_sort.payload_types);
  }
  while (count) {
    const auto added =
      std::min<idx_t>(count, STANDARD_VECTOR_SIZE - buffer.size());
    buffer.Append(payload_chunk, SelectionVector(rows, added), added);
    rows += added;
    count -= added;
    if (buffer.size() == STANDARD_VECTOR_SIZE) {
      FlushPartition(gstate, partition);
    }
  }
}

void FullSortLocalSinkState::FlushPartition(FullSortGlobalSinkState& gstate,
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

void FullSortLocalSinkState::FinishRuns(FullSortGlobalSinkState& gstate) {
  FinishRun(gstate, open_run);
  for (const auto& partition : partitions) {
    FlushPartition(gstate, *partition);
    FinishRun(gstate, partition->run);
  }
}

void FullSortLocalSinkState::PublishRun(FullSortGlobalSinkState& gstate,
                                        OpenRun& open) {
  if (open.backward_pieces.empty()) {
    gstate.ExtendRunBack(*open.run, open.last);
  } else {
    gstate.ExtendRunFront(*open.run, open.first);
  }
  open.unpublished_chunks = 0;
}

void FullSortLocalSinkState::FinishRun(FullSortGlobalSinkState& gstate,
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

void FullSortLocalSinkState::ComputeBoundaryKeys(const DataChunk& rows) {
  SelectionVector boundary(2);
  boundary.set_index(0, 0);
  boundary.set_index(1, rows.size() - 1);
  boundary_rows.Reset();
  for (idx_t i = 0; i < boundary_rows.ColumnCount(); ++i) {
    boundary_rows.data[i].Slice(rows.data[full_sort.sort_ids[i]], boundary, 2);
  }
  boundary_rows.SetChildCardinality(2);
  boundary_keys.Reset();
  CreateSortKeyHelpers::CreateSortKey(boundary_rows, key_modifiers,
                                      boundary_keys.data[0]);
}

void FullSortLocalSinkState::ExtendRun(FullSortGlobalSinkState& gstate,
                                       OpenRun& open, DataChunk& rows) {
  ComputeBoundaryKeys(rows);
  auto first = boundary_keys.GetValue(0, 0);
  if (open.run && (!open.backward_pieces.empty() ||
                   ValueOperations::GreaterThan(open.last, first))) {
    FinishRun(gstate, open);
  }
  open.last = boundary_keys.GetValue(0, 1);
  if (!open.run) {
    auto collection = NewCollection();
    open.append = ColumnDataAppendState();
    collection->InitializeAppend(open.append);
    open.run = gstate.AddRun(std::make_unique<FullSortRun>(
      this, std::move(collection), std::move(first), open.last, batch,
      run_count));
    ++run_count;
  } else if (++open.unpublished_chunks == CHUNKS_PER_PUBLISH) {
    PublishRun(gstate, open);
  }
  (**open.run)->rows->Append(open.append, rows);
}

void FullSortLocalSinkState::ExtendRunBackwards(FullSortGlobalSinkState& gstate,
                                                OpenRun& open) {
  ComputeBoundaryKeys(reversed_rows);
  auto last = boundary_keys.GetValue(0, 1);
  if (open.run && (open.backward_pieces.empty() ||
                   open.backward_pieces.size() == MAX_PIECES ||
                   ValueOperations::GreaterThan(last, open.first) ||
                   (!full_sort.HasOrder() &&
                    !ValueOperations::LessThan(last, open.first)))) {
    FinishRun(gstate, open);
  }
  open.first = boundary_keys.GetValue(0, 0);
  if (!open.run) {
    open.run = gstate.AddRun(std::make_unique<FullSortRun>(
      this, NewCollection(), open.first, std::move(last), batch, run_count));
    ++run_count;
  } else if (++open.unpublished_chunks == CHUNKS_PER_PUBLISH) {
    PublishRun(gstate, open);
  }
  open.backward_pieces.emplace_back(NewCollection())->Append(reversed_rows);
}

SinkNextBatchType FullSort::NextBatch(ExecutionContext& context,
                                      OperatorSinkNextBatchInput& batch) const {
  auto& gstate = batch.global_state.Cast<FullSortGlobalSinkState>();
  auto& lstate = batch.local_state.Cast<FullSortLocalSinkState>();
  lstate.FinishRuns(gstate);
  if (lstate.partition_info.batch_index.IsValid()) {
    lstate.StartBatch(lstate.partition_info.batch_index.GetIndex());
  }
  return SinkNextBatchType::READY;
}

bool FullSort::IsOrdered(const GlobalSinkState& gstate) const {
  return gstate.Cast<FullSortGlobalSinkState>().ordered;
}

idx_t FullSort::GetCollectedSize(const LocalSinkState& lstate) const {
  return lstate.Cast<FullSortLocalSinkState>().CollectedSize();
}

std::vector<FullSort::Run> FullSort::TakeRuns(
  GlobalSinkState& sink, optional_ptr<LocalSinkState> owner) const {
  auto& gstate = sink.Cast<FullSortGlobalSinkState>();
  if (owner) {
    owner->Cast<FullSortLocalSinkState>().FinishRuns(gstate);
  }

  std::vector<Run> taken;
  {
    absl::MutexLock guard(gstate.lock);
    std::erase_if(gstate.runs, [&](const std::unique_ptr<FullSortRun>& run) {
      if (owner && run->owner != owner.get()) {
        return false;
      }
      taken.emplace_back(run->batch, run->ordinal, std::move(run->rows));
      return true;
    });
  }
  absl::c_sort(taken, [](const Run& lhs, const Run& rhs) {
    return std::tie(lhs.batch, lhs.ordinal) < std::tie(rhs.batch, rhs.ordinal);
  });
  return taken;
}

bool FullSort::TryCollect(DataChunk& input_chunk,
                          OperatorSinkInput& sink) const {
  auto& gstate = sink.global_state.Cast<FullSortGlobalSinkState>();
  auto& lstate = sink.local_state.Cast<FullSortLocalSinkState>();
  if (!gstate.ordered) {
    return false;
  }
  lstate.ComputePayload(input_chunk);
  if (!lstate.Collect(gstate)) {
    gstate.ordered = false;
    return false;
  }
  gstate.count += input_chunk.size();
  gstate.hash_group->count += input_chunk.size();
  return true;
}

void FullSortLocalSinkState::ComputePayload(DataChunk& input_chunk) {
  // Payload prefix is the input data
  payload_chunk.Reset();
  for (column_t i = 0; i < input_chunk.ColumnCount(); ++i) {
    payload_chunk.data[i].Reference(input_chunk.data[i]);
  }

  // Compute any sort columns that are not references and append them to the end
  // of the payload
  if (!full_sort.sort_exprs.empty()) {
    sort_chunk.Reset();
    sort_exec.Execute(input_chunk, sort_chunk);
    for (column_t i = 0; i < sort_chunk.ColumnCount(); ++i) {
      payload_chunk.data[input_chunk.ColumnCount() + i].Reference(
        sort_chunk.data[i]);
    }
  }

  // Append a forced payload column
  if (full_sort.force_payload) {
    auto& vec =
      payload_chunk.data[input_chunk.ColumnCount() + sort_chunk.ColumnCount()];
    D_ASSERT(vec.GetType().id() == LogicalTypeId::BOOLEAN);
    ConstantVector::SetNull(vec, count_t(input_chunk.size()));
  }
}

SinkResultType FullSort::Sink(ExecutionContext& context, DataChunk& input_chunk,
                              OperatorSinkInput& sink) const {
  if (TryCollect(input_chunk, sink)) {
    return SinkResultType::NEED_MORE_INPUT;
  }
  auto& gstate = sink.global_state.Cast<FullSortGlobalSinkState>();
  auto& lstate = sink.local_state.Cast<FullSortLocalSinkState>();
  lstate.FinishRuns(gstate);
  lstate.ComputePayload(input_chunk);

  // OVER(ORDER BY...)
  auto& hash_group = *gstate.hash_group;
  gstate.count += input_chunk.size();
  hash_group.count += input_chunk.size();

  auto& sort_local = lstate.sort_local;
  D_ASSERT(sort_local);
  OperatorSinkInput input{*hash_group.sort_global, *sort_local,
                          sink.interrupt_state};
  sort->Sink(context, lstate.payload_chunk, input);

  return SinkResultType::NEED_MORE_INPUT;
}

SinkCombineResultType FullSort::Combine(
  ExecutionContext& context, OperatorSinkCombineInput& combine) const {
  auto& gstate = combine.global_state.Cast<FullSortGlobalSinkState>();
  auto& lstate = combine.local_state.Cast<FullSortLocalSinkState>();

  // OVER(ORDER BY...)
  lstate.FinishRuns(gstate);
  D_ASSERT(lstate.sort_local);
  auto& hash_group = *gstate.hash_group;
  OperatorSinkCombineInput input{*hash_group.sort_global, *lstate.sort_local,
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
  using ChunkRow = FullSort::ChunkRow;
  using ChunkRows = FullSort::ChunkRows;

  FullSortGlobalSourceState(ClientContext& client,
                            FullSortGlobalSinkState& gsink);

  FullSortGlobalSinkState& gsink;
  ChunkRows chunk_rows;
};

FullSortGlobalSourceState::FullSortGlobalSourceState(
  ClientContext& client, FullSortGlobalSinkState& gsink)
  : gsink(gsink) {
  if (!gsink.count) {
    return;
  }

  // One sorted group
  ChunkRow chunk_row;

  auto& hash_group = gsink.hash_group;
  if (hash_group) {
    chunk_row.count = hash_group->count;
    chunk_row.chunks =
      gsink.collected
        ? gsink.collected->ChunkCount()
        : (chunk_row.count + STANDARD_VECTOR_SIZE - 1) / STANDARD_VECTOR_SIZE;
  }

  chunk_rows.emplace_back(chunk_row);
}

//===--------------------------------------------------------------------===//
// FullSort
//===--------------------------------------------------------------------===//
FullSort::FullSort(ClientContext& client,
                   const std::vector<BoundOrderByNode>& order_bys,
                   const Types& input_types, bool require_payload,
                   bool may_be_ordered, idx_t partition_key_count)
  : SortStrategy(input_types),
    may_be_ordered(may_be_ordered),
    partition_key_count(partition_key_count) {
  // We have to compute ordering expressions ourselves and materialise them.
  // To do this, we scan the orders and add generate extra payload columns that
  // we can reference.
  for (const auto& order : order_bys) {
    orders.emplace_back(order.Copy());
  }

  for (auto& order : orders) {
    auto& expr = *order.expression;
    if (expr.GetExpressionClass() == ExpressionClass::BOUND_REF) {
      auto& ref = expr.Cast<BoundReferenceExpression>();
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
  for (const auto& order : orders) {
    auto& flipped = flipped_orders.emplace_back(order.Copy());
    if (flipped_orders.size() <= partition_key_count) {
      flipped.type = order.type == OrderType::ASCENDING ? OrderType::DESCENDING
                                                        : OrderType::ASCENDING;
      flipped.null_order = order.null_order == OrderByNullType::NULLS_FIRST
                             ? OrderByNullType::NULLS_LAST
                             : OrderByNullType::NULLS_FIRST;
    }
  }

  // If a payload column is required, check whether there is one already
  if (require_payload) {
    // Watch out for duplicate sort keys!
    irs::containers::NodeHashSet<column_t> sort_set(sort_ids.begin(),
                                                    sort_ids.end());
    force_payload = (sort_set.size() >= payload_types.size());
    if (force_payload) {
      payload_types.emplace_back(LogicalType::BOOLEAN);
    }
  }
  std::vector<idx_t> projection_map;
  sort = std::make_unique<Sort>(client, orders, payload_types, projection_map);
}

std::unique_ptr<GlobalSinkState> FullSort::GetGlobalSinkState(
  ClientContext& client) const {
  return std::make_unique<FullSortGlobalSinkState>(client, *this);
}

std::unique_ptr<LocalSinkState> FullSort::GetLocalSinkState(
  ExecutionContext& context) const {
  return std::make_unique<FullSortLocalSinkState>(context, *this);
}

std::unique_ptr<GlobalSourceState> FullSort::GetGlobalSourceState(
  ClientContext& client, GlobalSinkState& sink) const {
  return std::make_unique<FullSortGlobalSourceState>(
    client, sink.Cast<FullSortGlobalSinkState>());
}

const FullSort::ChunkRows& FullSort::GetHashGroups(
  GlobalSourceState& gstate) const {
  auto& gsource = gstate.Cast<FullSortGlobalSourceState>();
  return gsource.chunk_rows;
}

SourceResultType FullSort::MaterializeSortedData(
  ExecutionContext& context, bool build_runs,
  OperatorSourceInput& source) const {
  auto& gsource = source.global_state.Cast<FullSortGlobalSourceState>();
  auto& gsink = gsource.gsink;
  auto& hash_group = *gsink.hash_group;
  if (gsink.ordered) {
    D_ASSERT(!build_runs);
    return SourceResultType::FINISHED;
  }

  auto& sort_global = *hash_group.sort_source;
  auto sort_local = sort->GetLocalSourceState(context, sort_global);

  OperatorSourceInput input{sort_global, *sort_local, source.interrupt_state};
  if (build_runs) {
    return sort->MaterializeSortedRun(context, input);
  } else {
    return sort->MaterializeColumnData(context, input);
  }
}

SourceResultType FullSort::MaterializeColumnData(
  ExecutionContext& execution, idx_t hash_bin,
  OperatorSourceInput& source) const {
  return MaterializeSortedData(execution, false, source);
}

FullSort::HashGroupPtr FullSort::GetColumnData(
  idx_t hash_bin, OperatorSourceInput& source) const {
  auto& gsource = source.global_state.Cast<FullSortGlobalSourceState>();
  auto& gsink = gsource.gsink;
  auto& hash_group = *gsink.hash_group;

  D_ASSERT(hash_bin == 0);
  if (gsink.ordered) {
    return std::move(gsink.collected);
  }

  auto& sort_global = *hash_group.sort_source;

  OperatorSourceInput input{sort_global, source.local_state,
                            source.interrupt_state};
  auto result = sort->GetColumnData(input);
  hash_group.sort_source.reset();

  // Just because MaterializeColumnData returned FINISHED doesn't mean that the
  // same thread will get the result...
  if (result && result->Count() == hash_group.count) {
    return result;
  }

  return nullptr;
}

SourceResultType FullSort::MaterializeSortedRun(
  ExecutionContext& context, idx_t hash_bin,
  OperatorSourceInput& source) const {
  return MaterializeSortedData(context, true, source);
}

FullSort::SortedRunPtr FullSort::GetSortedRun(
  ClientContext& client, idx_t hash_bin, OperatorSourceInput& source) const {
  auto& gsource = source.global_state.Cast<FullSortGlobalSourceState>();
  auto& gsink = gsource.gsink;
  auto& hash_group = *gsink.hash_group;

  D_ASSERT(hash_bin == 0);

  auto& sort_global = *hash_group.sort_source;

  auto result = sort->GetSortedRun(sort_global);
  if (!result) {
    D_ASSERT(hash_group.count == 0);
    result = std::make_unique<SortedRun>(client, *sort, false);
  }

  hash_group.sort_source.reset();

  return result;
}

}  // namespace duckdb
