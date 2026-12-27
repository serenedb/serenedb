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

#include "iresearch/execution/aggregate_hashtable.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <bit>
#include <span>

#include "iresearch/common/atomic.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/fault_points.hpp"
#include "iresearch/common/operator/comparison_operators.hpp"
#include "iresearch/common/radix_partitioning.hpp"
#include "iresearch/common/row_operations/row_operations.hpp"
#include "iresearch/common/types/null_value.hpp"
#include "iresearch/common/types/row/key_type_axis.hpp"
#include "iresearch/common/types/row/tuple_data_iterator.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/execution/group_pruning.hpp"
#include "iresearch/execution/ht_entry.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/prefetch.hpp"
#include "iresearch/utils/simd.hpp"

namespace duckdb {

using ValidityBytes = TupleDataLayout::ValidityBytes;

GroupedAggregateHashTable::GroupedAggregateHashTable(
  ClientContext& context, Allocator& allocator,
  std::vector<LogicalType> group_types, std::vector<LogicalType> payload_types,
  const std::vector<BoundAggregateExpression*>& bindings,
  idx_t initial_capacity, idx_t radix_bits,
  TupleDataValidityType group_validity)
  : GroupedAggregateHashTable(context, allocator, std::move(group_types),
                              std::move(payload_types),
                              AggregateObject::CreateAggregateObjects(bindings),
                              initial_capacity, radix_bits, group_validity) {}

GroupedAggregateHashTable::GroupedAggregateHashTable(
  ClientContext& context, Allocator& allocator,
  std::vector<LogicalType> group_types, TupleDataValidityType group_validity)
  : GroupedAggregateHashTable(context, allocator, std::move(group_types), {},
                              std::vector<AggregateObject>(), InitialCapacity(),
                              0, group_validity) {}

GroupedAggregateHashTable::AggregateHTAppendState::AggregateHTAppendState(
  ArenaAllocator& allocator)
  : new_groups(STANDARD_VECTOR_SIZE), row_state(allocator) {}

AggregateHTProbeState::AggregateHTProbeState()
  : hashes(LogicalType::HASH),
    ht_offsets(LogicalType::UBIGINT),
    hash_salts(LogicalType::HASH),
    addresses(LogicalType::POINTER),
    group_compare_vector(STANDARD_VECTOR_SIZE),
    no_match_vector(STANDARD_VECTOR_SIZE) {}

AggregateHTLookupState::AggregateHTLookupState()
  : missing_vector(STANDARD_VECTOR_SIZE) {}

GroupedAggregateHashTable::GroupedAggregateHashTable(
  ClientContext& context_p, Allocator& allocator,
  std::vector<LogicalType> group_types_p,
  std::vector<LogicalType> payload_types_p,
  std::vector<AggregateObject> aggregate_objects_p, idx_t initial_capacity,
  idx_t radix_bits, TupleDataValidityType group_validity)
  : BaseAggregateHashTable(context_p, allocator, aggregate_objects_p,
                           std::move(payload_types_p)),
    context(context_p),
    radix_bits(radix_bits),
    count(0),
    capacity(0),
    sink_count(0),
    skip_lookups(false),
    adopted_rows(false),
    enable_hll(false),
    aggregate_allocator(std::make_shared<ArenaAllocator>(allocator)),
    state(*aggregate_allocator) {
  state.owner = this;
  state.initialized = true;
  clustered_state.all_clustered = AllAggregatesClustered(aggregate_objects_p);
  clustered_state.n_clustered = CountAggregatesClustered(aggregate_objects_p);
  if (clustered_state.n_clustered > 1) {
    clustered_state.Initialize();
  }

  // Append hash column to the end and initialise the row layout
  group_types_p.emplace_back(LogicalType::HASH);

  auto layout = std::make_shared<TupleDataLayout>();
  layout->Initialize(std::move(group_types_p), std::move(aggregate_objects_p),
                     group_validity);
  layout_ptr = std::move(layout);

  hash_offset = layout_ptr->GetOffsets()[layout_ptr->ColumnCount() - 1];

  // Partitioned data and pointer table
  InitializePartitionedData();
  Resize(initial_capacity);

  // Predicates
  const auto expr_type =
    (layout_ptr->CannotHaveNull() && !layout_ptr->HasNestedTypes())
      ? ExpressionType::COMPARE_EQUAL
      : ExpressionType::COMPARE_NOT_DISTINCT_FROM;
  predicates.resize(layout_ptr->ColumnCount() - 1, expr_type);
  row_matcher.Initialize(true, *layout_ptr, predicates);
}

void GroupedAggregateHashTable::InitializePartitionedData() {
  if (!partitioned_data ||
      RadixPartitioning::RadixBitsOfPowerOfTwo(
        partitioned_data->PartitionCount()) != radix_bits) {
    D_ASSERT(!partitioned_data || partitioned_data->Count() == 0);
    partitioned_data = std::make_unique<PartitionedTupleData>(
      buffer_manager, layout_ptr, MemoryTag::HASH_TABLE, radix_bits,
      layout_ptr->ColumnCount() - 1, context);
  } else {
    partitioned_data->Reset();
  }

  D_ASSERT(GetLayout().GetAggrWidth() == layout_ptr->GetAggrWidth());
  D_ASSERT(GetLayout().GetDataWidth() == layout_ptr->GetDataWidth());
  D_ASSERT(GetLayout().GetRowWidth() == layout_ptr->GetRowWidth());

  partitioned_data->InitializeAppendState(
    partitioned_append, TupleDataPinProperties::KEEP_EVERYTHING_PINNED);
  ForgetNewRows();
  state.dict_state.dictionary_id.clear();
}

void GroupedAggregateHashTable::AppendGroups(const SelectionVector& sel,
                                             const idx_t count) {
  partitioned_data->AppendUnified(partitioned_append, state.group_chunk, sel,
                                  count);
  RowOperations::InitializeStates(
    *layout_ptr, partitioned_append.chunk_state.row_locations,
    *FlatVector::IncrementalSelectionVector(), count);
}

const PartitionedTupleData& GroupedAggregateHashTable::GetPartitionedData()
  const {
  return *partitioned_data;
}

std::unique_ptr<PartitionedTupleData>
GroupedAggregateHashTable::AcquirePartitionedData(
  std::unique_ptr<PartitionedTupleData> replacement) {
  // Flush/unpin partitioned data
  partitioned_data->FlushAppendState(partitioned_append);
  partitioned_data->Unpin();

  // Return and re-initialize
  auto result = std::move(partitioned_data);
  partitioned_data = std::move(replacement);
  absl::Cleanup destroy = [&] { DestroyStates(*result); };
  InitializePartitionedData();
  std::move(destroy).Cancel();
  return result;
}

std::unique_ptr<PartitionedTupleData>
GroupedAggregateHashTable::TakePinnedData() {
  partitioned_data->FlushAppendState(partitioned_append);
  return std::move(partitioned_data);
}

void GroupedAggregateHashTable::Abandon() {
  // Start over
  ClearPointerTable();
  count = 0;
  adopted_rows = false;
  new_rows_repeat = !new_rows.empty();

  // Resetting the id ensures the dict state is reset properly when needed
  state.dict_state.dictionary_id.clear();
}

void GroupedAggregateHashTable::Abandon(const idx_t new_capacity) {
  if (new_capacity == capacity) {
    Abandon();
    return;
  }
  count = 0;
  adopted_rows = false;
  new_rows_repeat = !new_rows.empty();
  state.dict_state.dictionary_id.clear();
  Resize(new_capacity);
}

void GroupedAggregateHashTable::Repartition() {
  D_ASSERT(!adopted_rows);
  auto old = AcquirePartitionedData();
  D_ASSERT(old->GetPartitions().size() !=
           partitioned_data->GetPartitions().size());
  absl::Cleanup destroy = [&] { DestroyStates(*old); };
  old->Repartition(context, *partitioned_data);
  std::move(destroy).Cancel();
}

std::shared_ptr<ArenaAllocator>
GroupedAggregateHashTable::GetAggregateAllocator() {
  return aggregate_allocator;
}

void GroupedAggregateHashTable::ReferToStrings(
  StringReferenceLimits& limits, const optional_ptr<Pipeline> pipeline) {
  string_references.Enable(partitioned_append.chunk_state, *layout_ptr, limits,
                           pipeline);
}

void GroupedAggregateHashTable::KeepTextHashes(const DataChunk& groups) {
  if (partitioned_append.chunk_state.string_references &&
      string_references.EnterBlock(groups)) {
    absl::c_for_each(groups.data, DictionaryVector::KeepHashes);
  }
}

void GroupedAggregateHashTable::DropStringReferences() {
  partitioned_append.chunk_state.string_references = nullptr;
  string_references.Clear();
}

GroupedAggregateHashTable::~GroupedAggregateHashTable() { Destroy(); }

void GroupedAggregateHashTable::Destroy() {
  if (!layout_ptr->HasDestructor() || !partitioned_data) {
    return;
  }
  const auto row_width = layout_ptr->GetRowWidth();
  const auto rows = FlatVector::GetDataMutable<data_ptr_t>(state.addresses);
  for (auto& cursor : partitioned_append.cursors) {
    const auto row_count = cursor.rows.Uncommitted() / row_width;
    D_ASSERT(row_count <= STANDARD_VECTOR_SIZE);
    for (idx_t i = 0; i < row_count; i++) {
      rows[i] = cursor.rows.committed_end + i * row_width;
    }
    FlatVector::SetSize(state.addresses, count_t(row_count));
    RowOperations::DestroyStates(state.row_state, *layout_ptr, state.addresses);
    cursor = TupleDataCursor();
  }
  for (auto& data_collection : partitioned_data->GetPartitions()) {
    DestroyStates(state.row_state, *data_collection, 0, 0, nullptr);
  }
}

void GroupedAggregateHashTable::DestroyStates(
  RowOperationsState& row_state, TupleDataCollection& data, idx_t chunk_from,
  idx_t row_offset, optional_ptr<const ValidityMask> alive) {
  const auto chunk_count = data.ChunkCount();
  if (chunk_count == 0) {
    return;
  }
  if (chunk_from < chunk_count) {
    try {
      const auto layout_ptr = data.GetLayoutPtr();
      auto& layout = *layout_ptr;
      TupleDataChunkIterator iterator(
        data, TupleDataPinProperties::DESTROY_AFTER_DONE, chunk_from,
        chunk_count, false);
      auto& row_locations = iterator.GetChunkState().row_locations;
      if (!alive || alive->CannotHaveNull()) {
        do {
          RowOperations::DestroyStates(row_state, layout, row_locations);
        } while (iterator.Next());
      } else {
        Vector alive_row_locations(LogicalType::POINTER);
        do {
          const auto count = iterator.GetCurrentChunkCount();
          const auto alive_count = SelectAlive(
            *alive, row_offset, FlatVector::GetData<data_ptr_t>(row_locations),
            count, FlatVector::GetDataMutable<data_ptr_t>(alive_row_locations));
          row_offset += count;
          FlatVector::SetSize(alive_row_locations, alive_count);
          RowOperations::DestroyStates(row_state, layout, alive_row_locations);
        } while (iterator.Next());
      }
    } catch (const OutOfMemoryException&) {
    } catch (const IOException&) {
    }
  }
  data.Reset();
}

idx_t GroupedAggregateHashTable::SelectAlive(const ValidityMask& alive,
                                             idx_t row_offset,
                                             const data_ptr_t locations[],
                                             idx_t count,
                                             data_ptr_t alive_locations[]) {
  const auto alive_data = alive.GetData();
  idx_t alive_count = 0;
  for (idx_t i = 0; i < count; i++) {
    const auto row = row_offset + i;
    alive_locations[alive_count] = locations[i];
    alive_count += (alive_data[row / ValidityMask::BITS_PER_VALUE] >>
                    (row % ValidityMask::BITS_PER_VALUE)) &
                   1;
  }
  return alive_count;
}

void GroupedAggregateHashTable::DestroyStates(PartitionedTupleData& data) {
  if (data.Count() == 0 || !data.GetLayout().HasDestructor()) {
    return;
  }
  ArenaAllocator allocator(Allocator::DefaultAllocator());
  RowOperationsState row_state(allocator);
  for (auto& partition : data.GetPartitions()) {
    if (partition) {
      DestroyStates(row_state, *partition, 0, 0, nullptr);
    }
  }
}

std::shared_ptr<TupleDataLayout> GroupedAggregateHashTable::GetLayoutPtr() {
  return partitioned_data->GetLayoutPtr();
}

const TupleDataLayout& GroupedAggregateHashTable::GetLayout() const {
  return partitioned_data->GetLayout();
}

idx_t GroupedAggregateHashTable::Count() const { return count; }

idx_t GroupedAggregateHashTable::InitialCapacity() {
  return STANDARD_VECTOR_SIZE * 2ULL;
}

idx_t GroupedAggregateHashTable::GetCapacityForCount(idx_t count) {
  count = std::max<idx_t>(InitialCapacity(), count);
  return std::bit_ceil(
    LossyNumericCast<uint64_t>(static_cast<double>(count) * LOAD_FACTOR));
}

idx_t GroupedAggregateHashTable::RoomyThreshold(const idx_t capacity,
                                                const idx_t cached_bytes) {
  static constexpr idx_t SLOTS_PER_ENTRY = 4;
  static constexpr idx_t PARTS_OF_CACHE = 4;
  const auto larger_slots = 2 * capacity * sizeof(ht_entry_t);
  return PARTS_OF_CACHE * larger_slots <= cached_bytes
           ? capacity / SLOTS_PER_ENTRY
           : ResizeThreshold(capacity);
}

idx_t GroupedAggregateHashTable::GetRoomyCapacity(const idx_t count,
                                                  const idx_t cached_bytes) {
  auto capacity = GetCapacityForCount(count);
  while (count > RoomyThreshold(capacity, cached_bytes)) {
    capacity *= 2;
  }
  return capacity;
}

static idx_t MinimumCapacityForCount(idx_t count) {
  return std::bit_ceil(
    LossyNumericCast<uint64_t>(static_cast<double>(count) *
                               GroupedAggregateHashTable::LOAD_FACTOR) +
    1);
}

idx_t GroupedAggregateHashTable::Capacity() const { return capacity; }

idx_t GroupedAggregateHashTable::ResizeThreshold() const {
  return ResizeThreshold(Capacity());
}

idx_t GroupedAggregateHashTable::ResizeThreshold(const idx_t capacity) {
  return LossyNumericCast<idx_t>(static_cast<double>(capacity) / LOAD_FACTOR);
}

idx_t GroupedAggregateHashTable::ApplyBitMask(hash_t hash) const {
  return hash & bitmask;
}

void GroupedAggregateHashTable::Verify() {
#ifdef D_ASSERT_IS_ENABLED
  DUCKDB_DEBUG_VERIFY_GUARD();
  if (skip_lookups) {
    return;
  }
  idx_t total_count = 0;
  for (idx_t i = 0; i < capacity; i++) {
    const auto& entry = entries[i];
    if (!entry.IsOccupied()) {
      continue;
    }
    auto hash = Load<hash_t>(entry.GetPointer() + hash_offset);
    D_ASSERT(entry.GetSalt() == ht_entry_t::ExtractSalt(hash));
    total_count++;
  }
  D_ASSERT(total_count == Count());
#endif
}

void GroupedAggregateHashTable::ClearPointerTable() {
  std::fill_n(entries, capacity, ht_entry_t());
}

void GroupedAggregateHashTable::SetRadixBits(idx_t radix_bits_p) {
  radix_bits = radix_bits_p;
}

idx_t GroupedAggregateHashTable::GetRadixBits() const { return radix_bits; }

idx_t GroupedAggregateHashTable::GetSinkCount() const { return sink_count; }

idx_t GroupedAggregateHashTable::GetMaterializedCount() const {
  return partitioned_data->Count();
}

void GroupedAggregateHashTable::SkipLookups() { skip_lookups = true; }

idx_t GroupedAggregateHashTable::GroupRows(data_ptr_t rows[],
                                           const idx_t max_count) const {
  idx_t found = 0;
  for (idx_t i = 0; i < capacity && found < max_count; i++) {
    rows[found] = entries[i].GetPointerOrNull();
    found += entries[i].IsOccupied();
  }
  return found;
}

void GroupedAggregateHashTable::EnableHLL(bool enable) { enable_hll = enable; }

idx_t GroupedAggregateHashTable::GetHLLUpperBound() const {
  D_ASSERT(enable_hll);
  return LossyNumericCast<idx_t>((1 + HyperLogLog::GetErrorRate()) *
                                 static_cast<double>(hll.Count()));
}

void GroupedAggregateHashTable::Resize(idx_t size) {
  D_ASSERT(std::has_single_bit(size));
  if (Count() != 0 && size < capacity) {
    throw InternalException("Cannot downsize a non-empty hash table!");
  }
  D_ASSERT(Count() == 0 || adopted_rows || Count() == GetMaterializedCount());

  auto old_hash_map = std::move(hash_map);
  const auto old_entries = entries;
  const auto old_capacity = capacity;
  capacity = size;
  hash_map = buffer_manager.GetBufferAllocator().TryAllocateHuge(
    capacity * sizeof(ht_entry_t));
  entries = reinterpret_cast<ht_entry_t*>(hash_map.get());
  ClearPointerTable();
  bitmask = capacity - 1;

  if (Count() != 0 && adopted_rows) {
    ReinsertEntries(old_entries, old_capacity);
  } else if (Count() != 0) {
    partitioned_data->FlushAppendState(partitioned_append);
    ReinsertTuples(*partitioned_data);
  }

  Verify();
}

static void SaltIncrementAndWrap(idx_t& offset, const idx_t& salt,
                                 const idx_t& capacity_mask) {
  // How many of the uppermost bits of the salt to determine the linear probing
  // increment
  static constexpr idx_t INCREMENT_BITS = 5;
  // Extract the bits and make sure it's odd so we cover the entire domain when
  // adding modulo a power of two
  offset += (salt >> (64 - INCREMENT_BITS)) | 1;
  offset &= capacity_mask;
}

IRS_FORCE_INLINE void GroupedAggregateHashTable::InsertRow(
  const data_ptr_t row_location) {
  const auto hash = Load<hash_t>(row_location + hash_offset);
  const auto salt = ht_entry_t::ExtractSalt(hash);

  // Find an empty entry
  auto ht_offset = ApplyBitMask(hash);
  D_ASSERT(ht_offset == hash % capacity);
  while (entries[ht_offset].IsOccupied()) {
    SaltIncrementAndWrap(ht_offset, salt, bitmask);
  }
  auto& entry = entries[ht_offset];
  D_ASSERT(!entry.IsOccupied());
  entry.SetSalt(salt);
  entry.SetPointer(row_location);
  D_ASSERT(entry.IsOccupied());
}

void GroupedAggregateHashTable::ReinsertTuples(PartitionedTupleData& data) {
  for (auto& data_collection : data.GetPartitions()) {
    if (data_collection->Count() == 0) {
      continue;
    }
    TupleDataChunkIterator iterator(
      *data_collection, TupleDataPinProperties::ALREADY_PINNED, false);
    const auto row_locations = iterator.GetRowLocations();
    do {
      for (idx_t i = 0; i < iterator.GetCurrentChunkCount(); i++) {
        InsertRow(row_locations[i]);
      }
    } while (iterator.Next());
  }
}

std::vector<data_ptr_t> GroupedAggregateHashTable::AllRows() {
  std::vector<data_ptr_t> rows;
  rows.reserve(partitioned_data->Count());
  VisitRows([&](const TupleDataCollection&, const Vector& locations,
                const idx_t row_count) {
    const auto* const first = FlatVector::GetData<data_ptr_t>(locations);
    rows.insert(rows.end(), first, first + row_count);
  });
  return rows;
}

void GroupedAggregateHashTable::KeepRows(const data_ptr_t* rows,
                                         const idx_t row_count,
                                         const idx_t new_capacity) {
  Abandon(new_capacity);
  D_ASSERT(row_count <= ResizeThreshold());
  for (idx_t i = 0; i < row_count; i++) {
    InsertRow(rows[i]);
  }
  count = row_count;
  adopted_rows = true;
  Verify();
}

std::span<const data_t> GroupedAggregateHashTable::OldestRows() {
  partitioned_data->FlushAppendState(partitioned_append);
  auto& rows = *partitioned_data->GetPartitions()[0];
  if (rows.Count() == 0) {
    return {};
  }
  TupleDataChunkIterator iterator(rows, TupleDataPinProperties::ALREADY_PINNED,
                                  0, 1, false);
  return {iterator.GetRowLocations()[0],
          iterator.GetCurrentChunkCount() * layout_ptr->GetRowWidth()};
}

void GroupedAggregateHashTable::AppendRows(TupleDataChunkState& input,
                                           data_ptr_t* rows,
                                           const idx_t row_count) {
  auto& layout = *layout_ptr;
  const auto sources =
    FlatVector::GetDataMutable<data_ptr_t>(input.row_locations);
  for (idx_t offset = 0; offset < row_count; offset += STANDARD_VECTOR_SIZE) {
    const auto chunk_count =
      std::min<idx_t>(STANDARD_VECTOR_SIZE, row_count - offset);
    memcpy(sources, rows + offset, chunk_count * sizeof(data_ptr_t));
    FlatVector::SetSize(input.row_locations, chunk_count);
    if (!layout.AllConstant()) {
      partitioned_data->GetPartitions()[0]->FindHeapPointers(input,
                                                             chunk_count);
    }
    partitioned_data->AppendRows(partitioned_append, input, chunk_count);
    memcpy(rows + offset,
           FlatVector::GetData<data_ptr_t>(
             partitioned_append.chunk_state.row_locations),
           chunk_count * sizeof(data_ptr_t));
    if (layout.HasDestructor()) {
      RowOperations::InitializeStates(layout, input.row_locations,
                                      *FlatVector::IncrementalSelectionVector(),
                                      chunk_count);
    }
  }
}

void GroupedAggregateHashTable::CompactRows(TupleDataChunkState& input,
                                            data_ptr_t* rows,
                                            const idx_t row_count,
                                            const idx_t new_capacity) {
  partitioned_data->FlushAppendState(partitioned_append);
  auto old_data = std::move(partitioned_data);
  absl::Cleanup destroy = [&] { DestroyStates(*old_data); };
  InitializePartitionedData();
  AppendRows(input, rows, row_count);
  KeepRows(rows, row_count, new_capacity);
}

void GroupedAggregateHashTable::CopyRows(data_ptr_t* rows,
                                         const idx_t row_count) {
  auto group_types = layout_ptr->GetTypes();
  group_types.pop_back();
  DataChunk groups;
  groups.Initialize(Allocator::DefaultAllocator(), group_types);
  AggregateHTLookupState lookup_state;
  Vector sources(LogicalType::POINTER);
  Vector targets(LogicalType::POINTER);
  const auto source_data = FlatVector::GetDataMutable<data_ptr_t>(sources);
  for (idx_t offset = 0; offset < row_count; offset += STANDARD_VECTOR_SIZE) {
    const auto chunk_count =
      std::min<idx_t>(STANDARD_VECTOR_SIZE, row_count - offset);
    memcpy(source_data, rows + offset, chunk_count * sizeof(data_ptr_t));
    FlatVector::SetSize(sources, chunk_count);
    GatherGroups(lookup_state, sources,
                 *FlatVector::IncrementalSelectionVector(), chunk_count,
                 groups);
    FindOrCreateGroups(groups, targets);
    FlatVector::SetSize(targets, chunk_count);
    RowOperations::CombineStates(state.row_state, *layout_ptr, sources, targets,
                                 AggregateCombineType::PRESERVE_INPUT);
    memcpy(rows + offset, FlatVector::GetData<data_ptr_t>(targets),
           chunk_count * sizeof(data_ptr_t));
  }
}

void GroupedAggregateHashTable::ReinsertEntries(const ht_entry_t* old_entries,
                                                idx_t old_capacity) {
  for (idx_t i = 0; i < old_capacity; i++) {
    if (old_entries[i].IsOccupied()) {
      InsertRow(old_entries[i].GetPointer());
    }
  }
}

idx_t GroupedAggregateHashTable::AddChunk(DataChunk& groups, DataChunk& payload,
                                          AggregateType filter) {
  std::vector<idx_t> aggregate_filter;

  auto& aggregates = layout_ptr->GetAggregates();
  for (idx_t i = 0; i < aggregates.size(); i++) {
    auto& aggregate = aggregates[i];
    if (aggregate.aggr_type == filter) {
      aggregate_filter.push_back(i);
    }
  }
  return AddChunk(groups, payload, aggregate_filter);
}

idx_t GroupedAggregateHashTable::AddChunk(
  DataChunk& groups, DataChunk& payload, AggregateType filter,
  const before_update_callback_t& before_update) {
  std::vector<idx_t> aggregate_filter;
  auto& aggregates = layout_ptr->GetAggregates();
  for (idx_t i = 0; i < aggregates.size(); i++) {
    if (aggregates[i].aggr_type == filter) {
      aggregate_filter.push_back(i);
    }
  }
  if (groups.size() == 0) {
    return 0;
  }

  sink_count += groups.size();
  groups.Hash(state.hashes);
  const auto new_group_count =
    FindOrCreateGroups(groups, state.hashes, state.addresses, state.new_groups);
  before_update(state.addresses, state.new_groups, new_group_count);
  VectorOperations::AddInPlace(
    state.addresses, NumericCast<int64_t>(layout_ptr->GetAggrOffset()));
  UpdateAggregates(payload, aggregate_filter, groups.size());
  return new_group_count;
}

idx_t GroupedAggregateHashTable::AddChunkAndGetNewGroups(
  DataChunk& groups, DataChunk& payload, AggregateType filter,
  Vector& new_group_addresses, SelectionVector& new_groups_out) {
  std::vector<idx_t> aggregate_filter;
  auto& aggregates = layout_ptr->GetAggregates();
  for (idx_t i = 0; i < aggregates.size(); i++) {
    if (aggregates[i].aggr_type == filter) {
      aggregate_filter.push_back(i);
    }
  }
  if (groups.size() == 0) {
    return 0;
  }

  sink_count += groups.size();
  groups.Hash(state.hashes);
  const auto new_group_count =
    FindOrCreateGroups(groups, state.hashes, state.addresses, state.new_groups);
  auto source_addresses = FlatVector::GetData<data_ptr_t>(state.addresses);
  auto target_addresses =
    FlatVector::GetDataMutable<data_ptr_t>(new_group_addresses);
  for (idx_t new_group_idx = 0; new_group_idx < new_group_count;
       new_group_idx++) {
    const auto input_idx = state.new_groups.get_index_unsafe(new_group_idx);
    new_groups_out.set_index(new_group_idx, input_idx);
    target_addresses[new_group_idx] = source_addresses[input_idx];
  }
  FlatVector::SetSize(new_group_addresses, new_group_count);

  VectorOperations::AddInPlace(
    state.addresses, NumericCast<int64_t>(layout_ptr->GetAggrOffset()));
  UpdateAggregates(payload, aggregate_filter, groups.size());
  return new_group_count;
}

GroupedAggregateHashTable::AggregateDictionaryState::AggregateDictionaryState()
  : hashes(LogicalType::HASH),
    new_dictionary_pointers(LogicalType::POINTER),
    unique_entries(STANDARD_VECTOR_SIZE) {}

template<typename SLICE>
optional_idx GroupedAggregateHashTable::AddDictionaryGroups(
  DataChunk& groups, DataChunk& payload, const std::vector<idx_t>& filter,
  idx_t dict_size, const std::string& dictionary_id,
  const SelectionVector& offsets, const SLICE& slice) {
  static constexpr idx_t DICTIONARY_THRESHOLD = 2;
  if (dictionary_id.empty()) {
    // dictionary has no id, we can't cache across vectors
    // only use dictionary compression if there are fewer entries than groups
    if (dict_size * DICTIONARY_THRESHOLD >= groups.size()) {
      // dictionary is too large - use regular aggregation
      return optional_idx();
    }
  } else {
    // dictionary has an id - we can cache across vectors
    // use a much larger limit for dictionary
    if (dict_size >= MAX_DICTIONARY_SIZE_THRESHOLD) {
      // dictionary is too large - use regular aggregation
      return optional_idx();
    }
  }
  auto& dict_state = state.dict_state;
  if (dict_state.dictionary_id.empty() ||
      dict_state.dictionary_id != dictionary_id) {
    // new dictionary - initialize the index state
    if (dict_size > dict_state.capacity) {
      dict_state.dictionary_addresses =
        std::make_unique<Vector>(LogicalType::POINTER, dict_size);
      dict_state.found_entry = std::make_unique<bool[]>(dict_size);
      dict_state.capacity = dict_size;
    }
    memset(dict_state.found_entry.get(), 0, dict_size * sizeof(bool));
    if (dict_size != 0) {
      memset(
        FlatVector::GetDataMutable<uintptr_t>(*dict_state.dictionary_addresses),
        0, dict_size * sizeof(uintptr_t));
    }
    dict_state.dictionary_id = dictionary_id;
    dict_state.resolved_count = 0;
    dict_state.address_high_bits = ~uint64_t(0);
    dict_state.address_high_bits_uniform =
      (sizeof(uintptr_t) ==
       sizeof(uint64_t));  // only relevant on 64-bits systems
  } else if (dict_size > dict_state.capacity) {
    throw InternalException(
      "AggregateHT - using cached dictionary data but dictionary has changed "
      "(dictionary id "
      "%s - dict size %d, current capacity %d)",
      dict_state.dictionary_id, dict_size, dict_state.capacity);
  }

  auto& found_entry = dict_state.found_entry;
  auto& unique_entries = dict_state.unique_entries;
  idx_t unique_count = 0;
  // for each of the dictionary entries - check if we have already done a
  // look-up into the hash table if we have, we can just use the cached group
  // pointers once every dict slot has been seen the walk would produce no new
  // entries - skip it
  auto& aggregates = layout_ptr->GetAggregates();
  const auto set_addresses = [&] {
    const auto cached =
      FlatVector::GetData<uintptr_t>(*dict_state.dictionary_addresses);
    const auto addresses =
      FlatVector::GetDataMutable<uintptr_t>(state.addresses);
    const auto count = groups.size();
    bool resolved = true;
    for (idx_t i = 0; i < count; i++) {
      const auto address = cached[offsets.get_index(i)];
      resolved &= address != 0;
      addresses[i] = address;
    }
    FlatVector::SetSize(state.addresses, count);
    return resolved;
  };
  const bool addressed = dict_state.resolved_count < dict_size &&
                         !aggregates.empty() && groups.size() != 0 &&
                         set_addresses();
  if (dict_state.resolved_count < dict_size && !addressed) {
    for (idx_t i = 0; i < groups.size(); i++) {
      auto dict_idx = offsets.get_index(i);
      unique_entries.set_index(unique_count, dict_idx);
      unique_count += !found_entry[dict_idx];
      found_entry[dict_idx] = true;
    }
    dict_state.resolved_count += unique_count;
  }
  auto& new_dictionary_pointers = dict_state.new_dictionary_pointers;
  idx_t new_group_count = 0;
  if (unique_count > 0) {
    auto& unique_values = dict_state.unique_values;
    if (unique_values.ColumnCount() == 0) {
      unique_values.InitializeEmpty(groups.GetTypes());
    }
    // slice the dictionary
    slice(unique_values, unique_entries, unique_count);
    unique_values.CheckCardinality(unique_count);
    // now we know which entries we are going to add - hash them
    auto& hashes = dict_state.hashes;
    unique_values.Hash(hashes);

    // add the dictionary groups to the hash table
    new_group_count = FindOrCreateGroups(
      unique_values, hashes, new_dictionary_pointers, state.new_groups);
  }
  if (aggregates.empty()) {
    // early-out - no aggregates to update
    return new_group_count;
  }

  // set the addresses that we found for each of the unique groups in the main
  // addresses vector
  auto new_dict_addresses =
    FlatVector::GetData<uintptr_t>(new_dictionary_pointers);
  // for each of the new groups, add them to the global (cached) list of
  // addresses for the dictionary
  auto& dictionary_addresses = *dict_state.dictionary_addresses;
  auto dict_addresses =
    FlatVector::ScatterWriter<uintptr_t>(dictionary_addresses);
  for (idx_t i = 0; i < unique_count; i++) {
    auto dict_idx = unique_entries.get_index(i);
    const uintptr_t addr = new_dict_addresses[i] + layout_ptr->GetAggrOffset();
    static constexpr uint64_t GID_HIGH_MASK =
      ~(ClusteredAggr::MAX_GID_COUNT - 1);
    if (dict_state.address_high_bits_uniform) {  // for clustered aggregation:
                                                 // check high bit uniformity
      const uint64_t high_bits = static_cast<uint64_t>(addr) & GID_HIGH_MASK;
      if (dict_state.address_high_bits == ~uint64_t(0)) {  // uninitialized
        dict_state.address_high_bits = high_bits;
      } else if (high_bits != dict_state.address_high_bits) {
        dict_state.address_high_bits_uniform = false;
      }
    }
    dict_addresses[dict_idx] = addr;
  }
  if (!addressed) {
    set_addresses();
  }

  // finally process the aggregates (ht_offsets are only valid for unique
  // entries, not the full payload)
  UpdateAggregates(payload, filter, groups.size(), false);

  return new_group_count;
}

static bool RarelyRepeatsCachedTexts(const Vector& input) {
  if (input.GetVectorType() != VectorType::DICTIONARY_VECTOR) {
    return false;
  }
  const auto& entry = downCast<DictionaryBuffer>(input.Buffer()).GetEntry();
  const auto texts = entry.cached_texts.lock();
  return texts && input.size() * texts->VectorCount() < 2 * entry.data.size();
}

void GroupedAggregateHashTable::PrefetchTexts(const DataChunk& groups,
                                              const data_ptr_t group_rows[],
                                              const idx_t count) {
  const auto& rows = state.group_compare_vector;
  for (idx_t column = 0; column < groups.ColumnCount(); column++) {
    if (!RarelyRepeatsCachedTexts(groups.data[column])) {
      continue;
    }
    const auto& format =
      partitioned_append.chunk_state.vector_data[column].unified;
    const auto texts = UnifiedVectorFormat::GetData<string_t>(format);
    const auto offset = layout_ptr->GetOffsets()[column];
    for (idx_t i = 0; i < count; i++) {
      const auto row = rows.get_index_unsafe(i);
      __builtin_prefetch(texts + format.sel->get_index(row));
      __builtin_prefetch(group_rows[row] + offset);
    }
    for (idx_t i = 0; i < count; i++) {
      const auto row = rows.get_index_unsafe(i);
      const auto group_text = Load<string_t>(group_rows[row] + offset);
      irs::PrefetchTwoLines(texts[format.sel->get_index(row)].GetData());
      irs::PrefetchTwoLines(group_text.GetData());
    }
  }
}

static void SliceDictionary(Vector& result, Vector& input,
                            const SelectionVector& entries, const idx_t count) {
  auto entry = downCast<DictionaryBuffer>(input.BufferMutable()).GetEntryPtr();
  if (DictionaryVector::HasCachedHashes(input)) {
    result.Dictionary(std::move(entry), entries, count);
    return;
  }
  result.Slice(entry->data, entries, count);
  if (!entry->cached_texts.expired()) {
    downCast<DictionaryBuffer>(result.BufferMutable()).GetEntry().cached_texts =
      entry->cached_texts;
  }
}

optional_idx GroupedAggregateHashTable::TryAddDictionaryGroups(
  DataChunk& groups, DataChunk& payload, const std::vector<idx_t>& filter) {
  // dictionary vector - check if this is a duplicate eliminated dictionary from
  // the storage
  const auto& dict_col = groups.data[0];
  auto opt_dict_size = DictionaryVector::DictionarySize(dict_col);
  if (!opt_dict_size.IsValid()) {
    // dict size not known - this is not a dictionary that comes from the
    // storage
    return optional_idx();
  }
  return AddDictionaryGroups(
    groups, payload, filter, opt_dict_size.GetIndex(),
    DictionaryVector::DictionaryId(dict_col),
    DictionaryVector::SelVector(dict_col),
    [&](DataChunk& unique_values, const SelectionVector& unique_entries,
        idx_t unique_count) {
      SliceDictionary(unique_values.data[0], groups.data[0], unique_entries,
                      unique_count);
    });
}

optional_idx GroupedAggregateHashTable::TryAddDictionaryCombinationGroups(
  DataChunk& groups, DataChunk& payload, const std::vector<idx_t>& filter) {
  static constexpr idx_t MAX_DICTIONARY_COLUMNS = 8;
  const auto column_count = groups.ColumnCount();
  if (column_count > MAX_DICTIONARY_COLUMNS) {
    return optional_idx();
  }
  std::array<idx_t, MAX_DICTIONARY_COLUMNS + 1> strides;
  auto& dict_state = state.dict_state;
  auto& combined_id = dict_state.combined_id;
  combined_id.clear();
  idx_t dict_size = 1;
  for (idx_t col_idx = 0; col_idx < column_count; col_idx++) {
    const auto& dict_col = groups.data[col_idx];
    if (dict_col.GetVectorType() != VectorType::DICTIONARY_VECTOR) {
      return optional_idx();
    }
    auto opt_dict_size = DictionaryVector::DictionarySize(dict_col);
    const auto& id = DictionaryVector::DictionaryId(dict_col);
    if (!opt_dict_size.IsValid() || id.empty() ||
        dict_size > MAX_DICTIONARY_SIZE_THRESHOLD / opt_dict_size.GetIndex()) {
      return optional_idx();
    }
    strides[col_idx] = dict_size;
    dict_size *= opt_dict_size.GetIndex();
    absl::StrAppend(&combined_id, id, "\x1f");
  }
  strides[column_count] = dict_size;
  auto& combined_entries = dict_state.combined_entries;
  if (!combined_entries.IsSet()) {
    combined_entries.Initialize(STANDARD_VECTOR_SIZE);
  }
  const auto count = groups.size();
  const auto combined = combined_entries.data();
  const auto& first = DictionaryVector::SelVector(groups.data[0]);
  for (idx_t i = 0; i < count; i++) {
    combined[i] = UnsafeNumericCast<sel_t>(first.get_index(i));
  }
  for (idx_t col_idx = 1; col_idx < column_count; col_idx++) {
    const auto& offsets = DictionaryVector::SelVector(groups.data[col_idx]);
    const auto stride = strides[col_idx];
    for (idx_t i = 0; i < count; i++) {
      combined[i] += UnsafeNumericCast<sel_t>(offsets.get_index(i) * stride);
    }
  }
  return AddDictionaryGroups(
    groups, payload, filter, dict_size, combined_id, combined_entries,
    [&](DataChunk& unique_values, const SelectionVector& unique_entries,
        idx_t unique_count) {
      for (idx_t col_idx = 0; col_idx < column_count; col_idx++) {
        SelectionVector column_entries(unique_count);
        for (idx_t i = 0; i < unique_count; i++) {
          column_entries.set_index(i, unique_entries.get_index(i) %
                                        strides[col_idx + 1] /
                                        strides[col_idx]);
        }
        SliceDictionary(unique_values.data[col_idx], groups.data[col_idx],
                        column_entries, unique_count);
      }
    });
}

optional_idx GroupedAggregateHashTable::TryAddConstantGroups(
  DataChunk& groups, DataChunk& payload, const std::vector<idx_t>& filter) {
#ifndef DEBUG
  if (groups.size() <= 1) {
    // this only has a point if we have multiple groups
    return optional_idx();
  }
#endif
  // Capture row_count before Reference+SetChildCardinality, which share the
  // buffer and would corrupt groups.size()
  const idx_t row_count = groups.size();
  auto& dict_state = state.dict_state;
  auto& unique_values = dict_state.unique_values;
  if (unique_values.ColumnCount() == 0) {
    unique_values.InitializeEmpty(groups.GetTypes());
  }
  // slice the dictionary
  unique_values.Reference(groups);
  unique_values.SetChildCardinality(1);
  unique_values.Flatten();
  // Restore the groups chunk's buffer v_size which was corrupted to 1 by
  // SetChildCardinality(1) above. unique_values.Flatten() created new
  // independent buffers, so restoring groups is safe.
  groups.SetChildCardinality(row_count);

  auto& hashes = dict_state.hashes;
  unique_values.Hash(hashes);

  // add the single constant group to the hash table
  auto& new_dictionary_pointers = dict_state.new_dictionary_pointers;
  auto new_group_count = FindOrCreateGroups(
    unique_values, hashes, new_dictionary_pointers, state.new_groups);

  auto& aggregates = layout_ptr->GetAggregates();
  if (aggregates.empty()) {
    // early-out - no aggregates to update
    return new_group_count;
  }

  // process the aggregates
  // FIXME: This should just be a CONSTANT_VECTOR but subsequent operations
  // assume FLAT_VECTOR
  auto new_dict_addresses =
    FlatVector::GetData<uintptr_t>(new_dictionary_pointers);
  auto result_addresses =
    FlatVector::Writer<uintptr_t>(state.addresses, row_count);
  uintptr_t aggregate_address =
    new_dict_addresses[0] + layout_ptr->GetAggrOffset();
  static constexpr uint64_t GID_HIGH_MASK = ~(ClusteredAggr::MAX_GID_COUNT - 1);
  dict_state.address_high_bits_uniform =
    (sizeof(uintptr_t) == sizeof(uint64_t));
  dict_state.address_high_bits =
    static_cast<uint64_t>(aggregate_address) & GID_HIGH_MASK;
  for (idx_t i = 0; i < row_count; i++) {
    result_addresses.WriteValue(aggregate_address);
  }
  FlatVector::SetSize(state.addresses, row_count);
  state.addresses.SetVectorType(VectorType::CONSTANT_VECTOR);
  // ht_offsets are only valid for the single constant group, not the full
  // payload
  UpdateAggregates(payload, filter, row_count, false);
  state.addresses.SetVectorType(VectorType::FLAT_VECTOR);

  return new_group_count;
}

bool GroupedAggregateHashTable::MayBeCompressed(const DataChunk& groups) {
  return groups.AllConstant() ||
         absl::c_all_of(groups.data, [](const Vector& column) {
           return column.GetVectorType() == VectorType::DICTIONARY_VECTOR &&
                  DictionaryVector::DictionarySize(column).IsValid();
         });
}

optional_idx GroupedAggregateHashTable::TryAddCompressedGroups(
  DataChunk& groups, DataChunk& payload, const std::vector<idx_t>& filter) {
  // all groups must be compressed
  if (groups.AllConstant()) {
    return TryAddConstantGroups(groups, payload, filter);
  }
  if (groups.ColumnCount() == 1 &&
      groups.data[0].GetVectorType() == VectorType::DICTIONARY_VECTOR &&
      groups.data[0].GetType().InternalType() != PhysicalType::STRUCT) {
    return TryAddDictionaryGroups(groups, payload, filter);
  }
  if (groups.ColumnCount() > 1 &&
      groups.data[0].GetVectorType() == VectorType::DICTIONARY_VECTOR) {
    return TryAddDictionaryCombinationGroups(groups, payload, filter);
  }
  return optional_idx();
}

template<typename T>
static validity_t AdjacentDifferences(const T* data) {
  static constexpr idx_t BITS = ValidityMask::BITS_PER_VALUE;
  if constexpr (std::is_integral_v<T>) {
    using V =
      irs::simd::Vec<std::conditional_t<std::is_same_v<T, bool>, uint8_t, T>,
                     32 / sizeof(T)>;
    validity_t equal = 0;
    for (idx_t lane = 0; lane < BITS; lane += irs::simd::kLanes<V>) {
      const auto next = irs::simd::Load<V>(data + lane + 1);
      const auto current = irs::simd::Load<V>(data + lane);
      equal |= validity_t(irs::simd::MoveMask(next == current)) << lane;
    }
    return ~equal;
  } else {
    validity_t differs = 0;
    for (idx_t pair = 0; pair < BITS; pair++) {
      differs |= validity_t(!Equals::Operation(data[pair + 1], data[pair]))
                 << pair;
    }
    return differs;
  }
}

template<typename T>
static void MarkRunStarts(const T* data, idx_t count, validity_t starts[]) {
  static constexpr idx_t BITS = ValidityMask::BITS_PER_VALUE;
  const auto pairs = count - 1;
  validity_t carry = 0;
  idx_t word = 0;
  for (; word < pairs / BITS; word++) {
    const auto differs = AdjacentDifferences(data + word * BITS);
    starts[word] |= differs << 1 | carry;
    carry = differs >> (BITS - 1);
  }
  validity_t differs = 0;
  for (idx_t pair = word * BITS; pair < pairs; pair++) {
    differs |= validity_t(!Equals::Operation(data[pair + 1], data[pair]))
               << (pair - word * BITS);
  }
  starts[word] |= differs << 1 | carry;
}

template<typename T>
static void MarkRunStarts(const UnifiedVectorFormat& format, idx_t count,
                          validity_t starts[]) {
  static constexpr idx_t BITS = ValidityMask::BITS_PER_VALUE;
  const auto data = UnifiedVectorFormat::GetData<T>(format);
  if (!format.sel->IsSet() && format.validity.CannotHaveNull()) {
    MarkRunStarts(data, count, starts);
    return;
  }
  auto previous = format.sel->get_index(0);
  auto previous_valid = format.validity.RowIsValid(previous);
  for (idx_t begin = 0; begin < count; begin += BITS) {
    const auto end = std::min(begin + BITS, count);
    validity_t bits = 0;
    for (idx_t row = std::max<idx_t>(begin, 1); row < end; row++) {
      const auto current = format.sel->get_index(row);
      const auto current_valid = format.validity.RowIsValid(current);
      const auto differs =
        current_valid != previous_valid ||
        (current_valid && !Equals::Operation(data[current], data[previous]));
      bits |= validity_t(differs) << (row - begin);
      previous = current;
      previous_valid = current_valid;
    }
    starts[begin / BITS] |= bits;
  }
}

using RunKeyAxis = FixedKeyTypeAxis<PhysicalType::VARCHAR>;
static constexpr idx_t ROWS_PER_REPEAT = 8;
static constexpr idx_t MAX_RUN_SKIP = 64;

static bool CanMarkRunStarts(const Vector& vector) {
  if (vector.GetVectorType() == VectorType::DICTIONARY_VECTOR) {
    return DictionaryVector::SelVector(vector).IsSet();
  }
  return RunKeyAxis::Contains(vector.GetType().InternalType());
}

static void MarkRunStarts(Vector& vector, idx_t count, validity_t starts[]) {
  UnifiedVectorFormat format;
  vector.ToUnifiedFormat(format);
  if (vector.GetVectorType() == VectorType::DICTIONARY_VECTOR) {
    MarkRunStarts(format.sel->data(), count, starts);
    return;
  }
  irs::Resolve<RunKeyAxis>(vector.GetType().InternalType(),
                           [&]<typename T> IRS_FORCE_INLINE {
                             MarkRunStarts<T>(format, count, starts);
                           });
}

static idx_t SelectRunStarts(DataChunk& groups, validity_t starts[],
                             SelectionVector& run_starts) {
  static constexpr idx_t BITS = ValidityMask::BITS_PER_VALUE;
  const auto count = groups.size();
  if (count < 2 || !absl::c_all_of(groups.data, CanMarkRunStarts)) {
    return count;
  }
  const auto max_runs = count - count / ROWS_PER_REPEAT;
  const auto words = ValidityMask::EntryCount(count);
  std::fill_n(starts, words, validity_t(0));
  starts[0] = 1;
  idx_t runs = 0;
  for (auto& column : groups.data) {
    MarkRunStarts(column, count, starts);
    runs = 0;
    for (idx_t word = 0; word < words; word++) {
      runs += UnsafeNumericCast<idx_t>(std::popcount(starts[word]));
    }
    if (runs > max_runs) {
      return count;
    }
  }
  const auto out = run_starts.data();
  idx_t run = 0;
  for (idx_t word = 0; word < words; word++) {
    for (auto bits = starts[word]; bits != 0; bits &= bits - 1) {
      out[run++] = UnsafeNumericCast<sel_t>(
        word * BITS + UnsafeNumericCast<idx_t>(std::countr_zero(bits)));
    }
  }
  out[runs] = UnsafeNumericCast<sel_t>(count);
  return runs;
}

static void SelectRowRuns(const sel_t run_starts[], idx_t runs,
                          sel_t row_runs[]) {
  for (idx_t run = 0; run < runs; run++) {
    absl::c_fill(
      std::span(row_runs + run_starts[run], row_runs + run_starts[run + 1]),
      UnsafeNumericCast<sel_t>(run));
  }
}

template<typename T>
void ExpandRuns(Vector& vector, const sel_t* row_runs, idx_t count) {
  auto data = FlatVector::GetDataMutable<T>(vector);
  for (idx_t row = count; row-- > 0;) {
    data[row] = data[row_runs[row]];
  }
  FlatVector::SetSize(vector, count_t(count));
}

idx_t GroupRuns::Select(DataChunk& chunk) {
  if (skip != 0) {
    skip--;
    return chunk.size();
  }
  const auto runs = SelectRunStarts(chunk, bits, starts);
  if (runs != chunk.size()) {
    backoff = 1;
    return runs;
  }
  skip = backoff;
  backoff = std::min(backoff * 2, MAX_RUN_SKIP);
  return runs;
}

void GroupRuns::Hash(DataChunk& chunk, Vector& hashes) {
  count = Select(chunk);
  if (count == chunk.size()) {
    chunk.Hash(hashes);
    return;
  }
  if (groups.ColumnCount() == 0) {
    groups.InitializeEmpty(chunk.GetTypes());
  }
  groups.Slice(chunk, starts, count);
  groups.Hash(hashes);
}

idx_t GroupedAggregateHashTable::AddChunk(DataChunk& groups, DataChunk& payload,
                                          const std::vector<idx_t>& filter) {
  // check if we can use an optimized path that utilizes compressed vectors
  auto result = TryAddCompressedGroups(groups, payload, filter);
  if (result.IsValid()) {
    sink_count += groups.size();
    return result.GetIndex();
  }
  state.runs.Hash(groups, state.hashes);
  return AddChunk(groups, state.runs, state.hashes, payload, filter);
}

idx_t GroupedAggregateHashTable::AddChunk(DataChunk& groups, GroupRuns& runs,
                                          Vector& run_hashes,
                                          DataChunk& payload,
                                          const std::vector<idx_t>& filter) {
  if (runs.count == groups.size()) {
    return AddChunk(groups, run_hashes, payload, filter);
  }
  sink_count += groups.size();
  const auto new_group_count = FindOrCreateGroups(
    runs.groups, run_hashes, state.addresses, state.new_groups);
  auto& aggregates = layout_ptr->GetAggregates();
  if (aggregates.empty()) {
    return new_group_count;
  }
  if (clustered_state.all_clustered) {
    ClusteredAggr clustered;
    clustered_state.BuildRuns(clustered, runs.starts.data(), runs.count,
                              FlatVector::GetData<data_ptr_t>(state.addresses),
                              layout_ptr->GetAggrOffset());
    RowOperations::UpdateStatesClustered(state.row_state, aggregates,
                                         &filter_set, &filter, state.addresses,
                                         payload, clustered, true);
    Verify();
    return new_group_count;
  }
  SelectRowRuns(runs.starts.data(), runs.count, state.row_runs);
  ExpandRuns<data_ptr_t>(state.addresses, state.row_runs, groups.size());
  ExpandRuns<uint64_t>(state.ht_offsets, state.row_runs, groups.size());
  VectorOperations::AddInPlace(
    state.addresses, NumericCast<int64_t>(layout_ptr->GetAggrOffset()));
  UpdateAggregates(payload, filter, groups.size());
  return new_group_count;
}

bool GroupedAggregateHashTable::UpdateAggregatesClustered(
  DataChunk& payload, const std::vector<idx_t>& filter, idx_t count,
  bool ht_offsets_valid) {
  if (skip_lookups) {
    return false;
  }
  if (sizeof(uintptr_t) < sizeof(uint64_t)) {
    return false;
  }
  ClusteredAggr clustered;
  if (ht_offsets_valid) {
    if (capacity >= ClusteredAggr::MAX_GID_COUNT) {
      return false;
    }
    if (!clustered_state.TryBuild(
          clustered, FlatVector::GetData<uint64_t>(state.ht_offsets), count)) {
      return false;
    }
    const auto aggr_offset = layout_ptr->GetAggrOffset();
    clustered.InitializeStates([&](uint64_t gid) {
      auto slot = static_cast<idx_t>(gid);
      return entries[slot].GetPointer() + aggr_offset;
    });
  } else {
    // dictionary path: addresses are already resolved pointers -- and gids are
    // not even set then But, we can use the "addresses as gids". ClusteredAggr
    // only triggers on low gid counts (see above) and for speed the
    // TryClustered method exploits that by ignoring high gid bits. When using
    // "addresses as gids" we thus need to know that all high bits are the same
    // (this is very typically the case).
    if (!state.dict_state.address_high_bits_uniform) {
      return false;
    }
    auto addrs = FlatVector::GetData<uint64_t>(state.addresses);
    if (!clustered_state.TryBuild(clustered, addrs, count)) {
      return false;
    }
    clustered.InitializeStates([&](uint64_t gid) {
      return reinterpret_cast<data_ptr_t>(state.dict_state.address_high_bits |
                                          gid);
    });
  }

  const bool skip_addresses = clustered_state.all_clustered;
  auto& aggregates = layout_ptr->GetAggregates();
  RowOperations::UpdateStatesClustered(state.row_state, aggregates, &filter_set,
                                       &filter, state.addresses, payload,
                                       clustered, skip_addresses);
  return true;
}

void GroupedAggregateHashTable::UpdateAggregates(
  DataChunk& payload, const std::vector<idx_t>& filter, idx_t count,
  bool ht_offsets_valid) {
  if (UpdateAggregatesClustered(payload, filter, count, ht_offsets_valid)) {
    Verify();
    return;
  }

  auto& aggregates = layout_ptr->GetAggregates();
  idx_t filter_idx = 0;
  idx_t payload_idx = 0;
  for (idx_t i = 0; i < aggregates.size(); i++) {
    auto& aggr = aggregates[i];
    if (filter_idx >= filter.size() || i < filter[filter_idx]) {
      // Skip all the aggregates that are not in the filter
      payload_idx += aggr.child_count;
      VectorOperations::AddInPlace(state.addresses,
                                   NumericCast<int64_t>(aggr.payload_size));
      continue;
    }
    D_ASSERT(i == filter[filter_idx]);

    if (aggr.aggr_type != AggregateType::DISTINCT && aggr.filter) {
      RowOperations::UpdateFilteredStates(
        state.row_state, filter_set.GetFilterData(i), aggr, state.addresses,
        payload, payload_idx);
    } else {
      RowOperations::UpdateStates(state.row_state, aggr, state.addresses,
                                  payload, payload_idx);
    }

    // Move to the next aggregate
    payload_idx += aggr.child_count;
    VectorOperations::AddInPlace(state.addresses,
                                 NumericCast<int64_t>(aggr.payload_size));
    filter_idx++;
  }

  Verify();
}

idx_t GroupedAggregateHashTable::AddChunk(DataChunk& groups,
                                          Vector& group_hashes,
                                          DataChunk& payload,
                                          const std::vector<idx_t>& filter) {
  if (groups.size() == 0) {
    return 0;
  }
  sink_count += groups.size();

#ifdef DEBUG
  D_ASSERT(groups.ColumnCount() + 1 == layout_ptr->ColumnCount());
  for (idx_t i = 0; i < groups.ColumnCount(); i++) {
    D_ASSERT(groups.data[i].GetType() == layout_ptr->GetTypes()[i]);
  }
#endif

  const auto new_group_count =
    FindOrCreateGroups(groups, group_hashes, state.addresses, state.new_groups);
  VectorOperations::AddInPlace(
    state.addresses, NumericCast<int64_t>(layout_ptr->GetAggrOffset()));

  UpdateAggregates(payload, filter, groups.size());

  return new_group_count;
}

void GroupedAggregateHashTable::FetchAggregates(DataChunk& groups,
                                                DataChunk& result) {
#ifdef DEBUG
  groups.Verify();
  D_ASSERT(groups.ColumnCount() + 1 == layout_ptr->ColumnCount());
  for (idx_t i = 0; i < result.ColumnCount(); i++) {
    D_ASSERT(result.data[i].GetType() == payload_types[i]);
  }
#endif

  result.SetChildCardinality(groups.size());
  if (groups.size() == 0) {
    return;
  }

  // find the groups associated with the addresses
  // FIXME: this should not use the FindOrCreateGroups, creating them is
  // unnecessary
  FindOrCreateGroups(groups, state.addresses);
  // now fetch the aggregates
  RowOperations::FinalizeStates(state.row_state, *layout_ptr, state.addresses,
                                result, 0);
}

template<bool HAS_SEL, bool CREATE_MISSING>
static void GroupedAggregateHashTableInnerLoop(
  ht_entry_t* const entries, const idx_t capacity, const hash_t bitmask,
  const hash_t* const hash_salts, uint64_t* const ht_offsets,
  const SelectionVector* const sel_vector, const idx_t remaining_entries,
  SelectionVector& empty_vector, SelectionVector& compare_vector,
  idx_t& empty_count, idx_t& compare_count) {
  // For each remaining entry, figure out whether or not it belongs to a full or
  // empty group
  for (idx_t i = 0; i < remaining_entries; i++) {
    const auto index = HAS_SEL ? sel_vector->get_index_unsafe(i) : i;
    const auto salt = hash_salts[index];
    auto& ht_offset = ht_offsets[index];

    idx_t inner_iteration_count;
    for (inner_iteration_count = 0; inner_iteration_count < capacity;
         inner_iteration_count++) {
      auto& entry = entries[ht_offset];
      if (!entry.IsOccupied()) {
        if (CREATE_MISSING) {
          entry.SetSalt(salt);
        }
        empty_vector.set_index(empty_count++, index);
        break;
      }

      if (entry.GetSalt() == salt)
        [[likely]] {  // Matching salt: compare groups
        compare_vector.set_index(compare_count++, index);
        break;
      }

      // Linear probing
      SaltIncrementAndWrap(ht_offset, salt, bitmask);
    }
    if (inner_iteration_count == capacity) [[unlikely]] {
      throw InternalException(
        "Maximum inner iteration count reached in GroupedAggregateHashTable");
    }
  }
}

idx_t GroupedAggregateHashTable::FindOrCreateGroupsInternal(
  DataChunk& groups, Vector& group_hashes_v, Vector& addresses_v,
  SelectionVector& new_groups_out, const data_ptr_t* adopt_rows) {
  D_ASSERT(state.initialized && state.owner.get() == this);
  D_ASSERT(groups.ColumnCount() + 1 == layout_ptr->ColumnCount());
  D_ASSERT(group_hashes_v.GetType() == LogicalType::HASH);
  D_ASSERT(state.ht_offsets.GetVectorType() == VectorType::FLAT_VECTOR);
  D_ASSERT(state.ht_offsets.GetType() == LogicalType::UBIGINT);
  D_ASSERT(addresses_v.GetType() == LogicalType::POINTER);
  D_ASSERT(state.hash_salts.GetType() == LogicalType::HASH);

  // Need to fit the entire vector, and resize at threshold
  const auto chunk_size = groups.size();
  lookup_count += chunk_size;
  if (Count() + chunk_size > capacity ||
      Count() + chunk_size > ResizeThreshold()) {
    Verify();
    Resize(
      std::max(capacity * 2, MinimumCapacityForCount(Count() + chunk_size)));
  }
  D_ASSERT(
    capacity - Count() >=
    chunk_size);  // we need to be able to fit at least one vector of data

  // we start out with all entries [0, 1, 2, ..., chunk_size]
  const SelectionVector* sel_vector = FlatVector::IncrementalSelectionVector();

  // Make a chunk that references the groups and the hashes and convert to
  // unified format
  if (state.group_chunk.ColumnCount() == 0) {
    state.group_chunk.InitializeEmpty(layout_ptr->GetTypes());
  }
  D_ASSERT(state.group_chunk.ColumnCount() == layout_ptr->GetTypes().size());
  for (idx_t grp_idx = 0; grp_idx < groups.ColumnCount(); grp_idx++) {
    state.group_chunk.data[grp_idx].Reference(groups.data[grp_idx]);
  }
  state.group_chunk.data[groups.ColumnCount()].Reference(group_hashes_v);

  // convert all vectors to unified format
  auto& chunk_state = partitioned_append.chunk_state;
  TupleDataCollection::ToUnifiedFormat(chunk_state, state.group_chunk);

  const auto hashes = group_hashes_v.Values<hash_t>();

  addresses_v.Flatten();
  const auto addresses = FlatVector::GetDataMutable<data_ptr_t>(addresses_v);

  if (skip_lookups) {
    if (enable_hll) {
      hll.Update(group_hashes_v);
    }
    // Just appending now
    const auto own_row_locations = Vector::Ref(chunk_state.row_locations);
    chunk_state.row_locations.Reference(addresses_v);
    absl::Cleanup restore = [&] {
      chunk_state.row_locations.Reference(own_row_locations);
    };
    AppendGroups(*FlatVector::IncrementalSelectionVector(), chunk_size);
    if (keeps_new_rows) {
      new_rows.insert(new_rows.end(), addresses, addresses + chunk_size);
    }
    count += chunk_size;
    FlatVector::SetSize(addresses_v, chunk_size);
    return chunk_size;
  }

  // Compute the entry in the table based on the hash using a modulo,
  // and precompute the hash salts for faster comparison below
  const auto ht_offsets =
    FlatVector::GetDataMutable<uint64_t>(state.ht_offsets);
  const auto hash_salts = FlatVector::GetDataMutable<hash_t>(state.hash_salts);

  // We also compute the occupied count, which is essentially useless.
  // However, this loop is branchless, while the main lookup loop below is not.
  // So, by doing the lookups here, we better amortize cache misses.
  idx_t occupied_count = 0;
  for (idx_t r = 0; r < chunk_size; r++) {
    const auto& hash = hashes[r].GetValue();
    auto& ht_offset = ht_offsets[r];
    ht_offset = ApplyBitMask(hash);
    occupied_count += entries[ht_offset].IsOccupied();  // Lookup
    D_ASSERT(ht_offset == hash % capacity);
    hash_salts[r] = ht_entry_t::ExtractSalt(hash);
  }

  SelectionVector empty_vector;
  idx_t new_group_count = 0;
  idx_t remaining_entries = chunk_size;
  idx_t iteration_count;
  for (iteration_count = 0; remaining_entries > 0 && iteration_count < capacity;
       iteration_count++) {
    idx_t new_entry_count = 0;
    idx_t need_compare_count = 0;
    idx_t no_match_count = 0;

    // "new_groups_out" contains ALL groups for the chunk, "empty_vector" only
    // the groups for this iteration, so it's just the same selection vector,
    // but offset by the current "new_group_count".
    empty_vector.Initialize(new_groups_out.data() + new_group_count,
                            new_groups_out.Capacity() - new_group_count);
    if (sel_vector->IsSet()) {
      GroupedAggregateHashTableInnerLoop<true, true>(
        entries, capacity, bitmask, hash_salts, ht_offsets, sel_vector,
        remaining_entries, empty_vector, state.group_compare_vector,
        new_entry_count, need_compare_count);
    } else {
      GroupedAggregateHashTableInnerLoop<false, true>(
        entries, capacity, bitmask, hash_salts, ht_offsets, sel_vector,
        remaining_entries, empty_vector, state.group_compare_vector,
        new_entry_count, need_compare_count);
    }
    new_group_count += new_entry_count;

    if (occupied_count > new_entry_count + need_compare_count) [[unlikely]] {
      // We use the useless occupied_count we summed above here so the variable
      // is used, and the compiler cannot optimize away the vectorized lookups
      // above. This should never be triggered.
      throw InternalException(
        "Internal validation failed in GroupedAggregateHashTable");
    }
    occupied_count = 0;  // Have to set to 0 for next iterations

    if (new_entry_count != 0 && adopt_rows) {
      for (idx_t new_entry_idx = 0; new_entry_idx < new_entry_count;
           new_entry_idx++) {
        const auto index = empty_vector.get_index_unsafe(new_entry_idx);
        entries[ht_offsets[index]].SetPointer(adopt_rows[index]);
        addresses[index] = adopt_rows[index];
      }
    } else if (new_entry_count != 0) {
      SDB_IF_FAILURE("group_table_throws") {
        static constexpr idx_t TRIES_PER_FAILURE = 1024;
        if (ht_offsets[empty_vector.get_index_unsafe(0)] % TRIES_PER_FAILURE ==
            0) {
          throw OutOfMemoryException(
            "failed to add groups to a table of %llu slots", capacity);
        }
      }
      // Append everything that belongs to an empty group
      AppendGroups(empty_vector, new_entry_count);

      // Set the entry pointers in the 1st part of the HT now that the data has
      // been appended
      const auto row_locations = FlatVector::GetData<data_ptr_t>(
        partitioned_append.chunk_state.row_locations);
      if (keeps_new_rows) {
        new_rows.insert(new_rows.end(), row_locations,
                        row_locations + new_entry_count);
      }
      for (idx_t new_entry_idx = 0; new_entry_idx < new_entry_count;
           new_entry_idx++) {
        const auto index = empty_vector.get_index_unsafe(new_entry_idx);
        const auto row_location = row_locations[new_entry_idx];
        entries[ht_offsets[index]].SetPointer(row_location);
        addresses[index] = row_location;
      }
    }

    if (need_compare_count != 0) {
      // Get the pointers to the rows that need to be compared
      for (idx_t need_compare_idx = 0; need_compare_idx < need_compare_count;
           need_compare_idx++) {
        const auto index =
          state.group_compare_vector.get_index_unsafe(need_compare_idx);
        const auto& entry = entries[ht_offsets[index]];
        addresses[index] = entry.GetPointer();
      }

      PrefetchTexts(groups, addresses, need_compare_count);

      // Perform group comparisons
      row_matcher.Match(state.group_chunk,
                        partitioned_append.chunk_state.vector_data,
                        state.group_compare_vector, need_compare_count,
                        addresses_v, &state.no_match_vector, no_match_count);
    }

    // Linear probing: each of the entries that do not match move to the next
    // entry in the HT
    for (idx_t i = 0; i < no_match_count; i++) {
      const auto index = state.no_match_vector.get_index_unsafe(i);
      auto& ht_offset = ht_offsets[index];
      const auto salt = hash_salts[index];
      SaltIncrementAndWrap(ht_offset, salt, bitmask);
    }
    sel_vector = &state.no_match_vector;
    remaining_entries = no_match_count;
  }
  if (iteration_count == capacity) {
    throw InternalException(
      "Maximum outer iteration count reached in GroupedAggregateHashTable");
  }

  FlatVector::SetSize(addresses_v, chunk_size);
  if (enable_hll && new_group_count != 0) {
    if (2 * new_group_count > chunk_size) {
      hll.Update(group_hashes_v);
    } else {
      hll.Update(group_hashes_v, new_groups_out, new_group_count);
    }
  }
  count += new_group_count;
  return new_group_count;
}

// this is to support distinct aggregations where we need to record whether we
// have already seen a value for a group
idx_t GroupedAggregateHashTable::FindOrCreateGroups(
  DataChunk& groups, Vector& group_hashes, Vector& addresses_out,
  SelectionVector& new_groups_out) {
  return FindOrCreateGroupsInternal(groups, group_hashes, addresses_out,
                                    new_groups_out);
}

void GroupedAggregateHashTable::FindOrCreateGroups(DataChunk& groups,
                                                   Vector& addresses) {
  // create a dummy new_groups sel vector
  FindOrCreateGroups(groups, addresses, state.new_groups);
}

idx_t GroupedAggregateHashTable::FindOrCreateGroups(
  DataChunk& groups, Vector& addresses_out, SelectionVector& new_groups_out) {
  groups.Hash(state.hashes);
  return FindOrCreateGroups(groups, state.hashes, addresses_out,
                            new_groups_out);
}

void GroupedAggregateHashTable::InitializeLookupState(
  AggregateHTLookupState& lookup_state) const {
  if (lookup_state.initialized) {
    if (lookup_state.owner.get() != this) {
      throw InternalException(
        "Aggregate hash-table lookup state cannot be reused across hash "
        "tables");
    }
    return;
  }
  lookup_state.group_chunk.InitializeEmpty(layout_ptr->GetTypes());
  TupleDataCollection::InitializeChunkState(lookup_state.chunk_state,
                                            layout_ptr->GetTypes());
  lookup_state.row_matcher.Initialize(true, *layout_ptr, predicates);
  for (idx_t group_idx = 0; group_idx + 1 < layout_ptr->ColumnCount();
       group_idx++) {
    lookup_state.gather_functions.push_back(
      TupleDataCollection::GetGatherFunction(
        layout_ptr->GetTypes()[group_idx]));
  }
  lookup_state.owner = this;
  lookup_state.initialized = true;
}

idx_t GroupedAggregateHashTable::LookupGroups(
  DataChunk& groups, AggregateHTLookupState& lookup_state,
  SelectionVector& found_groups_out) const {
  D_ASSERT(groups.ColumnCount() + 1 == layout_ptr->ColumnCount());
  const auto chunk_size = groups.size();
  if (chunk_size == 0) {
    return 0;
  }
  InitializeLookupState(lookup_state);

  groups.Hash(lookup_state.hashes);
  for (idx_t group_idx = 0; group_idx < groups.ColumnCount(); group_idx++) {
    lookup_state.group_chunk.data[group_idx].Reference(groups.data[group_idx]);
  }
  lookup_state.group_chunk.data[groups.ColumnCount()].Reference(
    lookup_state.hashes);
  lookup_state.group_chunk.CheckCardinality(chunk_size);
  TupleDataCollection::ToUnifiedFormat(lookup_state.chunk_state,
                                       lookup_state.group_chunk);

  const auto hashes = lookup_state.hashes.Values<hash_t>();
  const auto ht_offsets =
    FlatVector::GetDataMutable<uint64_t>(lookup_state.ht_offsets);
  const auto hash_salts =
    FlatVector::GetDataMutable<hash_t>(lookup_state.hash_salts);
  FlatVector::SetSize(lookup_state.addresses, chunk_size);
  lookup_state.addresses.Flatten();
  const auto addresses =
    FlatVector::GetDataMutable<data_ptr_t>(lookup_state.addresses);

  for (idx_t row_idx = 0; row_idx < chunk_size; row_idx++) {
    const auto hash = hashes[row_idx].GetValue();
    ht_offsets[row_idx] = ApplyBitMask(hash);
    hash_salts[row_idx] = ht_entry_t::ExtractSalt(hash);
  }

  const SelectionVector* remaining_sel =
    FlatVector::IncrementalSelectionVector();
  idx_t remaining_count = chunk_size;
  idx_t found_count = 0;
  idx_t iteration_count;
  for (iteration_count = 0; remaining_count > 0 && iteration_count < capacity;
       iteration_count++) {
    idx_t missing_count = 0;
    idx_t compare_count = 0;
    if (remaining_sel->IsSet()) {
      GroupedAggregateHashTableInnerLoop<true, false>(
        entries, capacity, bitmask, hash_salts, ht_offsets, remaining_sel,
        remaining_count, lookup_state.missing_vector,
        lookup_state.group_compare_vector, missing_count, compare_count);
    } else {
      GroupedAggregateHashTableInnerLoop<false, false>(
        entries, capacity, bitmask, hash_salts, ht_offsets, remaining_sel,
        remaining_count, lookup_state.missing_vector,
        lookup_state.group_compare_vector, missing_count, compare_count);
    }

    for (idx_t compare_idx = 0; compare_idx < compare_count; compare_idx++) {
      const auto index =
        lookup_state.group_compare_vector.get_index_unsafe(compare_idx);
      addresses[index] = entries[ht_offsets[index]].GetPointer();
    }

    idx_t no_match_count = 0;
    if (compare_count > 0) {
      const auto match_count = lookup_state.row_matcher.Match(
        lookup_state.group_chunk, lookup_state.chunk_state.vector_data,
        lookup_state.group_compare_vector, compare_count,
        lookup_state.addresses, &lookup_state.no_match_vector, no_match_count);
      for (idx_t match_idx = 0; match_idx < match_count; match_idx++) {
        found_groups_out.set_index(
          found_count++,
          lookup_state.group_compare_vector.get_index_unsafe(match_idx));
      }
    }

    for (idx_t no_match_idx = 0; no_match_idx < no_match_count;
         no_match_idx++) {
      const auto index =
        lookup_state.no_match_vector.get_index_unsafe(no_match_idx);
      SaltIncrementAndWrap(ht_offsets[index], hash_salts[index], bitmask);
    }
    remaining_sel = &lookup_state.no_match_vector;
    remaining_count = no_match_count;
  }
  if (iteration_count == capacity && remaining_count > 0) {
    throw InternalException(
      "Maximum outer iteration count reached in GroupedAggregateHashTable "
      "lookup");
  }
  absl::c_sort(std::span{found_groups_out.data(), found_count});
  return found_count;
}

void GroupedAggregateHashTable::GatherGroups(
  AggregateHTLookupState& state, const SelectionVector& found_groups,
  idx_t found_count, DataChunk& result) const {
  D_ASSERT(result.ColumnCount() == layout_ptr->ColumnCount() - 1);
  D_ASSERT(state.gather_functions.size() == result.ColumnCount());
  result.Reset();
  for (idx_t group_idx = 0; group_idx < result.ColumnCount(); group_idx++) {
    state.gather_functions[group_idx].Gather(
      *layout_ptr, state.addresses, group_idx, found_groups, found_count,
      result.data[group_idx], *FlatVector::IncrementalSelectionVector(),
      nullptr);
  }
  result.SetChildCardinality(found_count);
}

void GroupedAggregateHashTable::GatherGroups(AggregateHTLookupState& state,
                                             Vector& addresses,
                                             const SelectionVector& groups,
                                             idx_t group_count,
                                             DataChunk& result) const {
  InitializeLookupState(state);
  D_ASSERT(result.ColumnCount() == layout_ptr->ColumnCount() - 1);
  result.Reset();
  for (idx_t group_idx = 0; group_idx < result.ColumnCount(); group_idx++) {
    state.gather_functions[group_idx].Gather(
      *layout_ptr, addresses, group_idx, groups, group_count,
      result.data[group_idx], *FlatVector::IncrementalSelectionVector(),
      nullptr);
  }
  result.SetChildCardinality(group_count);
}

struct FlushMoveState {
  explicit FlushMoveState(TupleDataCollection& collection_p)
    : collection(collection_p),
      hashes(LogicalType::HASH),
      group_addresses(LogicalType::POINTER),
      new_groups_sel(STANDARD_VECTOR_SIZE) {
    const auto& layout = collection.GetLayout();
    std::vector<column_t> column_ids;
    column_ids.reserve(layout.ColumnCount() - 1);
    for (idx_t col_idx = 0; col_idx < layout.ColumnCount() - 1; col_idx++) {
      column_ids.emplace_back(col_idx);
    }
    collection.InitializeScan(scan_state, column_ids,
                              TupleDataPinProperties::DESTROY_AFTER_DONE);
    collection.InitializeScanChunk(scan_state, groups);
    hash_col_idx = layout.ColumnCount() - 1;
  }

  bool Scan() {
    if (collection.Scan(scan_state, groups)) {
      collection.Gather(scan_state.chunk_state.row_locations,
                        *FlatVector::IncrementalSelectionVector(),
                        groups.size(), hash_col_idx, hashes,
                        *FlatVector::IncrementalSelectionVector(), nullptr);
      return true;
    }

    collection.FinalizePinState(scan_state.pin_state);
    return false;
  }

  TupleDataCollection& collection;
  TupleDataScanState scan_state;
  DataChunk groups;

  idx_t hash_col_idx;
  Vector hashes;

  Vector group_addresses;
  SelectionVector new_groups_sel;
};

void GroupedAggregateHashTable::Combine(GroupedAggregateHashTable& other) {
  auto other_partitioned_data = other.AcquirePartitionedData();
  auto other_data = other_partitioned_data->GetUnpartitioned();
  Combine(*other_data);
  AdoptAllocators(other);
}

void GroupedAggregateHashTable::AdoptAllocators(
  GroupedAggregateHashTable& other) {
  stored_allocators.emplace_back(other.aggregate_allocator);
  for (const auto& stored_allocator : other.stored_allocators) {
    stored_allocators.emplace_back(stored_allocator);
  }
}

void GroupedAggregateHashTable::Combine(
  TupleDataCollection& other_data,
  optional_ptr<std::atomic<idx_t>> combined_chunks) {
  D_ASSERT(other_data.GetLayout().GetAggrWidth() == layout_ptr->GetAggrWidth());
  D_ASSERT(other_data.GetLayout().GetDataWidth() == layout_ptr->GetDataWidth());
  D_ASSERT(other_data.GetLayout().GetRowWidth() == layout_ptr->GetRowWidth());

  if (other_data.Count() == 0) {
    return;
  }

  FlushMoveState fm_state(other_data);

  absl::Cleanup destroy_rest = [&] {
    if (layout_ptr->HasDestructor()) {
      try {
        while (fm_state.Scan()) {
          RowOperations::DestroyStates(
            state.row_state, *layout_ptr,
            fm_state.scan_state.chunk_state.row_locations);
        }
      } catch (const OutOfMemoryException&) {
      } catch (const IOException&) {
      }
    }
    other_data.Reset();
  };
  while (fm_state.Scan()) {
    absl::Cleanup destroy = [&] {
      if (layout_ptr->HasDestructor()) {
        RowOperations::DestroyStates(
          state.row_state, *layout_ptr,
          fm_state.scan_state.chunk_state.row_locations);
      }
    };
    // Check for interrupts with each chunk
    context.InterruptCheck();
    FindOrCreateGroups(fm_state.groups, fm_state.hashes,
                       fm_state.group_addresses, fm_state.new_groups_sel);
    RowOperations::CombineStates(state.row_state, *layout_ptr,
                                 fm_state.scan_state.chunk_state.row_locations,
                                 fm_state.group_addresses);

    if (combined_chunks) {
      combined_chunks->fetch_add(1, std::memory_order_relaxed);
    }
  }
  std::move(destroy_rest).Cancel();

  Verify();
}

std::vector<column_t> GroupedAggregateHashTable::GroupColumns(
  const TupleDataLayout& layout) {
  std::vector<column_t> group_indexes(layout.ColumnCount() - 1);
  for (idx_t i = 0; i < group_indexes.size(); i++) {
    group_indexes[i] = i;
  }
  return group_indexes;
}

GroupedAggregateHashTable::MergeBuffers::MergeBuffers(
  const TupleDataLayout& layout)
  : keys(layout),
    group_columns(GroupColumns(layout)),
    hashes(LogicalType::HASH),
    addresses(LogicalType::POINTER),
    sources(LogicalType::POINTER),
    targets(LogicalType::POINTER),
    new_groups(STANDARD_VECTOR_SIZE),
    selected(STANDARD_VECTOR_SIZE) {
  TupleDataCollection::InitializeChunkState(gather_state, layout.GetTypes(),
                                            group_columns);
}

GroupedAggregateHashTable::MergeBuffers& GroupedAggregateHashTable::Buffers() {
  if (!merge_buffers) {
    merge_buffers = std::make_unique<MergeBuffers>(*layout_ptr);
  }
  return *merge_buffers;
}

GroupedAggregateHashTable::PartitionChunks::PartitionChunks(
  GroupedAggregateHashTable& ht_p, std::unique_ptr<TupleDataCollection>& data_p,
  ValidityMask& alive_p, const bool keep_pinned_p)
  : ht(ht_p), data(data_p), alive(alive_p), keep_pinned(keep_pinned_p) {
  D_ASSERT(data->GetLayout().GetRowWidth() == ht.layout_ptr->GetRowWidth());
  D_ASSERT(ht.Count() == 0 && ht.GetMaterializedCount() == 0);
  alive.Initialize(data->Count());
}

idx_t GroupedAggregateHashTable::PartitionChunks::SliceBits(
  const TupleDataLayout& layout, const idx_t rows, const idx_t table_groups,
  const idx_t max_slice_bits) {
  idx_t bits = 0;
  while (layout.AllConstant() && (rows >> bits) > table_groups &&
         bits < max_slice_bits) {
    bits++;
  }
  return bits;
}

void GroupedAggregateHashTable::PartitionChunks::Slice(
  const idx_t slice_bits, const idx_t radix_bits,
  const optional_ptr<const RowBins> bins) {
  D_ASSERT(!slices && slice_bits != 0 && data->Count() != 0 &&
           ht.layout_ptr->AllConstant());
  const auto combined_chunks = rescans   ? data->ChunkCount()
                               : current ? slice_chunks
                                         : 0;
  rescans = false;
  current = nullptr;
  chunk_count = 0;
  scan_state.Reset();
  const auto hash_column = ht.layout_ptr->ColumnCount() - 1;
  PartitionedTupleData source(ht.buffer_manager, ht.layout_ptr,
                              MemoryTag::HASH_TABLE, 0, hash_column,
                              ht.context);
  auto& unsliced = *(source.GetPartitions()[0] = std::move(data));
  slices = std::make_unique<PartitionedTupleData>(
    ht.buffer_manager, ht.layout_ptr, MemoryTag::HASH_TABLE, slice_bits,
    hash_column, ht.context, radix_bits);
  const auto dropped_rows =
    FlatVector::GetDataMutable<data_ptr_t>(ht.Buffers().sources);
  const auto destroys = ht.layout_ptr->HasDestructor();
  validity_t kept[ValidityMask::STANDARD_ENTRY_COUNT];
  validity_t dropped[ValidityMask::STANDARD_ENTRY_COUNT];
  SelectionVector sel(STANDARD_VECTOR_SIZE);
  idx_t moved_chunks = 0;
  idx_t offset = 0;
  absl::Cleanup destroy = [&] {
    unsliced.RemoveFirstChunks(moved_chunks);
    DestroyStates(ht.state.row_state, unsliced, 0, offset, &alive);
    for (auto& slice : slices->GetPartitions()) {
      DestroyStates(ht.state.row_state, *slice, 0, 0, nullptr);
    }
    slices.reset();
  };
  {
    PartitionedTupleDataAppendState append_state;
    slices->InitializeAppendState(append_state);
    TupleDataChunkIterator iterator(
      unsliced, TupleDataPinProperties::DESTROY_AFTER_DONE, false);
    const auto rows = iterator.GetRowLocations();
    do {
      ht.context.InterruptCheck();
      const auto count = iterator.GetCurrentChunkCount();
      const auto alive_count = moved_chunks < combined_chunks
                                 ? SelectAlive(alive, offset, rows, count, rows)
                                 : count;
      auto kept_count = alive_count;
      idx_t dropped_count = 0;
      if (bins && alive_count != 0) {
        const auto position = moved_chunks < combined_chunks
                                ? optional_idx()
                                : optional_idx(offset);
        bins->Keep(position, rows, alive_count, kept, dropped);
        dropped_count =
          destroys ? SelectRows(dropped, alive_count, rows, sel, dropped_rows)
                   : 0;
        kept_count = SelectRows(kept, alive_count, rows, sel, rows);
      }
      SDB_IF_FAILURE("in_place_combine_slice_copy") {
        if (moved_chunks >= 2) {
          throw OutOfMemoryException("in_place_combine_slice_copy");
        }
      }
      slices->AppendRows(append_state, iterator.GetChunkState(), kept_count);
      ht.DestroySources(dropped_count);
      offset += count;
      moved_chunks++;
    } while (iterator.Next());
    slices->FlushAppendState(append_state);
  }
  unsliced.Reset();
  std::move(destroy).Cancel();

  alive.Initialize(RowCount());
  row_offset = 0;
  slice_offset = 0;
  slice_chunks = 0;
  ClearTable();
  idx_t max_slice_count = 0;
  for (auto& slice : slices->GetPartitions()) {
    max_slice_count = std::max(max_slice_count, slice->Count());
  }
  if (ht.ResizeThreshold() < max_slice_count) {
    ht.Resize(GetCapacityForCount(max_slice_count));
  }
}

GroupedAggregateHashTable::PartitionChunks::~PartitionChunks() {
  if (!slices) {
    return;
  }
  idx_t offset = 0;
  for (auto& slice : slices->GetPartitions()) {
    const auto slice_rows = slice->Count();
    DestroyStates(ht.state.row_state, *slice, 0, offset, &alive);
    offset += slice_rows;
  }
}

void GroupedAggregateHashTable::PartitionChunks::ClearTable() {
  if (ht.Count() != 0) {
    ht.ClearPointerTable();
    ht.count = 0;
  }
}

idx_t GroupedAggregateHashTable::SelectRows(const validity_t mask[],
                                            const idx_t count,
                                            const data_ptr_t rows[],
                                            SelectionVector& sel,
                                            data_ptr_t selected[]) {
  const auto selected_count = sel.SelectMask(mask, count);
  for (idx_t i = 0; i < selected_count; i++) {
    selected[i] = rows[sel.get_index_unsafe(i)];
  }
  return selected_count;
}

void GroupedAggregateHashTable::DestroySources(const idx_t count) {
  if (count == 0) {
    return;
  }
  auto& sources = Buffers().sources;
  FlatVector::SetSize(sources, count);
  RowOperations::DestroyStates(state.row_state, *layout_ptr, sources);
}

void GroupedAggregateHashTable::PartitionChunks::AddUnfinished(RowBins& bins) {
  const auto merge_rows = ht.Buffers().rows;
  for (auto idx = slice_idx; idx < SliceCount(); idx++) {
    auto& slice = SliceAt(idx);
    if (!current || idx != slice_idx) {
      bins.Add(slice, !slices);
      continue;
    }
    TupleDataChunkIterator iterator(
      slice, TupleDataPinProperties::UNPIN_AFTER_DONE, false);
    const auto rows = iterator.GetRowLocations();
    auto offset = slice_offset;
    idx_t chunk_idx = 0;
    do {
      const auto count = iterator.GetCurrentChunkCount();
      if (chunk_idx++ < slice_chunks) {
        bins.Add(optional_idx(), merge_rows,
                 SelectAlive(alive, offset, rows, count, merge_rows));
      } else {
        bins.Add(slices ? optional_idx() : optional_idx(offset), rows, count);
      }
      offset += count;
    } while (iterator.Next());
  }
}

bool GroupedAggregateHashTable::PartitionChunks::Next() {
  idx_t count = 0;
  while (!current || (count = current->NextChunk(scan_state)) == 0) {
    if (current) {
      EndSlice();
    }
    if (!StartSlice()) {
      chunk_count = 0;
      return false;
    }
  }
  ht.context.InterruptCheck();
  chunk_count = count;
  row_offset += count;
  slice_chunks++;
  return true;
}

void GroupedAggregateHashTable::PartitionChunks::NextRound() {
  D_ASSERT(!slices && !current);
  rescans = true;
  slice_idx = 0;
  slice_offset = 0;
  slice_chunks = 0;
  row_offset = 0;
  chunk_count = 0;
}

void GroupedAggregateHashTable::PartitionChunks::EndSlice() {
  group_count += ht.Count();
  if (!keep_pinned) {
    current->Unpin();
  }
  slice_idx++;
  current = nullptr;
}

bool GroupedAggregateHashTable::PartitionChunks::StartSlice() {
  for (; slice_idx < SliceCount(); slice_idx++) {
    auto& slice = SliceAt(slice_idx);
    if (slice.Count() == 0) {
      continue;
    }
    SDB_IF_FAILURE("in_place_combine_third_slice") {
      if (slice_idx >= 2) {
        throw OutOfMemoryException("in_place_combine_third_slice");
      }
    }
    ClearTable();
    ht.adopted_rows = true;
    current = &slice;
    slice_offset = row_offset;
    slice_chunks = 0;
    current->InitializeScan(scan_state, std::vector<column_t>(),
                            TupleDataPinProperties::KEEP_EVERYTHING_PINNED);
    return true;
  }
  return false;
}

void GroupedAggregateHashTable::GatherRows(const TupleDataCollection& source,
                                           Vector& row_locations,
                                           const SelectionVector& sel,
                                           const idx_t count) {
  auto& buffers = Buffers();
  if (buffers.groups.ColumnCount() == 0) {
    source.InitializeChunk(buffers.groups, buffers.group_columns);
  }
  const auto& incremental = *FlatVector::IncrementalSelectionVector();
  buffers.groups.Reset();
  TupleDataCollection::ResetCachedCastVectors(buffers.gather_state,
                                              buffers.group_columns);
  source.Gather(row_locations, sel, count, buffers.group_columns,
                buffers.groups, incremental,
                buffers.gather_state.cached_cast_vectors);
  buffers.groups.SetChildCardinality(count);
  source.Gather(row_locations, sel, count, buffers.group_columns.size(),
                buffers.hashes, incremental, nullptr);
  FlatVector::SetSize(buffers.hashes, count);
}

GroupedAggregateHashTable::RowKeys::RowKeys(const TupleDataLayout& layout) {
  static constexpr idx_t BITS_PER_BYTE = 8;
  const auto& offsets = layout.GetOffsets();
  idx_t begin = 0;
  idx_t end = layout.AllConstant() ? offsets[0] : layout.GetHeapSizeOffset();
  const auto add_words = [&](const idx_t next_begin) {
    for (; begin < end; begin += sizeof(uint64_t)) {
      const auto width = std::min<idx_t>(end - begin, sizeof(uint64_t));
      words.push_back(
        {begin, ~uint64_t(0) >> BITS_PER_BYTE * (sizeof(uint64_t) - width)});
    }
    begin = next_begin;
  };
  for (idx_t i = 0; i + 1 < layout.ColumnCount(); i++) {
    const auto type = layout.GetTypes()[i].InternalType();
    if (TypeIsIntegral(type) || type == PhysicalType::BOOL) {
      if (offsets[i] != end) {
        add_words(offsets[i]);
      }
      end = offsets[i] + GetTypeIdSize(type);
    } else if (type == PhysicalType::VARCHAR) {
      texts.push_back(offsets[i]);
    } else {
      compare_by_bytes = false;
    }
  }
  add_words(end);
}

IRS_FORCE_INLINE bool GroupedAggregateHashTable::RowKeys::AreEqual(
  const const_data_ptr_t row, const const_data_ptr_t other) const {
  uint64_t differing = 0;
  for (const auto& word : words) {
    differing |= (Load<uint64_t>(row + word.offset) ^
                  Load<uint64_t>(other + word.offset)) &
                 word.mask;
  }
  if (differing != 0) {
    return false;
  }
  for (const auto offset : texts) {
    if (Load<string_t>(row + offset) != Load<string_t>(other + offset)) {
      return false;
    }
  }
  return true;
}

void GroupedAggregateHashTable::AdoptRows(
  const std::span<const data_ptr_t> rows, const idx_t row_count) {
  static constexpr idx_t PREFETCHED_ROWS = 16;
  static constexpr idx_t MOST_PREFETCHED_BYTES = 512;
  if (Count() + row_count > ResizeThreshold()) {
    Resize(
      std::max(capacity * 2, MinimumCapacityForCount(Count() + row_count)));
  }
  const auto& keys = merge_buffers->keys;
  const auto prefetched_bytes =
    std::min(layout_ptr->GetRowWidth(), MOST_PREFETCHED_BYTES);
  const auto groups =
    FlatVector::GetDataMutable<data_ptr_t>(merge_buffers->addresses);
  for (idx_t i = 0; i < row_count; i++) {
    if (i + PREFETCHED_ROWS < rows.size()) {
      const auto next = rows[i + PREFETCHED_ROWS];
      for (idx_t offset = 0; offset < prefetched_bytes;
           offset += ABSL_CACHELINE_SIZE) {
        __builtin_prefetch(next + offset, 1);
      }
      __builtin_prefetch(next + prefetched_bytes - 1, 1);
    }
    const auto row = rows[i];
    const auto hash = Load<hash_t>(row + hash_offset);
    const auto salt = ht_entry_t::ExtractSalt(hash);
    for (auto ht_offset = ApplyBitMask(hash);;
         SaltIncrementAndWrap(ht_offset, salt, bitmask)) {
      auto& entry = entries[ht_offset];
      if (!entry.IsOccupied()) {
        entry.SetSalt(salt);
        entry.SetPointer(row);
        groups[i] = row;
        count++;
        break;
      }
      const auto group = entry.GetPointer();
      if (entry.GetSalt() == salt &&
          Load<hash_t>(group + hash_offset) == hash &&
          keys.AreEqual(row, group)) {
        groups[i] = group;
        break;
      }
    }
  }
}

idx_t GroupedAggregateHashTable::MergeChunk(const TupleDataCollection& source,
                                            const std::span<data_ptr_t> added,
                                            const idx_t count,
                                            data_ptr_t* const kept_rows) {
  adopted_rows = true;
  auto& buffers = Buffers();
  if (buffers.keys.compare_by_bytes) {
    AdoptRows(added, count);
  } else {
    Vector locations(LogicalType::POINTER, data_ptr_cast(added.data()), count);
    GatherRows(source, locations, *FlatVector::IncrementalSelectionVector(),
               count);
    FindOrCreateGroupsInternal(buffers.groups, buffers.hashes,
                               buffers.addresses, buffers.new_groups,
                               added.data());
  }
  const auto sources = FlatVector::GetDataMutable<data_ptr_t>(buffers.sources);
  const auto targets = FlatVector::GetDataMutable<data_ptr_t>(buffers.targets);
  const auto groups_of_rows =
    FlatVector::GetData<data_ptr_t>(buffers.addresses);
  idx_t merged = 0;
  idx_t kept = 0;
  for (idx_t i = 0; i < count; i++) {
    const auto row = added[i];
    const auto is_first = groups_of_rows[i] == row;
    sources[merged] = row;
    targets[merged] = groups_of_rows[i];
    merged += !is_first;
    kept_rows[kept] = row;
    kept += is_first;
  }
  FlatVector::SetSize(buffers.sources, merged);
  FlatVector::SetSize(buffers.targets, merged);
  RowOperations::CombineStates(state.row_state, *layout_ptr, buffers.sources,
                               buffers.targets);
  return kept;
}

void GroupedAggregateHashTable::MergeRows(const TupleDataCollection& source,
                                          std::vector<data_ptr_t>& rows) {
  D_ASSERT(Count() == 0);
  idx_t kept = 0;
  for (idx_t begin = 0; begin < rows.size(); begin += STANDARD_VECTOR_SIZE) {
    context.InterruptCheck();
    const auto count =
      std::min<idx_t>(rows.size() - begin, STANDARD_VECTOR_SIZE);
    kept += MergeChunk(source, std::span(rows).subspan(begin), count,
                       rows.data() + kept);
  }
  rows.resize(kept);
}

void GroupedAggregateHashTable::MergeRows(const TupleDataCollection& source,
                                          const std::span<data_ptr_t> added,
                                          const idx_t count,
                                          std::vector<data_ptr_t>& groups) {
  context.InterruptCheck();
  const auto held = groups.size();
  groups.resize(held + count);
  groups.resize(held + MergeChunk(source, added, count, groups.data() + held));
}

void GroupedAggregateHashTable::CombineRows(TupleDataCollection& source,
                                            Vector& row_locations,
                                            const SelectionVector& sel,
                                            const idx_t count,
                                            ValidityMask& alive,
                                            const idx_t offset) {
  GatherRows(source, row_locations, sel, count);
  auto& buffers = *merge_buffers;
  const auto rows = FlatVector::GetData<data_ptr_t>(row_locations);
  if (!sel.IsSet()) {
    buffers.combined_rows = rows;
    CombineRowsAt<false>(rows, count, nullptr, alive, offset);
    return;
  }
  for (idx_t i = 0; i < count; i++) {
    buffers.rows[i] = rows[sel.get_index_unsafe(i)];
  }
  buffers.combined_rows = buffers.rows;
  CombineRowsAt<true>(buffers.rows, count, sel.data(), alive, offset);
}

template<bool SPARSE>
void GroupedAggregateHashTable::CombineRowsAt(const data_ptr_t rows[],
                                              const idx_t count,
                                              const sel_t positions[],
                                              ValidityMask& alive,
                                              const idx_t offset) {
  static constexpr idx_t BITS = ValidityMask::BITS_PER_VALUE;
  auto& buffers = *merge_buffers;
  auto& sources = buffers.sources;
  auto& targets = buffers.targets;
  FindOrCreateGroupsInternal(buffers.groups, buffers.hashes, buffers.addresses,
                             buffers.new_groups, rows);
  const auto groups_of_rows =
    FlatVector::GetData<data_ptr_t>(buffers.addresses);
  const auto source_data = FlatVector::GetDataMutable<data_ptr_t>(sources);
  const auto target_data = FlatVector::GetDataMutable<data_ptr_t>(targets);
  const auto alive_data = alive.GetData();
  const auto position = [&](const idx_t i) IRS_FORCE_INLINE {
    return offset + (SPARSE ? positions[i] : i);
  };
  auto word = offset / BITS;
  auto bit = offset % BITS;
  validity_t dead = 0;
  idx_t duplicate_count = 0;
  for (idx_t i = 0; i < count; i++) {
    const auto row = rows[i];
    const auto group = groups_of_rows[i];
    const auto duplicate = group != row;
    source_data[duplicate_count] = row;
    target_data[duplicate_count] = group;
    duplicate_count += duplicate;
    if constexpr (SPARSE) {
      if (duplicate) {
        alive.SetInvalidUnsafe(position(i));
      }
    } else {
      dead |= validity_t(duplicate) << bit;
      if (++bit == BITS) {
        alive_data[word++] &= ~dead;
        dead = 0;
        bit = 0;
      }
    }
  }
  if (!SPARSE && bit != 0) {
    alive_data[word] &= ~dead;
  }
  if (duplicate_count == 0) {
    return;
  }
  FlatVector::SetSize(sources, duplicate_count);
  FlatVector::SetSize(targets, duplicate_count);
  absl::Cleanup revive = [&] {
    for (idx_t i = 0; i < count; i++) {
      if (groups_of_rows[i] != rows[i]) {
        alive.SetValidUnsafe(position(i));
      }
    }
  };
  RowOperations::CombineStates(state.row_state, *layout_ptr, sources, targets);
  std::move(revive).Cancel();
  if (layout_ptr->HasDestructor()) {
    RowOperations::DestroyStates(state.row_state, *layout_ptr, sources);
  }
}

void GroupedAggregateHashTable::DropRows(const data_ptr_t rows[],
                                         const validity_t dropped[],
                                         const idx_t count, ValidityMask& alive,
                                         const idx_t offset) {
  static constexpr idx_t BITS = ValidityMask::BITS_PER_VALUE;
  const auto alive_data = alive.GetData() + offset / BITS;
  const auto shift = offset % BITS;
  for (idx_t word = 0; word < ValidityMask::EntryCount(count); word++) {
    alive_data[word] &= ~(dropped[word] << shift);
    const auto carried =
      shift == 0 ? validity_t(0) : dropped[word] >> (BITS - shift);
    if (carried != 0) {
      alive_data[word + 1] &= ~carried;
    }
  }
  if (layout_ptr->HasDestructor()) {
    auto& buffers = Buffers();
    DestroySources(
      SelectRows(dropped, count, rows, buffers.selected,
                 FlatVector::GetDataMutable<data_ptr_t>(buffers.sources)));
  }
}

idx_t GroupedAggregateHashTable::PartitionChunks::Finish() {
  D_ASSERT(!current && row_offset == RowCount());
  if (slices) {
    data = slices->GetUnpartitioned();
    slices.reset();
  }
  return group_count;
}

void GroupedAggregateHashTable::InitializeScan(
  AggregateHTScanState& scan_state) {
  partitioned_data->FlushAppendState(partitioned_append);
  scan_state.partition_idx = 0;
  auto& partition = partitioned_data->GetPartitions()[scan_state.partition_idx];
  partition->InitializeScan(scan_state.scan_states, GroupColumns(*layout_ptr));
}

bool GroupedAggregateHashTable::ScanGroups(AggregateHTScanState& scan_state,
                                           DataChunk& distinct_rows) {
  if (scan_state.partition_idx >= partitioned_data->PartitionCount()) {
    return false;
  }

  distinct_rows.Reset();
  auto& current_partition =
    partitioned_data->GetPartitions()[scan_state.partition_idx];

  if (current_partition->Scan(scan_state.scan_states, distinct_rows)) {
    return true;
  } else {
    if (++(scan_state.partition_idx) >= partitioned_data->PartitionCount()) {
      return false;
    } else {
      auto& new_partition =
        partitioned_data->GetPartitions()[scan_state.partition_idx];
      new_partition->InitializeScan(scan_state.scan_states,
                                    GroupColumns(*layout_ptr));
      return true;
    }
  }
}

bool GroupedAggregateHashTable::Scan(AggregateHTScanState& scan_state,
                                     DataChunk& distinct_rows,
                                     DataChunk& payload_rows) {
  payload_rows.Reset();
  if (!ScanGroups(scan_state, distinct_rows)) {
    return false;
  }
  if (distinct_rows.size() > 0) {
    FetchAggregates(distinct_rows, payload_rows);
  }
  return true;
}

void GroupedAggregateHashTable::ResetForNewIteration(idx_t radix_bits_p) {
  // Save the previous iteration's group count before destroying aggregate
  // states. This lets us size the pointer table based on actual prior data
  // rather than the global sink capacity, which is typically much larger than
  // recursive iteration sizes.
  const auto prev_count = count;
  Destroy();
  aggregate_allocator->Reset();
  stored_allocators.clear();
  string_references.Clear();

  radix_bits = radix_bits_p;
  InitializePartitionedData();

  count = 0;
  sink_count = 0;
  lookup_count = 0;
  skip_lookups = false;
  keeps_new_rows = false;
  enable_hll = false;
  hll = HyperLogLog();

  // Compute effective capacity based on the previous iteration's actual group
  // count. This avoids clearing a large pointer table (O(max_capacity)) when
  // prior iterations processed few rows. The HT will grow during the iteration
  // if more groups are encountered.
  const auto effective_capacity = MinimumCapacityForCount(prev_count);
  if (!hash_map.IsSet() ||
      hash_map.GetSize() < effective_capacity * sizeof(ht_entry_t)) {
    Resize(effective_capacity);
  } else {
    // Logically shrink to effective_capacity: only zero the portion we need.
    // Entries beyond effective_capacity are unreachable (bitmask limits all
    // accesses), so leaving them uncleared is safe. The physical buffer is
    // reused in place.
    capacity = effective_capacity;
    entries = reinterpret_cast<ht_entry_t*>(hash_map.get());
    bitmask = capacity - 1;
    ClearPointerTable();
  }
}

}  // namespace duckdb
