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

#include "iresearch/execution/perfect_aggregate_hashtable.hpp"

#include <absl/algorithm/container.h>

#include <functional>

#include "iresearch/common/clustered_aggregate.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/row_operations/row_operations.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/execution/expression_executor.hpp"

namespace duckdb {

PerfectAggregateHashTable::PerfectAggregateHashTable(
  ClientContext& context, Allocator& allocator,
  std::span<const LogicalType> group_types_p,
  std::vector<LogicalType> payload_types_p,
  std::vector<AggregateObject> aggregate_objects_p,
  std::vector<Value> group_minima_p, std::vector<idx_t> required_bits_p)
  : BaseAggregateHashTable(context, allocator, aggregate_objects_p,
                           std::move(payload_types_p)),
    addresses(LogicalType::POINTER),
    new_state_addresses(LogicalType::POINTER),
    required_bits(std::move(required_bits_p)),
    total_required_bits(0),
    group_minima(std::move(group_minima_p)),
    new_groups(STANDARD_VECTOR_SIZE),
    aggregate_allocator(std::make_unique<ArenaAllocator>(allocator)) {
  for (auto& group_bits : required_bits) {
    total_required_bits += group_bits;
  }
  // the total amount of groups we allocate space for is 2^required_bits
  total_groups = (uint64_t)1 << total_required_bits;
  first_group = total_groups;
  // we don't need to store the groups in a perfect hash table, since the group
  // keys can be deduced by their location
  grouping_columns = group_types_p.size();
  clustered_state.all_clustered = AllAggregatesClustered(aggregate_objects_p);
  clustered_state.n_clustered = CountAggregatesClustered(aggregate_objects_p);
  layout_ptr->Initialize(std::move(aggregate_objects_p));
  tuple_size = layout_ptr->GetRowWidth();

  if (clustered_state.n_clustered > 1) {
    clustered_state.Initialize();
  }

  owned_data =
    std::make_unique_for_overwrite<data_t[]>(tuple_size * total_groups);
  data = owned_data.get();

  group_is_set = std::make_unique_for_overwrite<bool[]>(total_groups);
  memset(group_is_set.get(), 0, total_groups * sizeof(bool));
}

void PerfectAggregateHashTable::ThrowOutOfRange(
  std::span<const uintptr_t> groups) const {
  const auto group = *absl::c_find_if(
    groups, [&](uintptr_t group) { return group >= total_groups; });
  throw InvalidInputException(
    "Perfect hash aggregate: aggregate group %llu exceeded total groups %llu. "
    "This likely means that the statistics in your data source are corrupt.\n"
    "* PRAGMA disable_optimizer to disable optimizations that rely on correct "
    "statistics",
    group, total_groups);
}

void PerfectAggregateHashTable::InitializeNewStates(idx_t new_count) {
  new_group_count = new_count;
  if (new_count == 0 || layout_ptr->GetAggregates().empty()) {
    return;
  }
  const auto new_states =
    FlatVector::GetDataMutable<data_ptr_t>(new_state_addresses);
  for (idx_t i = 0; i < new_count; i++) {
    new_states[i] = data + new_groups.get_index_unsafe(i) * tuple_size;
  }
  FlatVector::SetSize(new_state_addresses, new_count);
  RowOperations::InitializeStates(*layout_ptr, new_state_addresses,
                                  *FlatVector::IncrementalSelectionVector(),
                                  new_count);
}

PerfectAggregateHashTable::
  ~PerfectAggregateHashTable() {  // NOLINT(bugprone-exception-escape)
  Destroy();
}

template<typename T>
static void ComputeGroupLocationTemplated(UnifiedVectorFormat& group_data,
                                          Value& min, uintptr_t* address_data,
                                          idx_t current_shift, idx_t count) {
  auto data = UnifiedVectorFormat::GetData<T>(group_data);
  auto min_val = min.GetValueUnsafe<T>();
  if (group_data.validity.CanHaveNull()) {
    for (idx_t i = 0; i < count; i++) {
      auto index = group_data.sel->get_index(i);
      // check if the value is NULL
      // NULL groups are considered as "0" in the hash table
      // that is to say, they have no effect on the position of the element
      // (because 0 << shift is 0) we only need to handle non-null values here
      if (group_data.validity.RowIsValid(index)) {
        D_ASSERT(data[index] >= min_val);
        auto adjusted_value =
          UnsafeNumericCast<uintptr_t>((data[index] - min_val) + 1);
        address_data[i] += adjusted_value << current_shift;
      }
    }
  } else if (!group_data.sel->IsSet()) {
    for (idx_t i = 0; i < count; i++) {
      address_data[i] += UnsafeNumericCast<uintptr_t>((data[i] - min_val) + 1)
                         << current_shift;
    }
  } else {
    // no null values: we can directly compute the addresses
    for (idx_t i = 0; i < count; i++) {
      auto index = group_data.sel->get_index(i);
      auto adjusted_value =
        UnsafeNumericCast<uintptr_t>((data[index] - min_val) + 1);
      address_data[i] += adjusted_value << current_shift;
    }
  }
}

static void ComputeGroupLocation(const Vector& group, Value& min,
                                 uintptr_t* address_data, idx_t current_shift,
                                 idx_t count) {
  UnifiedVectorFormat vdata;
  group.ToUnifiedFormat(vdata);

  switch (group.GetType().InternalType()) {
    case PhysicalType::INT8:
      ComputeGroupLocationTemplated<int8_t>(vdata, min, address_data,
                                            current_shift, count);
      break;
    case PhysicalType::INT16:
      ComputeGroupLocationTemplated<int16_t>(vdata, min, address_data,
                                             current_shift, count);
      break;
    case PhysicalType::INT32:
      ComputeGroupLocationTemplated<int32_t>(vdata, min, address_data,
                                             current_shift, count);
      break;
    case PhysicalType::INT64:
      ComputeGroupLocationTemplated<int64_t>(vdata, min, address_data,
                                             current_shift, count);
      break;
    case PhysicalType::UINT8:
      ComputeGroupLocationTemplated<uint8_t>(vdata, min, address_data,
                                             current_shift, count);
      break;
    case PhysicalType::UINT16:
      ComputeGroupLocationTemplated<uint16_t>(vdata, min, address_data,
                                              current_shift, count);
      break;
    case PhysicalType::UINT32:
      ComputeGroupLocationTemplated<uint32_t>(vdata, min, address_data,
                                              current_shift, count);
      break;
    case PhysicalType::UINT64:
      ComputeGroupLocationTemplated<uint64_t>(vdata, min, address_data,
                                              current_shift, count);
      break;
    default:
      throw InternalException(
        "Unsupported group type for perfect aggregate hash table");
  }
}

uintptr_t* PerfectAggregateHashTable::FindGroups(DataChunk& groups,
                                                 const idx_t count) {
  // first we need to find the location in the HT of each of the groups
  FlatVector::SetSize(addresses, count);
  auto address_data = FlatVector::GetDataMutable<uintptr_t>(addresses);
  // zero-initialize the address data
  memset(address_data, 0, count * sizeof(uintptr_t));
  D_ASSERT(groups.ColumnCount() == group_minima.size());

  // Compute raw group ids first; convert them to state pointers below if
  // needed.
  idx_t current_shift = total_required_bits;
  for (idx_t i = 0; i < groups.ColumnCount(); i++) {
    current_shift -= required_bits[i];
    ComputeGroupLocation(groups.data[i], group_minima[i], address_data,
                         current_shift, count);
  }
  const std::span ids{address_data, count};
  const auto used_bits = absl::c_accumulate(ids, uintptr_t{0}, std::bit_or{});
  if (used_bits >> total_required_bits != 0) {
    ThrowOutOfRange(ids);
  }
  return address_data;
}

void PerfectAggregateHashTable::AddDistinctGroups(DataChunk& groups) {
  const bool is_constant = groups.AllConstant();
  auto& distinct = is_constant ? groups : runs.Reduce(groups);
  const auto count =
    is_constant ? std::min<idx_t>(groups.size(), 1) : distinct.size();
  const auto found = FindGroups(distinct, count);
  idx_t new_count = 0;
  for (idx_t i = 0; i < count; i++) {
    SetGroup(found[i], new_count);
  }
  InitializeNewStates(new_count);
}

void PerfectAggregateHashTable::AddChunk(DataChunk& groups,
                                         DataChunk& payload) {
  if (layout_ptr->GetAggregates().empty()) {
    AddDistinctGroups(groups);
    return;
  }
  const auto count = groups.size();
  const auto address_data = FindGroups(groups, count);
  if (AddChunkClustered(address_data, payload)) {
    return;
  }

  // Non-clustered path: convert group ids to state pointers and update
  // aggregates.
  idx_t new_count = 0;
  for (idx_t i = 0; i < count; i++) {
    address_data[i] = uintptr_t(SetGroup(address_data[i], new_count));
  }
  InitializeNewStates(new_count);

  idx_t payload_idx = 0;
  auto& aggregates = layout_ptr->GetAggregates();
  RowOperationsState row_state(*aggregate_allocator);
  for (idx_t aggr_idx = 0; aggr_idx < aggregates.size(); aggr_idx++) {
    auto& aggregate = aggregates[aggr_idx];
    if (aggregate.filter) {
      RowOperations::UpdateFilteredStates(
        row_state, filter_set.GetFilterData(aggr_idx), aggregate, addresses,
        payload, payload_idx);
    } else {
      RowOperations::UpdateStates(row_state, aggregate, addresses, payload,
                                  payload_idx);
    }
    payload_idx += aggregate.child_count;
    VectorOperations::AddInPlace(
      addresses, UnsafeNumericCast<int64_t>(aggregate.payload_size));
  }
}

bool PerfectAggregateHashTable::AddChunkClustered(uintptr_t* address_data,
                                                  DataChunk& payload) {
  // Build the clustered permutation from raw group ids.
  ClusteredAggr clustered;
  uint64_t group_ids_buf[STANDARD_VECTOR_SIZE];
  const uint64_t* group_ids_ptr;
  auto count = payload.size();
  if constexpr (sizeof(uintptr_t) == sizeof(uint64_t)) {
    group_ids_ptr = reinterpret_cast<const uint64_t*>(address_data);
  } else {
    for (idx_t i = 0; i < count; i++) {
      group_ids_buf[i] = static_cast<uint64_t>(address_data[i]);
    }
    group_ids_ptr = group_ids_buf;
  }
  if (total_groups >= ClusteredAggr::MAX_GID_COUNT) {
    return false;
  }
  if (!clustered_state.TryBuild(clustered, group_ids_ptr, count)) {
    return false;
  }
  idx_t new_count = 0;
  clustered.InitializeStates(
    [&](uint64_t gid) { return SetGroup(static_cast<idx_t>(gid), new_count); });
  InitializeNewStates(new_count);

  // When all aggregates are clustered-aware, we can skip maintaining per-tuple
  // addresses.
  bool skip_addresses = clustered_state.all_clustered;
  if (!skip_addresses) {
    for (idx_t i = 0; i < count; i++) {
      address_data[i] = uintptr_t(data) + address_data[i] * tuple_size;
    }
  }

  auto& aggregates = layout_ptr->GetAggregates();
  RowOperationsState row_state(*aggregate_allocator);
  RowOperations::UpdateStatesClustered(row_state, aggregates, &filter_set,
                                       nullptr, addresses, payload, clustered,
                                       skip_addresses);
  return true;
}

void PerfectAggregateHashTable::CombineGroups(
  const PerfectAggregateHashTable& other, const idx_t begin, const idx_t end,
  ArenaAllocator& arena) {
  D_ASSERT(total_groups == other.total_groups);
  D_ASSERT(tuple_size == other.tuple_size);

  Vector source_addresses(LogicalType::POINTER);
  Vector target_addresses(LogicalType::POINTER);
  Vector created_addresses(LogicalType::POINTER);
  const auto sources = FlatVector::GetDataMutable<data_ptr_t>(source_addresses);
  const auto targets = FlatVector::GetDataMutable<data_ptr_t>(target_addresses);
  const auto created =
    FlatVector::GetDataMutable<data_ptr_t>(created_addresses);

  const auto source_is_set = other.group_is_set.get();
  idx_t combine_count = 0;
  idx_t new_count = 0;
  RowOperationsState row_state(arena);
  const auto combine = [&] {
    FlatVector::SetSize(created_addresses, new_count);
    RowOperations::InitializeStates(*layout_ptr, created_addresses,
                                    *FlatVector::IncrementalSelectionVector(),
                                    new_count);
    FlatVector::SetSize(source_addresses, combine_count);
    FlatVector::SetSize(target_addresses, combine_count);
    RowOperations::CombineStates(row_state, *layout_ptr, source_addresses,
                                 target_addresses);
    combine_count = 0;
    new_count = 0;
  };
  const auto last = std::min(end, other.end_group);
  for (idx_t block = std::max(begin, other.first_group); block < last;
       block += sizeof(uint64_t)) {
    const auto block_end = std::min<idx_t>(block + sizeof(uint64_t), last);
    if (block_end - block == sizeof(uint64_t) &&
        Load<uint64_t>(const_data_ptr_cast(source_is_set + block)) == 0) {
      continue;
    }
    for (idx_t i = block; i < block_end; i++) {
      if (!source_is_set[i]) {
        continue;
      }
      const auto target = data + i * tuple_size;
      sources[combine_count] = other.data + i * tuple_size;
      targets[combine_count] = target;
      combine_count++;
      created[new_count] = target;
      new_count += !group_is_set[i];
      group_is_set[i] = true;
      if (combine_count == STANDARD_VECTOR_SIZE) {
        combine();
      }
    }
  }
  combine();
}

void PerfectAggregateHashTable::TakeAllocator(
  PerfectAggregateHashTable& other) {
  // FIXME: after moving the arena allocator, we currently have to ensure that
  // the pointer is not nullptr, because the
  // FIXME: Destroy()-function of the hash table expects an allocator in some
  // cases (e.g., for sorted aggregates)
  stored_allocators.push_back(std::move(other.aggregate_allocator));
  absl::c_move(other.stored_allocators, std::back_inserter(stored_allocators));
  other.stored_allocators.clear();
  other.aggregate_allocator = std::make_unique<ArenaAllocator>(allocator);
}

bool PerfectAggregateHashTable::CombinesQuickly() const {
  static constexpr idx_t FEW_GROUPS = 4096;
  return !HoldsStatesApart() && first_group + FEW_GROUPS >= end_group;
}

void PerfectAggregateHashTable::Combine(PerfectAggregateHashTable& other) {
  AddRange(other);
  CombineGroups(other, other.first_group, other.end_group,
                *aggregate_allocator);
  TakeAllocator(other);
}

void PerfectAggregateHashTable::Combine(
  const irs::Workers& workers,
  const std::span<const std::unique_ptr<PerfectAggregateHashTable>> others) {
  static constexpr idx_t STATES_PER_PART = 16384;
  static constexpr idx_t PARTS_PER_WORKER = 4;
  if (others.empty()) {
    return;
  }
  auto are_states_apart = HoldsStatesApart();
  for (const auto& other : others) {
    AddRange(*other);
    are_states_apart = are_states_apart || other->HoldsStatesApart();
  }
  const auto groups = end_group - first_group;
  const auto parts = std::clamp<idx_t>(
    are_states_apart ? groups : groups * others.size() / STATES_PER_PART, 1,
    PARTS_PER_WORKER * workers.width);
  const auto first = stored_allocators.size();
  for (idx_t part = 0; part < parts; part++) {
    stored_allocators.push_back(std::make_unique<ArenaAllocator>(allocator));
  }
  irs::ParallelFor(workers, parts, [&](const idx_t part) {
    const auto begin = first_group + part * groups / parts;
    const auto end = first_group + (part + 1) * groups / parts;
    for (const auto& other : others) {
      CombineGroups(*other, begin, end, *stored_allocators[first + part]);
    }
  });
  for (const auto& other : others) {
    TakeAllocator(*other);
  }
}

template<typename T>
static void ReconstructGroupVectorTemplated(uint32_t group_values[], Value& min,
                                            idx_t mask, idx_t shift,
                                            idx_t entry_count, Vector& result) {
  auto data = FlatVector::Writer<T>(result, entry_count);
  auto min_data = min.GetValueUnsafe<T>();
  for (idx_t i = 0; i < entry_count; i++) {
    // extract the value of this group from the total group index
    auto group_index =
      UnsafeNumericCast<int32_t>((group_values[i] >> shift) & mask);
    if (group_index == 0) {
      // if it is 0, the value is NULL
      data.WriteNull();
    } else {
      // otherwise we add the value (minus 1) to the min value
      data.WriteValue(static_cast<T>(static_cast<uint64_t>(min_data) +
                                     static_cast<uint64_t>(group_index) - 1));
    }
  }
}

static void ReconstructGroupVector(uint32_t group_values[], Value& min,
                                   idx_t required_bits, idx_t shift,
                                   idx_t entry_count, Vector& result) {
  // construct the mask for this entry
  idx_t mask = ((uint64_t)1 << required_bits) - 1;
  switch (result.GetType().InternalType()) {
    case PhysicalType::INT8:
      ReconstructGroupVectorTemplated<int8_t>(group_values, min, mask, shift,
                                              entry_count, result);
      break;
    case PhysicalType::INT16:
      ReconstructGroupVectorTemplated<int16_t>(group_values, min, mask, shift,
                                               entry_count, result);
      break;
    case PhysicalType::INT32:
      ReconstructGroupVectorTemplated<int32_t>(group_values, min, mask, shift,
                                               entry_count, result);
      break;
    case PhysicalType::INT64:
      ReconstructGroupVectorTemplated<int64_t>(group_values, min, mask, shift,
                                               entry_count, result);
      break;
    case PhysicalType::UINT8:
      ReconstructGroupVectorTemplated<uint8_t>(group_values, min, mask, shift,
                                               entry_count, result);
      break;
    case PhysicalType::UINT16:
      ReconstructGroupVectorTemplated<uint16_t>(group_values, min, mask, shift,
                                                entry_count, result);
      break;
    case PhysicalType::UINT32:
      ReconstructGroupVectorTemplated<uint32_t>(group_values, min, mask, shift,
                                                entry_count, result);
      break;
    case PhysicalType::UINT64:
      ReconstructGroupVectorTemplated<uint64_t>(group_values, min, mask, shift,
                                                entry_count, result);
      break;
    default:
      throw InternalException("Invalid type for perfect aggregate HT group");
  }
}

void PerfectAggregateHashTable::Scan(
  idx_t& scan_position, DataChunk& result,
  const optional_ptr<const irs::SlotLimit> limit) {
  auto data_pointers = FlatVector::GetDataMutable<data_ptr_t>(addresses);
  uint32_t group_values[STANDARD_VECTOR_SIZE];

  // iterate over the HT until we either have exhausted the entire HT, or
  idx_t entry_count = 0;
  for (scan_position = std::max(scan_position, first_group);
       scan_position < end_group; scan_position++) {
    if (group_is_set[scan_position] &&
        (!limit || limit->Reaches(scan_position))) {
      // this group is set: add it to the set of groups to extract
      data_pointers[entry_count] = data + tuple_size * scan_position;
      group_values[entry_count] = NumericCast<uint32_t>(scan_position);
      entry_count++;
      if (entry_count == STANDARD_VECTOR_SIZE) {
        scan_position++;
        break;
      }
    }
  }
  if (entry_count == 0) {
    // no entries found
    return;
  }
  // first reconstruct the groups from the group index
  idx_t shift = total_required_bits;
  for (idx_t i = 0; i < grouping_columns; i++) {
    shift -= required_bits[i];
    ReconstructGroupVector(group_values, group_minima[i], required_bits[i],
                           shift, entry_count, result.data[i]);
  }
  // then construct the payloads
  RowOperationsState row_state(*aggregate_allocator);
  RowOperations::FinalizeStates(row_state, *layout_ptr, addresses, result,
                                grouping_columns);
}

void PerfectAggregateHashTable::Destroy() {
  // check if there is any destructor to call
  bool has_destructor = false;
  for (auto& aggr : layout_ptr->GetAggregates()) {
    if (aggr.function.HasStateDestructorCallback()) {
      has_destructor = true;
    }
  }
  if (!has_destructor) {
    return;
  }
  // there are aggregates with destructors: loop over the hash table
  // and call the destructor method for each of the aggregates
  auto data_pointers = FlatVector::GetDataMutable<data_ptr_t>(addresses);
  idx_t count = 0;

  // iterate over all initialised slots of the hash table
  RowOperationsState row_state(*aggregate_allocator);
  for (idx_t i = first_group; i < end_group; i++) {
    if (!group_is_set[i]) {
      continue;
    }
    data_pointers[count++] = data + i * tuple_size;
    if (count == STANDARD_VECTOR_SIZE) {
      FlatVector::SetSize(addresses, count);
      RowOperations::DestroyStates(row_state, *layout_ptr, addresses);
      count = 0;
    }
  }
  FlatVector::SetSize(addresses, count);
  RowOperations::DestroyStates(row_state, *layout_ptr, addresses);
}

}  // namespace duckdb
