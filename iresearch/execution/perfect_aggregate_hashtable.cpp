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

#include <algorithm>
#include <bit>
#include <limits>

#include "iresearch/common/clustered_aggregate.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/row_operations/row_operations.hpp"
#include "iresearch/common/types/row/key_type_axis.hpp"
#include "iresearch/common/vector/dictionary_vector.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/utils/simd.hpp"

namespace duckdb {
namespace {

constexpr idx_t kFlags = 64;

}  // namespace

PerfectAggregateHashTable::PerfectAggregateHashTable(
  ClientContext& context, Allocator& allocator,
  const std::vector<LogicalType>& group_types_p,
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
    sel(STANDARD_VECTOR_SIZE),
    aggregate_allocator(std::make_unique<ArenaAllocator>(allocator)) {
  for (auto& group_bits : required_bits) {
    total_required_bits += group_bits;
  }
  // the total amount of groups we allocate space for is 2^required_bits
  total_groups = (uint64_t)1 << total_required_bits;
  // we don't need to store the groups in a perfect hash table, since the group
  // keys can be deduced by their location
  grouping_columns = group_types_p.size();
  clustered_state.all_clustered = AllAggregatesClustered(aggregate_objects_p);
  clustered_state.n_clustered = CountAggregatesClustered(aggregate_objects_p);
  layout_ptr->Initialize(std::move(aggregate_objects_p));
  tuple_size = layout_ptr->GetRowWidth();

  if (clustered_state.n_clustered > 1 &&
      total_groups * tuple_size < ClusteredAggr::MAX_GID_COUNT) {
    clustered_state.Initialize();
  }

  owned_data =
    std::make_unique_for_overwrite<data_t[]>(tuple_size * total_groups);
  data = owned_data.get();

  const auto flags = std::max(total_groups, kFlags);
  group_is_set = std::make_unique_for_overwrite<bool[]>(flags);
  memset(group_is_set.get(), 0, flags * sizeof(bool));
}

template<typename Visit>
idx_t PerfectAggregateHashTable::VisitGroups(idx_t from, Visit visit) const {
  using Flags = irs::simd::Vec<uint8_t, kFlags>;
  const auto* is_set = const_data_ptr_cast(group_is_set.get());
  for (idx_t first = from / kFlags * kFlags; first < total_groups;
       first += kFlags) {
    auto groups =
      irs::simd::MoveMask(irs::simd::Load<Flags>(is_set + first) != 0);
    if (first < from) {
      groups = groups >> (from - first) << (from - first);
    }
    for (; groups != 0; groups &= groups - 1) {
      const auto group =
        first + UnsafeNumericCast<idx_t>(std::countr_zero(groups));
      if (!visit(group)) {
        return group;
      }
    }
  }
  return total_groups;
}

void PerfectAggregateHashTable::InitializeNewStates(idx_t new_count) {
  if (new_count == 0) {
    return;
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

namespace {

using GroupAxis =
  KeyTypeAxis<PhysicalType::INT8, PhysicalType::INT16, PhysicalType::INT32,
              PhysicalType::INT64, PhysicalType::UINT8, PhysicalType::UINT16,
              PhysicalType::UINT32, PhysicalType::UINT64>;

constexpr auto kRightBelow = std::numeric_limits<uintptr_t>::max();

template<bool kFirst, typename T>
class GroupNumbers {
 public:
  GroupNumbers(T min, idx_t bits, uintptr_t* groups)
    : _groups{groups}, _bits{bits}, _min{min}, _low{min}, _high{min} {}

  void Add(const T* values, idx_t from, idx_t count) {
    auto* groups = _groups + from;
    const auto bits = _bits;
    const auto below = Below();
    if constexpr (sizeof(T) == sizeof(uintptr_t)) {
      uintptr_t seen = 0;
      for (idx_t i = 0; i < count; i++) {
        const auto group = static_cast<uintptr_t>(values[i]) - below;
        seen |= group | (group - 1);
        Join(groups[i], bits, group);
      }
      _seen |= seen;
    } else {
      auto low = _low;
      auto high = _high;
      for (idx_t i = 0; i < count; i++) {
        low = std::min(low, values[i]);
        high = std::max(high, values[i]);
      }
      _low = low;
      _high = high;
      for (idx_t i = 0; i < count; i++) {
        Join(groups[i], bits, static_cast<uintptr_t>(values[i]) - below);
      }
    }
  }

  void Add(const T* values, validity_t valid, idx_t from, idx_t count) {
    auto* groups = _groups + from;
    const auto bits = _bits;
    const auto below = Below();
    uintptr_t seen = 0;
    for (idx_t i = 0; i < count; i++) {
      const auto keep = uintptr_t{0} - (valid >> i & 1);
      const auto offset =
        (static_cast<uintptr_t>(values[i]) - below - 1) & keep;
      const auto group = offset - keep;
      seen |= offset | group;
      Join(groups[i], bits, group);
    }
    _seen |= seen;
  }

  bool Outside() const {
    const auto below = Below();
    return ((_seen | (static_cast<uintptr_t>(_low) - below - 1) |
             (static_cast<uintptr_t>(_high) - below)) >>
            _bits) != 0;
  }

 private:
  uintptr_t Below() const { return static_cast<uintptr_t>(_min) - 1; }

  static IRS_FORCE_INLINE void Join(uintptr_t& groups, idx_t bits,
                                    uintptr_t group) {
    groups = kFirst ? group : (groups << bits) + group;
  }

  uintptr_t* _groups;
  uintptr_t _seen = 0;
  idx_t _bits;
  T _min;
  T _low;
  T _high;
};

template<bool kFirst, typename T>
bool AddColumn(const UnifiedVectorFormat& column, const Value& min, idx_t bits,
               idx_t count, uintptr_t* groups) {
  GroupNumbers<kFirst, T> numbers{min.GetValueUnsafe<T>(), bits, groups};
  const auto* data = UnifiedVectorFormat::GetData<T>(column);
  const auto* sel = column.sel->data();
  const auto& validity = column.validity;
  const bool nullable = validity.CanHaveNull();
  if (!sel && !nullable) {
    numbers.Add(data, 0, count);
    return numbers.Outside();
  }
  const idx_t step =
    nullable ? ValidityMask::BITS_PER_VALUE : STANDARD_VECTOR_SIZE;
  T picked[STANDARD_VECTOR_SIZE];
  for (idx_t from = 0; from < count; from += step) {
    const auto rows = std::min(step, count - from);
    const auto* values = data + from;
    if (sel) {
      for (idx_t i = 0; i < rows; i++) {
        picked[i] = data[sel[from + i]];
      }
      values = picked;
    }
    if (!nullable) {
      numbers.Add(values, from, rows);
      continue;
    }
    const auto every = ~validity_t{0} >> (ValidityMask::BITS_PER_VALUE - rows);
    auto valid = validity_t{0};
    if (sel) {
      for (idx_t i = 0; i < rows; i++) {
        valid |= validity_t{validity.RowIsValidUnsafe(sel[from + i])} << i;
      }
    } else {
      valid = validity.GetValidityEntry(from / step) & every;
    }
    if (valid == every) {
      numbers.Add(values, from, rows);
    } else {
      numbers.Add(values, valid, from, rows);
    }
  }
  return numbers.Outside();
}

template<bool kFirst>
bool AddColumn(const Vector& column, const Value& min, idx_t bits, idx_t count,
               uintptr_t* groups) {
  UnifiedVectorFormat format;
  column.ToUnifiedFormat(format);
  return irs::Resolve<GroupAxis>(
    column.GetType().InternalType(), [&]<typename T> {
      return AddColumn<kFirst, T>(format, min, bits, count, groups);
    });
}

[[noreturn]] IRS_NO_INLINE void ThrowOutside(uintptr_t group, idx_t groups) {
  throw InvalidInputException(
    "Perfect hash aggregate: aggregate group %llu exceeded total groups "
    "%llu. This "
    "likely means that the statistics in your data source are corrupt.\n* "
    "PRAGMA "
    "disable_optimizer to disable optimizations that rely on correct "
    "statistics",
    group, groups);
}

}  // namespace

void PerfectAggregateHashTable::FindGroupIds(DataChunk& groups, idx_t count) {
  SDB_ASSERT(groups.ColumnCount() == group_minima.size());
  const auto ids = FlatVector::GetDataMutable<uintptr_t>(addresses);
  for (idx_t i = 0; i < groups.ColumnCount(); i++) {
    const auto& column = groups.data[i];
    const auto bits = required_bits[i];
    const bool wrong =
      i == 0 ? AddColumn<true>(column, group_minima[i], bits, count, ids)
             : AddColumn<false>(column, group_minima[i], bits, count, ids);
    if (wrong) [[unlikely]] {
      AddColumn<true>(column, group_minima[i], bits, count, ids);
      const auto* outside = std::find_if(
        ids, ids + count, [&](uintptr_t group) { return group >> bits; });
      ThrowOutside(outside == ids + count ? kRightBelow : *outside,
                   idx_t{1} << bits);
    }
  }
}

void PerfectAggregateHashTable::FindGroupStates(idx_t count) {
  const auto address_data = FlatVector::GetDataMutable<uintptr_t>(addresses);
  const auto new_states =
    FlatVector::GetDataMutable<data_ptr_t>(new_state_addresses);
  idx_t new_count = 0;
  for (idx_t i = 0; i < count; i++) {
    address_data[i] =
      uintptr_t(SetGroup(address_data[i], new_states, new_count));
  }
  InitializeNewStates(new_count);
}

bool PerfectAggregateHashTable::FindDictionaryStates(const Vector& group) {
  if (group.GetVectorType() != VectorType::DICTIONARY_VECTOR) {
    return false;
  }
  const auto size = DictionaryVector::DictionarySize(group);
  const auto& id = DictionaryVector::DictionaryId(group);
  if (!size.IsValid() || id.empty() ||
      size.GetIndex() >= MAX_DICTIONARY_SIZE_THRESHOLD) {
    return false;
  }
  const auto entries = size.GetIndex();
  if (dictionary_id != id || dictionary_addresses.size() != entries) {
    dictionary_id = id;
    dictionary_addresses.assign(entries, 0);
    dictionary_groups.resize(entries);
    const auto& values = DictionaryVector::Child(group);
    if (AddColumn<true>(values, group_minima[0], required_bits[0], entries,
                        dictionary_groups.data())) {
      UnifiedVectorFormat format;
      values.ToUnifiedFormat(format);
      for (idx_t entry = 0; entry < entries; entry++) {
        if (!dictionary_groups[entry] &&
            format.validity.RowIsValid(format.sel->get_index(entry))) {
          dictionary_groups[entry] = kRightBelow;
        }
      }
    }
  }
  const auto count = group.size();
  const auto& offsets = DictionaryVector::SelVector(group);
  const auto address_data = FlatVector::GetDataMutable<uintptr_t>(addresses);
  const auto new_states =
    FlatVector::GetDataMutable<data_ptr_t>(new_state_addresses);
  const auto entry_groups = dictionary_groups.data();
  const auto entry_addresses = dictionary_addresses.data();
  idx_t new_count = 0;
#pragma clang loop unroll_count(4)
  for (idx_t row = 0; row < count; row++) {
    const auto entry = offsets.get_index(row);
    if (!entry_addresses[entry]) [[unlikely]] {
      if (entry_groups[entry] >= total_groups) [[unlikely]] {
        InitializeNewStates(new_count);
        ThrowOutside(entry_groups[entry], total_groups);
      }
      entry_addresses[entry] =
        uintptr_t(SetGroup(entry_groups[entry], new_states, new_count));
    }
    address_data[row] = entry_addresses[entry];
  }
  InitializeNewStates(new_count);
  return true;
}

bool PerfectAggregateHashTable::FindStates(DataChunk& groups,
                                           ClusteredAggr& clustered) {
  const auto count = groups.size();
  FlatVector::SetSize(addresses, count);
  const auto address_data = FlatVector::GetDataMutable<uintptr_t>(addresses);
  const auto group_ids = FlatVector::GetData<uint64_t>(addresses);
  if (groups.ColumnCount() == 1 && FindDictionaryStates(groups.data[0])) {
    if (!clustered_state.TryBuild(clustered, group_ids, count)) {
      return false;
    }
    clustered.InitializeStates([&](uint64_t gid) {
      return data +
             ((gid - uintptr_t(data)) & (ClusteredAggr::MAX_GID_COUNT - 1));
    });
    return true;
  }
  FindGroupIds(groups, count);
  if (!clustered_state.TryBuild(clustered, group_ids, count)) {
    FindGroupStates(count);
    return false;
  }
  const auto new_states =
    FlatVector::GetDataMutable<data_ptr_t>(new_state_addresses);
  idx_t new_count = 0;
  clustered.InitializeStates(
    [&](uint64_t gid) { return SetGroup(gid, new_states, new_count); });
  InitializeNewStates(new_count);
  if (!clustered_state.all_clustered) {
    for (idx_t i = 0; i < count; i++) {
      address_data[i] = uintptr_t(data) + address_data[i] * tuple_size;
    }
  }
  return true;
}

bool PerfectAggregateHashTable::AddRuns(RowOperationsState& row_state,
                                        DataChunk& groups, DataChunk& payload) {
  const auto count = groups.size();
  const auto found = runs.Find(groups, count / 2);
  if (found == count) {
    return false;
  }
  FindGroupIds(runs.Groups(groups, found), found);
  FindGroupStates(found);
  ClusteredAggr clustered;
  clustered_state.BuildRuns(clustered, runs.Starts(), found,
                            FlatVector::GetData<data_ptr_t>(addresses), 0);
  if (!clustered_state.all_clustered) {
    runs.Expand<data_ptr_t>(addresses, found);
  }
  RowOperations::UpdateStatesClustered(
    row_state, layout_ptr->GetAggregates(), &filter_set, nullptr, addresses,
    payload, clustered, clustered_state.all_clustered);
  return true;
}

void PerfectAggregateHashTable::AddChunk(DataChunk& groups,
                                         DataChunk& payload) {
  RowOperationsState row_state(*aggregate_allocator);
  if (groups.size() > 1 && groups.AllConstant()) {
    FindGroupIds(groups, 1);
    FindGroupStates(1);
    UpdateOneGroup(row_state, FlatVector::GetData<uintptr_t>(addresses)[0],
                   groups.size(), payload, nullptr,
                   clustered_state.all_clustered);
    return;
  }
  if (AddRuns(row_state, groups, payload)) {
    return;
  }
  ClusteredAggr clustered;
  const bool by_runs = FindStates(groups, clustered);
  auto& aggregates = layout_ptr->GetAggregates();
  if (by_runs) {
    RowOperations::UpdateStatesClustered(row_state, aggregates, &filter_set,
                                         nullptr, addresses, payload, clustered,
                                         clustered_state.all_clustered);
    return;
  }
  idx_t payload_idx = 0;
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

void PerfectAggregateHashTable::Combine(PerfectAggregateHashTable& other) {
  D_ASSERT(total_groups == other.total_groups);
  D_ASSERT(tuple_size == other.tuple_size);

  Vector source_addresses(LogicalType::POINTER);
  Vector target_addresses(LogicalType::POINTER);
  auto source_addresses_ptr =
    FlatVector::GetDataMutable<data_ptr_t>(source_addresses);
  auto target_addresses_ptr =
    FlatVector::GetDataMutable<data_ptr_t>(target_addresses);

  // iterate over all entries of both hash tables and call combine for all
  // entries that can be combined
  const auto new_states =
    FlatVector::GetDataMutable<data_ptr_t>(new_state_addresses);
  idx_t combine_count = 0;
  idx_t new_count = 0;
  RowOperationsState row_state(*aggregate_allocator);
  other.VisitGroups(0, [&](idx_t group) {
    source_addresses_ptr[combine_count] = other.data + group * tuple_size;
    target_addresses_ptr[combine_count] =
      SetGroup(group, new_states, new_count);
    combine_count++;
    if (combine_count == STANDARD_VECTOR_SIZE) {
      InitializeNewStates(new_count);
      new_count = 0;
      FlatVector::SetSize(source_addresses, combine_count);
      FlatVector::SetSize(target_addresses, combine_count);
      RowOperations::CombineStates(row_state, *layout_ptr, source_addresses,
                                   target_addresses);
      combine_count = 0;
    }
    return true;
  });
  InitializeNewStates(new_count);
  FlatVector::SetSize(source_addresses, combine_count);
  FlatVector::SetSize(target_addresses, combine_count);
  RowOperations::CombineStates(row_state, *layout_ptr, source_addresses,
                               target_addresses);

  // FIXME: after moving the arena allocator, we currently have to ensure that
  // the pointer is not nullptr, because the
  // FIXME: Destroy()-function of the hash table expects an allocator in some
  // cases (e.g., for sorted aggregates)
  stored_allocators.push_back(std::move(other.aggregate_allocator));
  other.aggregate_allocator = std::make_unique<ArenaAllocator>(allocator);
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
      data.WriteValue(
        UnsafeNumericCast<T>(UnsafeNumericCast<int64_t>(min_data) +
                             UnsafeNumericCast<int64_t>(group_index) - 1));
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

void PerfectAggregateHashTable::Scan(idx_t& scan_position, DataChunk& result) {
  auto data_pointers = FlatVector::GetDataMutable<data_ptr_t>(addresses);
  uint32_t group_values[STANDARD_VECTOR_SIZE];

  idx_t entry_count = 0;
  scan_position = VisitGroups(scan_position, [&](idx_t group) {
    if (entry_count == STANDARD_VECTOR_SIZE) {
      return false;
    }
    data_pointers[entry_count] = data + tuple_size * group;
    group_values[entry_count] = NumericCast<uint32_t>(group);
    entry_count++;
    return true;
  });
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
  VisitGroups(0, [&](idx_t group) {
    data_pointers[count++] = data + group * tuple_size;
    if (count == STANDARD_VECTOR_SIZE) {
      FlatVector::SetSize(addresses, count);
      RowOperations::DestroyStates(row_state, *layout_ptr, addresses);
      count = 0;
    }
    return true;
  });
  FlatVector::SetSize(addresses, count);
  RowOperations::DestroyStates(row_state, *layout_ptr, addresses);
}

}  // namespace duckdb
