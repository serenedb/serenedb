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

#include "server/execution/aggregate/perfect_hashtable.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <bit>
#include <iterator>
#include <limits>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/execution/aggregate/clustered.hpp"
#include "server/execution/collection/key_type_axis.hpp"
#include "server/execution/collection/row_operations.hpp"
#include "server/execution/expression/executor.hpp"

namespace duckdb {
namespace {

constexpr idx_t kFlags = 64;

}  // namespace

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
idx_t PerfectAggregateHashTable::VisitGroups(idx_t from, idx_t end,
                                             Visit visit) const {
  using Flags = irs::simd::Vec<uint8_t, kFlags>;
  const auto* is_set = const_data_ptr_cast(group_is_set.get());
  for (idx_t first = from / kFlags * kFlags; first < end; first += kFlags) {
    auto groups =
      irs::simd::MoveMask(irs::simd::Load<Flags>(is_set + first) != 0);
    if (first < from) {
      groups = groups >> (from - first) << (from - first);
    }
    for (; groups != 0; groups &= groups - 1) {
      const auto group =
        first + UnsafeNumericCast<idx_t>(std::countr_zero(groups));
      if (group >= end || !visit(group)) {
        return group;
      }
    }
  }
  return end;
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
               uintptr_t* groups, const sel_t* rows = nullptr) {
  UnifiedVectorFormat format;
  column.ToUnifiedFormat(format);
  sel_t picked[STANDARD_VECTOR_SIZE];
  const SelectionVector picked_sel{picked, STANDARD_VECTOR_SIZE};
  if (rows) {
    for (idx_t i = 0; i < count; i++) {
      picked[i] = UnsafeNumericCast<sel_t>(format.sel->get_index(rows[i]));
    }
    format.sel = &picked_sel;
  }
  return irs::Resolve<GroupAxis>(
    column.GetType().InternalType(), [&]<typename T> {
      return AddColumn<kFirst, T>(format, min, bits, count, groups);
    });
}

[[noreturn]] IRS_NO_INLINE void ThrowOutside(uintptr_t group, idx_t groups) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("Perfect hash aggregate: aggregate group ", group,
            " exceeded total groups ", groups,
            ". This likely means that the statistics in your data source are "
            "corrupt.\n* PRAGMA disable_optimizer to disable optimizations "
            "that rely on correct statistics"));
}

}  // namespace

void PerfectAggregateHashTable::FindGroupIds(DataChunk& groups, idx_t count,
                                             const sel_t* rows) {
  SDB_ASSERT(groups.ColumnCount() == group_minima.size());
  const auto ids = FlatVector::GetDataMutable<uintptr_t>(addresses);
  for (idx_t i = 0; i < groups.ColumnCount(); i++) {
    const auto& column = groups.data[i];
    const auto bits = required_bits[i];
    const bool wrong =
      i == 0
        ? AddColumn<true>(column, group_minima[i], bits, count, ids, rows)
        : AddColumn<false>(column, group_minima[i], bits, count, ids, rows);
    if (wrong) [[unlikely]] {
      AddColumn<true>(column, group_minima[i], bits, count, ids, rows);
      const auto* outside = std::find_if(
        ids, ids + count, [&](uintptr_t group) { return group >> bits; });
      ThrowOutside(outside == ids + count ? kRightBelow : *outside,
                   idx_t{1} << bits);
    }
  }
}

void PerfectAggregateHashTable::FindGroupStates(idx_t count) {
  const auto address_data = FlatVector::GetDataMutable<uintptr_t>(addresses);
  idx_t new_count = 0;
  for (idx_t i = 0; i < count; i++) {
    address_data[i] = uintptr_t(SetGroup(address_data[i], new_count));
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
        uintptr_t(SetGroup(entry_groups[entry], new_count));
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
  idx_t new_count = 0;
  clustered.InitializeStates(
    [&](uint64_t gid) { return SetGroup(gid, new_count); });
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
  if (count <= ValidityMask::BITS_PER_VALUE ||
      !runs.Find(groups, count / ClusteredAggr::RUNLENGTH_THRESHOLD)) {
    return false;
  }
  FindGroupIds(groups, runs.count, runs.starts.data());
  FindGroupStates(runs.count);
  ClusteredAggr clustered;
  clustered_state.BuildRuns(clustered, runs.starts.data(), runs.count,
                            FlatVector::GetData<data_ptr_t>(addresses), 0);
  if (!clustered_state.all_clustered) {
    runs.Expand<data_ptr_t>(addresses);
  }
  RowOperations::UpdateStatesClustered(
    row_state, layout_ptr->GetAggregates(), &filter_set, nullptr, addresses,
    payload, clustered, clustered_state.all_clustered);
  return true;
}

void PerfectAggregateHashTable::AddDistinctGroups(DataChunk& groups) {
  const bool constant = groups.AllConstant();
  auto& distinct = constant ? groups : runs.Reduce(groups);
  if (distinct.ColumnCount() == 1 && FindDictionaryStates(distinct.data[0])) {
    return;
  }
  const auto count =
    constant ? std::min<idx_t>(groups.size(), 1) : distinct.size();
  FindGroupIds(distinct, count);
  FindGroupStates(count);
}

void PerfectAggregateHashTable::AddChunk(DataChunk& groups,
                                         DataChunk& payload) {
  if (layout_ptr->GetAggregates().empty()) {
    AddDistinctGroups(groups);
    return;
  }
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
  other.VisitGroups(std::max(begin, other.first_group),
                    std::min(end, other.end_group), [&](idx_t group) {
                      const auto target = data + group * tuple_size;
                      sources[combine_count] = other.data + group * tuple_size;
                      targets[combine_count] = target;
                      combine_count++;
                      created[new_count] = target;
                      new_count += !group_is_set[group];
                      group_is_set[group] = true;
                      if (combine_count == STANDARD_VECTOR_SIZE) {
                        combine();
                      }
                      return true;
                    });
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

namespace {

void ReconstructGroupVector(const uint32_t group_values[], const Value& min,
                            idx_t required_bits, idx_t shift, idx_t count,
                            Vector& result) {
  const auto mask = (idx_t{1} << required_bits) - 1;
  irs::Resolve<GroupAxis>(result.GetType().InternalType(), [&]<typename T> {
    const auto below = static_cast<uint64_t>(min.GetValueUnsafe<T>()) - 1;
    auto keys = FlatVector::Writer<T>(result, count);
    for (idx_t i = 0; i < count; i++) {
      const auto group = group_values[i] >> shift & mask;
      if (group == 0) {
        keys.WriteNull();
      } else {
        keys.WriteValue(static_cast<T>(below + group));
      }
    }
  });
}

}  // namespace

void PerfectAggregateHashTable::Scan(
  idx_t& scan_position, DataChunk& result,
  const optional_ptr<const irs::SlotLimit> limit) {
  auto data_pointers = FlatVector::GetDataMutable<data_ptr_t>(addresses);
  uint32_t group_values[STANDARD_VECTOR_SIZE];

  idx_t entry_count = 0;
  scan_position = VisitGroups(
    std::max(scan_position, first_group), end_group, [&](idx_t group) {
      if (limit && !limit->Reaches(group)) {
        return true;
      }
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

  RowOperationsState row_state(*aggregate_allocator);
  VisitGroups(first_group, end_group, [&](idx_t group) {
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
