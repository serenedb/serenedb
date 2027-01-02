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
#include <limits>
#include <ranges>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/execution/aggregate/clustered.hpp"
#include "server/execution/aggregate/perfect_hash_budget.hpp"
#include "server/execution/collection/row_operations.hpp"
#include "server/execution/expression/executor.hpp"

namespace duckdb {

PerfectAggregateHashTable::PerfectAggregateHashTable(
  ClientContext& context, Allocator& allocator,
  std::vector<LogicalType> payload_types_p,
  std::vector<AggregateObject> aggregate_objects_p,
  std::span<const PerfectHashKey> keys)
  : BaseAggregateHashTable(context, allocator, aggregate_objects_p,
                           std::move(payload_types_p)),
    addresses(LogicalType::POINTER),
    new_state_addresses(LogicalType::POINTER),
    keys(keys),
    total_groups(idx_t(1) << PerfectHashBudget::Bits(keys)),
    first_group(total_groups),
    new_groups(STANDARD_VECTOR_SIZE),
    aggregate_allocator(std::make_unique<ArenaAllocator>(allocator)) {
  clustered_state.all_clustered = AllAggregatesClustered(aggregate_objects_p);
  clustered_state.only_counts_rows = OnlyCountsRows(aggregate_objects_p);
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

  seen_groups.Reset(
    total_groups,
    absl::c_accumulate(keys, idx_t(1),
                       [](idx_t groups, const PerfectHashKey& key) {
                         return groups * key.values;
                       }));
}

void PerfectAggregateHashTable::InitializeNewStates(idx_t new_count) {
  new_group_count = new_count;
  for (const idx_t group : NewGroups()) {
    first_group = std::min(first_group, group);
    end_group = std::max(end_group, group + 1);
  }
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
  return irs::Resolve<PerfectHashBudget::KeyTypes>(
    column.GetType().InternalType(), [&]<typename T> {
      return AddColumn<kFirst, T>(format, min, bits, count, groups);
    });
}

[[noreturn]] IRS_NO_INLINE void ThrowOutside(uintptr_t group, idx_t groups) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_DATA_CORRUPTED),
    ERR_MSG("Perfect hash aggregate: aggregate group ", group,
            " exceeded total groups ", groups,
            ". This likely means that the statistics in your data source are "
            "corrupt.\n* PRAGMA disable_optimizer to disable optimizations "
            "that rely on correct statistics"));
}

}  // namespace

void PerfectAggregateHashTable::FindGroupIds(DataChunk& groups, idx_t count,
                                             const sel_t* rows) {
  SDB_ASSERT(groups.ColumnCount() == keys.size());
  const auto ids = FlatVector::GetDataMutable<uintptr_t>(addresses);
  for (idx_t i = 0; i < groups.ColumnCount(); i++) {
    const auto& column = groups.data[i];
    const auto& least = keys[i].least;
    const auto bits = keys[i].bits;
    const bool wrong =
      i == 0 ? AddColumn<true>(column, least, bits, count, ids, rows)
             : AddColumn<false>(column, least, bits, count, ids, rows);
    if (wrong) [[unlikely]] {
      AddColumn<true>(column, least, bits, count, ids, rows);
      const auto* outside = std::find_if(
        ids, ids + count, [&](uintptr_t group) { return group >> bits; });
      ThrowOutside(outside == ids + count ? kRightBelow : *outside,
                   idx_t{1} << bits);
    }
  }
}

void PerfectAggregateHashTable::AddGroups(idx_t count) {
  InitializeNewStates(seen_groups.Add(
    {FlatVector::GetData<uintptr_t>(addresses), count}, new_groups));
}

void PerfectAggregateHashTable::GroupsToStates(idx_t count) {
  auto* const groups = FlatVector::GetDataMutable<uintptr_t>(addresses);
  const auto first = uintptr_t(data);
  const auto width = UnsafeNumericCast<uint32_t>(tuple_size);
  for (idx_t i = 0; i < count; i++) {
    groups[i] = first + uint64_t{static_cast<uint32_t>(groups[i])} * width;
  }
}

void PerfectAggregateHashTable::FindGroupStates(idx_t count) {
  AddGroups(count);
  GroupsToStates(count);
}

bool PerfectAggregateHashTable::FindDictionaryGroups(const DataChunk& groups) {
  if (groups.ColumnCount() != 1) {
    return false;
  }
  const auto dictionary = DictionaryVector::View(groups.data[0]);
  if (!dictionary.IsReusable(MAX_DICTIONARY_SIZE_THRESHOLD)) {
    return false;
  }
  const auto entries = dictionary.size;
  if (dictionary_id != dictionary.id || dictionary_groups.size() != entries) {
    dictionary_id = dictionary.id;
    if (layout_ptr->GetAggregates().empty()) {
      dictionary_entries.Reset(entries);
    } else {
      dictionary_addresses.assign(entries, 0);
    }
    dictionary_groups.resize(entries);
    const auto& values = *dictionary.values;
    if (AddColumn<true>(values, keys[0].least, keys[0].bits, entries,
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
  return true;
}

void PerfectAggregateHashTable::ThrowWrongEntry(idx_t group, idx_t new_count) {
  InitializeNewStates(new_count);
  ThrowOutside(group, total_groups);
}

bool PerfectAggregateHashTable::FindDictionaryStates(
  const SelectionVector& entries, idx_t count, ClusteredAggr& clustered) {
  idx_t new_count = 0;
  if (entries.IsSet() && clustered_state.TryBuildCounts(
                           clustered, std::span{entries.data(), count},
                           dictionary_groups.size())) {
    clustered.InitializeStates([&](uint64_t entry) {
      return SetGroup(GroupOfEntry(entry, new_count), new_count);
    });
    InitializeNewStates(new_count);
    return true;
  }
  const auto address_data = FlatVector::GetDataMutable<uint64_t>(addresses);
  const auto entry_addresses = dictionary_addresses.data();
  const auto* const listed = entries.data();
  irs::Resolve(entries.IsSet(), [&]<bool IS_SET> IRS_FORCE_INLINE {
#pragma clang loop unroll_count(4)
    for (idx_t row = 0; row < count; row++) {
      const idx_t entry = IS_SET ? listed[row] : row;
      if (!entry_addresses[entry]) [[unlikely]] {
        entry_addresses[entry] =
          uintptr_t(SetGroup(GroupOfEntry(entry, new_count), new_count));
      }
      address_data[row] = entry_addresses[entry];
    }
  });
  InitializeNewStates(new_count);
  if (!clustered_state.TryBuild(clustered, address_data, count)) {
    return false;
  }
  clustered.InitializeStates([&](uint64_t gid) {
    return data +
           ((gid - uintptr_t(data)) & (ClusteredAggr::MAX_GID_COUNT - 1));
  });
  return true;
}

PerfectAggregateHashTable::RowsBy PerfectAggregateHashTable::FindStates(
  DataChunk& groups, ClusteredAggr& clustered,
  const optional_ptr<const irs::SlotLimit> limit) {
  const auto count = groups.size();
  FlatVector::SetSize(addresses, count);
  if (FindDictionaryGroups(groups)) {
    return FindDictionaryStates(DictionaryVector::SelVector(groups.data[0]),
                                count, clustered)
             ? RowsBy::RUN
             : RowsBy::ROW;
  }
  FindGroupIds(groups, count);
  const std::span ids{FlatVector::GetData<uint64_t>(addresses), count};
  if (!clustered_state.TryBuildCounts(clustered, ids, total_groups)) {
    if (limit && !limit->ReachesAnyOf(ids)) {
      new_group_count = 0;
      return RowsBy::NOTHING;
    }
    if (!clustered_state.TryBuild(clustered, ids.data(), count)) {
      FindGroupStates(count);
      return RowsBy::ROW;
    }
  }
  idx_t new_count = 0;
  clustered.InitializeStates(
    [&](uint64_t gid) { return SetGroup(gid, new_count); });
  InitializeNewStates(new_count);
  if (!clustered_state.all_clustered) {
    GroupsToStates(count);
  }
  return RowsBy::RUN;
}

bool PerfectAggregateHashTable::AddRuns(RowOperationsState& row_state,
                                        DataChunk& groups, DataChunk& payload) {
  const auto count = groups.size();
  if (count <= ValidityMask::BITS_PER_VALUE ||
      !runs.Find(groups, count / ClusteredAggr::RUNLENGTH_THRESHOLD, true)) {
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
  RowOperations::UpdateAggregates(row_state, layout_ptr->GetAggregates(),
                                  &filter_set, addresses, payload, clustered,
                                  clustered_state.all_clustered);
  return true;
}

void PerfectAggregateHashTable::AddDistinctGroups(DataChunk& groups) {
  static constexpr idx_t ROWS_PER_RUN = 2;
  if (FindDictionaryGroups(groups)) {
    const auto found =
      dictionary_entries.Add(DictionaryVector::SelVector(groups.data[0]), 0,
                             groups.size(), new_groups);
    idx_t new_count = 0;
    for (idx_t i = 0; i < found; i++) {
      SetGroup(GroupOfEntry(new_groups.get_index_unsafe(i), new_count),
               new_count);
    }
    InitializeNewStates(new_count);
    return;
  }
  auto count = groups.size();
  const sel_t* rows = nullptr;
  if (groups.AllConstant()) {
    count = std::min<idx_t>(count, 1);
  } else if (total_groups > irs::SeenIds::kWordIds &&
             runs.Find(groups, count / ROWS_PER_RUN)) {
    count = runs.count;
    rows = runs.starts.data();
  }
  FindGroupIds(groups, count, rows);
  AddGroups(count);
}

void PerfectAggregateHashTable::AddChunk(
  DataChunk& groups, DataChunk& payload,
  const optional_ptr<const irs::SlotLimit> limit) {
  if (layout_ptr->GetAggregates().empty()) {
    AddDistinctGroups(groups);
    return;
  }
  RowOperationsState row_state(*aggregate_allocator);
  if (groups.size() > 1 && groups.AllConstant()) {
    FindGroupIds(groups, 1);
    FindGroupStates(1);
    UpdateOneGroup(row_state, FlatVector::GetData<uintptr_t>(addresses)[0],
                   groups.size(), payload, clustered_state.all_clustered);
    return;
  }
  if (AddRuns(row_state, groups, payload)) {
    return;
  }
  ClusteredAggr clustered;
  const auto rows_by = FindStates(groups, clustered, limit);
  if (rows_by == RowsBy::NOTHING) {
    return;
  }
  const bool by_runs = rows_by == RowsBy::RUN;
  RowOperations::UpdateAggregates(
    row_state, layout_ptr->GetAggregates(), &filter_set, addresses, payload,
    by_runs ? &clustered : nullptr, by_runs && clustered_state.all_clustered);
}

void PerfectAggregateHashTable::CombineGroups(
  const PerfectAggregateHashTable& other, const idx_t begin, const idx_t end,
  ArenaAllocator& arena) {
  D_ASSERT(total_groups == other.total_groups);
  D_ASSERT(tuple_size == other.tuple_size);
  if (layout_ptr->GetAggregates().empty()) {
    seen_groups.Merge(other.seen_groups, begin, end);
    return;
  }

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
  other.seen_groups.VisitWhile(
    std::max(begin, other.first_group), std::min(end, other.end_group),
    [&](idx_t group) {
      const auto target = data + group * tuple_size;
      sources[combine_count] = other.data + group * tuple_size;
      targets[combine_count] = target;
      combine_count++;
      created[new_count] = target;
      new_count += !seen_groups.Has(group);
      if (combine_count == STANDARD_VECTOR_SIZE) {
        combine();
      }
      return true;
    });
  combine();
  seen_groups.Merge(other.seen_groups, begin, end);
}

void PerfectAggregateHashTable::TakeAllocator(
  PerfectAggregateHashTable& other) {
  // FIXME: after moving the arena allocator, we currently have to ensure that
  // the pointer is not nullptr, because the
  // FIXME: Destroy()-function of the hash table expects an allocator in some
  // cases (e.g., for sorted aggregates)
  stored_allocators.push_back(std::move(other.aggregate_allocator));
  stored_allocators.append_range(
    std::views::as_rvalue(other.stored_allocators));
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
  irs::Resolve<PerfectHashBudget::KeyTypes>(
    result.GetType().InternalType(), [&]<typename T> {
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
  scan_position = seen_groups.VisitWhile(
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
  auto shift = PerfectHashBudget::Bits(keys);
  for (idx_t i = 0; i < keys.size(); i++) {
    shift -= keys[i].bits;
    ReconstructGroupVector(group_values, keys[i].least, keys[i].bits, shift,
                           entry_count, result.data[i]);
  }
  // then construct the payloads
  RowOperationsState row_state(*aggregate_allocator);
  RowOperations::FinalizeStates(row_state, *layout_ptr, addresses, result,
                                keys.size());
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
  seen_groups.VisitWhile(first_group, end_group, [&](idx_t group) {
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
