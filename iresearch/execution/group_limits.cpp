////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/execution/group_limits.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <bit>
#include <functional>
#include <memory>
#include <numeric>
#include <utility>

#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/planner/bound_result_modifier.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/math_utils.hpp"

namespace irs {
namespace {

using duckdb::FlatVector;

constexpr size_t kSharedStep = 64;
constexpr size_t kBatchesPerLimit = 8;
constexpr size_t kLeastCountedRows = 32;
constexpr size_t kLeastCountedWords = 64;
constexpr size_t kSampledGroups = 256;

std::vector<duckdb::BoundOrderByNode> OrdersByColumn(
  std::span<const duckdb::LogicalType> types,
  std::span<const duckdb::OrderModifiers> modifiers) {
  std::vector<duckdb::BoundOrderByNode> orders;
  orders.reserve(types.size());
  for (size_t i = 0; i < types.size(); ++i) {
    orders.emplace_back(
      modifiers[i].order_type, modifiers[i].null_type,
      std::make_unique<duckdb::BoundReferenceExpression>(types[i], i));
  }
  return orders;
}

std::vector<duckdb::column_t> BoundColumns(const duckdb::GroupLimit& limit,
                                           size_t group_count) {
  if (limit.by_hash) {
    return {group_count};
  }
  if (!limit.RanksByAggregate(group_count)) {
    return limit.KeyColumns(group_count);
  }
  const auto end = absl::c_find_if(
    limit.columns, [&](duckdb::idx_t column) { return column >= group_count; });
  return {limit.columns.begin(), end};
}

KeyedRows KeysOf(std::span<const duckdb::LogicalType> group_types,
                 std::span<const duckdb::column_t> columns,
                 const std::vector<duckdb::OrderModifiers>& modifiers,
                 std::span<const duckdb::LogicalType> beside) {
  std::vector<duckdb::LogicalType> types;
  types.reserve(columns.size() + beside.size());
  for (const auto column : columns) {
    types.push_back(column < group_types.size() ? group_types[column]
                                                : duckdb::LogicalType::HASH);
  }
  const auto orders = OrdersByColumn(types, modifiers);
  std::vector<duckdb::idx_t> output(beside.size());
  absl::c_iota(output, columns.size());
  types.insert(types.end(), beside.begin(), beside.end());
  return {orders, types, output, KeyedRows::Texts::Whole};
}

void GatherKeys(const GroupBound& bound,
                const duckdb::TupleDataCollection& groups, duckdb::Vector& rows,
                size_t count, duckdb::DataChunk& keys) {
  const auto& all = *FlatVector::IncrementalSelectionVector();
  keys.Reset();
  for (size_t i = 0; i < bound.columns.size(); ++i) {
    groups.Gather(rows, all, count, bound.columns[i], keys.data[i], all,
                  nullptr);
  }
  keys.SetChildCardinality(count);
}

void AddAll(auto& groups, size_t count, const auto& hash_of, const auto& use) {
  const auto expect = [&](size_t begin) {
    const size_t end = std::min(begin + kSharedStep, count);
    for (size_t i = begin; i < end; ++i) {
      groups.Expect(hash_of(i));
    }
  };
  expect(0);
  for (size_t begin = 0; begin < count; begin += kSharedStep) {
    expect(begin + kSharedStep);
    const size_t end = std::min(begin + kSharedStep, count);
    const bool is_open = groups.StartAdding();
    size_t added = 0;
    for (size_t i = begin; i < end; ++i) {
      const auto answer = groups.Add(hash_of(i), is_open);
      added += answer == LimitedGroups::Answer::Added;
      use(i, answer);
    }
    if (is_open) {
      groups.StopAdding(added);
    }
  }
}

size_t AddAndShare(duckdb::GroupedAggregateHashTable& table,
                   duckdb::DataChunk& groups, duckdb::DataChunk& payload,
                   const std::vector<duckdb::idx_t>& filter, auto& shared) {
  table.KeepNewRows(true);
  const size_t added = table.AddChunk(groups, payload, filter);
  const auto rows = table.NewRows();
  AddAll(
    shared, rows.size(), [&](size_t i) { return table.HashOf(rows[i]); },
    [](size_t, LimitedGroups::Answer) {});
  table.ForgetNewRows();
  return added;
}

duckdb::Vector& SelectedHashes(duckdb::Vector& hashes, size_t size,
                               const duckdb::SelectionVector& sel, size_t count,
                               duckdb::Vector& selected) {
  if (count == size) {
    return hashes;
  }
  const auto* const from = FlatVector::GetData<duckdb::hash_t>(hashes);
  auto* const to = FlatVector::GetDataMutable<duckdb::hash_t>(selected);
  for (size_t i = 0; i < count; ++i) {
    to[i] = from[sel.get_index(i)];
  }
  FlatVector::SetSize(selected, count);
  return selected;
}

void VisitVectors(std::span<duckdb::data_ptr_t> rows, const auto& visit) {
  for (size_t begin = 0; begin < rows.size(); begin += STANDARD_VECTOR_SIZE) {
    const size_t count =
      std::min<size_t>(rows.size() - begin, STANDARD_VECTOR_SIZE);
    duckdb::Vector locations{duckdb::LogicalType::POINTER,
                             duckdb::data_ptr_cast(&rows[begin]), count};
    visit(begin, count, locations);
  }
}

}  // namespace

KeyedRows PointersByKeys(std::span<const duckdb::LogicalType> key_types,
                         std::span<const duckdb::OrderModifiers> modifiers) {
  std::vector<duckdb::LogicalType> types{key_types.begin(), key_types.end()};
  types.push_back(duckdb::LogicalType::POINTER);
  const std::array<duckdb::idx_t, 1> pointers{key_types.size()};
  return {OrdersByColumn(key_types, modifiers), types, pointers,
          KeyedRows::Texts::Whole};
}

std::vector<duckdb::data_ptr_t> SortedPointers(const KeyedRows& columns,
                                               TopNRows& top) {
  const auto order = top.Sort();
  std::vector<duckdb::data_ptr_t> sorted;
  if (order.empty()) {
    return sorted;
  }
  const auto* const pointers = FlatVector::GetData<duckdb::data_ptr_t>(
    top.Rows().data[columns.Output()[0]]);
  sorted.reserve(order.size());
  for (const auto row : order) {
    sorted.push_back(pointers[row]);
  }
  return sorted;
}

SlotLimit::SlotLimit(size_t slots, size_t limit, Key key,
                     std::shared_ptr<duckdb::DynamicFilterData> filter)
  : _limit{limit},
    _key{std::move(key)},
    _values{(size_t{1} << _key.bits) - 1},
    _filter{std::move(filter)},
    _found{std::make_unique<std::atomic<uint64_t>[]>(
      math::DivCeil64(slots, kWordBits))},
    _groups_at{std::make_unique<std::atomic<uint32_t>[]>(_values + 1)},
    _groups_in_block{std::make_unique<std::atomic<uint32_t>[]>(
      _values / kRanksPerBlock + 1)},
    _last{_values},
    _groups_at_next_look{limit} {
  SDB_ASSERT(limit != 0);
}

size_t SlotLimit::RankOf(size_t slot) const {
  const size_t key = (slot >> _key.shift) & _values;
  if (key == 0) {
    return NullsFirst() ? 0 : _values;
  }
  return (Falls() ? _values - key : key - 1) + NullsFirst();
}

size_t SlotLimit::KeyAt(size_t rank) const {
  if (rank == (NullsFirst() ? 0 : _values)) {
    return 0;
  }
  const size_t value = rank - NullsFirst();
  return Falls() ? _values - value : value + 1;
}

duckdb::Value SlotLimit::ValueOf(size_t key) const {
  const auto& type = _key.least.type();
  const size_t steps = key - 1;
  if (type.id() == duckdb::LogicalTypeId::UBIGINT) {
    return duckdb::Value::UBIGINT(duckdb::UBigIntValue::Get(_key.least) +
                                  steps);
  }
  const auto least = duckdb::IntegralValue::Get(_key.least);
  return duckdb::Value::Numeric(
    type, duckdb::Hugeint::Cast<int64_t>(least) + static_cast<int64_t>(steps));
}

void SlotLimit::Add(std::span<const duckdb::sel_t> slots) {
  constexpr size_t kLooksPerLimit = 16;
  size_t added = 0;
  for (const duckdb::sel_t slot : slots) {
    if (!Reaches(slot) || IsFound(slot)) {
      continue;
    }
    const uint64_t bit = uint64_t{1} << (slot % kWordBits);
    const uint64_t before =
      _found[slot / kWordBits].fetch_or(bit, std::memory_order_relaxed);
    if ((before & bit) == 0) {
      const size_t rank = RankOf(slot);
      _groups_at[rank].fetch_add(1, std::memory_order_relaxed);
      _groups_in_block[rank / kRanksPerBlock].fetch_add(
        1, std::memory_order_relaxed);
      ++added;
    }
  }
  if (added == 0) {
    return;
  }
  _groups.fetch_add(added);
  while (_groups.load() >= _groups_at_next_look.load() &&
         !_is_looking.exchange(true)) {
    _groups_at_next_look.store(_groups.load() +
                               std::max<size_t>(_limit / kLooksPerLimit, 1));
    Tighten();
    _is_looking.store(false);
  }
}

void SlotLimit::Tighten() {
  const size_t last = _last.load(std::memory_order_relaxed);
  size_t groups = 0;
  size_t rank = 0;
  for (; rank + kRanksPerBlock <= last; rank += kRanksPerBlock) {
    const size_t with_block =
      groups +
      _groups_in_block[rank / kRanksPerBlock].load(std::memory_order_relaxed);
    if (with_block >= _limit) {
      break;
    }
    groups = with_block;
  }
  for (; rank < last; ++rank) {
    groups += _groups_at[rank].load(std::memory_order_relaxed);
    if (groups < _limit) {
      continue;
    }
    _last.store(rank, std::memory_order_relaxed);
    if (const size_t key = KeyAt(rank)) {
      _filter->SetValue(ValueOf(key));
    }
    return;
  }
}

CountedGroups::CountedGroups(duckdb::Allocator& allocator, size_t most)
  : LimitedGroups{most},
    _mask{std::bit_ceil(std::max(most / 4, kLeastCountedWords)) - 1},
    _data{allocator.TryAllocateHuge((_mask + 1) * sizeof(Word))},
    _words{reinterpret_cast<Word*>(_data.get())} {
  std::uninitialized_value_construct_n(_words, _mask + 1);
}

void CountedGroups::Expect(duckdb::hash_t hash) const {
  __builtin_prefetch(&_words[(hash >> 6) & _mask], 1);
}

CountedGroups::Answer CountedGroups::Add(duckdb::hash_t hash, bool is_open) {
  auto& word = _words[(hash >> 6) & _mask];
  const uint64_t bit = uint64_t{1} << (hash & 63);
  const bool is_final = !is_open && IsFinal();
  if ((word.load(std::memory_order_relaxed) & bit) != 0) {
    return Answer::Known;
  }
  if (is_final) {
    return Answer::Refused;
  }
  if ((word.fetch_or(bit, std::memory_order_relaxed) & bit) != 0) {
    return Answer::Known;
  }
  return is_open ? Answer::Added : Answer::Refused;
}

SharedGroups::SharedGroups(duckdb::Allocator& allocator, size_t most,
                           size_t threads)
  : LimitedGroups{most},
    _mask{std::bit_ceil(4 * MostGroups(most, threads)) - 1},
    _data{allocator.TryAllocateHuge((_mask + 1) * sizeof(Slot))},
    _slots{reinterpret_cast<Slot*>(_data.get())} {
  std::uninitialized_value_construct_n(_slots, _mask + 1);
}

size_t SharedGroups::MostGroups(size_t most, size_t threads) {
  return most + kSharedStep * threads;
}

void SharedGroups::Expect(duckdb::hash_t hash) const {
  __builtin_prefetch(&_slots[hash & _mask]);
}

SharedGroups::Answer SharedGroups::Add(duckdb::hash_t hash, bool is_open) {
  const uint16_t tag = TagOf(hash);
  for (size_t i = hash & _mask;; i = (i + 1) & _mask) {
    uint16_t held = _slots[i].load(std::memory_order_relaxed);
    if (held == kFree &&
        _slots[i].compare_exchange_strong(held, is_open ? tag : kRefused,
                                          std::memory_order_relaxed)) {
      return is_open ? Answer::Added : Answer::Refused;
    }
    if (held == tag) {
      return Answer::Known;
    }
    if (held == kRefused) {
      return Answer::Refused;
    }
  }
}

size_t SharedGroups::SelectKnown(std::span<const duckdb::hash_t> hashes,
                                 duckdb::SelectionVector& sel) const {
  SDB_ASSERT(hashes.size() <= STANDARD_VECTOR_SIZE);
  std::array<uint16_t, STANDARD_VECTOR_SIZE> rows;
  std::array<uint16_t, STANDARD_VECTOR_SIZE> held;
  const auto slot_at = [&](size_t i) {
    return _slots[i & _mask].load(std::memory_order_relaxed);
  };
  size_t count = 0;
  for (size_t row = 0; row < hashes.size(); ++row) {
    const uint16_t slot = slot_at(hashes[row]);
    rows[count] = static_cast<uint16_t>(row);
    held[count] = slot;
    count += IsGroup(slot);
  }
  std::array<uint16_t, STANDARD_VECTOR_SIZE> others;
  size_t left = 0;
  for (size_t i = 0; i < count; ++i) {
    others[left] = static_cast<uint16_t>(i);
    left += held[i] != TagOf(hashes[rows[i]]);
  }
  for (size_t step = 1; left != 0; ++step) {
    const std::span probed = std::span{others}.first(std::exchange(left, 0));
    for (const uint16_t i : probed) {
      const auto hash = hashes[rows[i]];
      const uint16_t slot = slot_at(hash + step);
      held[i] = slot;
      others[left] = i;
      left += IsGroup(slot) && slot != TagOf(hash);
    }
  }
  size_t known = 0;
  for (size_t i = 0; i < count; ++i) {
    sel.set_index(known, rows[i]);
    known += IsGroup(held[i]);
  }
  return known;
}

CountingRound::CountingRound(duckdb::Allocator& allocator, size_t limit,
                             duckdb::SortKeyBoundary& boundary)
  : _allocator{allocator},
    _few{allocator, 2 * limit + 4 * kLeastCountedWords},
    _rows{limit, boundary} {}

void CountingRound::MarkNew(std::span<const duckdb::hash_t> hashes,
                            std::span<uint8_t> is_new,
                            std::vector<size_t>& refused) {
  using Answer = LimitedGroups::Answer;
  refused.clear();
  AddAll(
    _few, hashes.size(), [&](size_t i) { return hashes[i]; },
    [&](size_t i, Answer answer) {
      is_new[i] = answer == Answer::Added;
      if (answer == Answer::Refused) {
        refused.push_back(i);
      }
    });
  if (refused.empty()) {
    return;
  }
  absl::call_once(_needs_more,
                  [&] { _more.emplace(_allocator, 4 * _few.Most()); });
  bool is_full = false;
  AddAll(
    *_more, refused.size(), [&](size_t i) { return hashes[refused[i]]; },
    [&](size_t i, Answer answer) {
      is_new[refused[i]] = answer == Answer::Added;
      is_full |= answer == Answer::Refused;
    });
  if (is_full) {
    _is_full.store(true, std::memory_order_relaxed);
  }
}

KnownGroups::Round KnownGroups::RoundAfter(const Round& last) {
  const absl::MutexLock guard{_mutex};
  if (_newest == last) {
    _newest = std::make_shared<CountingRound>(_allocator, _limit, _boundary);
  }
  return _newest;
}

void KnownGroups::Reset() {
  const absl::MutexLock guard{_mutex};
  _newest.reset();
}

void GroupCounter::Count(std::span<const duckdb::hash_t> hashes,
                         std::span<const SortedBatch::Quantile> quantiles) {
  while (!_round || _round->IsFull()) {
    _round = _known.RoundAfter(_round);
    _points.clear();
  }
  _is_new.resize(hashes.size());
  _round->MarkNew(hashes, _is_new, _refused);
  auto begin = _is_new.cbegin();
  for (const auto& [key, row] : quantiles) {
    const auto end = _is_new.cbegin() + row + 1;
    if (const size_t groups = std::accumulate(begin, end, size_t{0})) {
      _points.push_back({key, groups});
    }
    begin = end;
  }
  _round->Add(_points);
}

GroupSample::GroupSample(duckdb::Allocator& allocator, size_t groups)
  : _step{std::bit_floor(std::max<size_t>(groups / kSampledGroups, 1))},
    _wanted{(groups - groups / 8) / _step},
    _found{allocator, 2 * groups / _step} {}

void GroupSample::Add(std::span<const duckdb::hash_t> hashes) {
  while (!hashes.empty() && !HasAll()) {
    const auto some = hashes.first(std::min(hashes.size(), kSharedStep));
    size_t added = 0;
    for (const auto hash : some) {
      if (((hash >> 32) & (_step - 1)) == 0) {
        added += _found.Add(hash, true) == LimitedGroups::Answer::Added;
      }
    }
    _found.Count(added);
    hashes = hashes.subspan(some.size());
  }
}

bool KnownRanges::Take(const std::string& first, const std::string& end,
                       const std::optional<std::string>& bound) {
  SDB_ASSERT(first < end);
  const absl::MutexLock guard{_mutex};
  while (bound && !_first_by_end.empty() &&
         std::prev(_first_by_end.end())->second > *bound) {
    _first_by_end.erase(std::prev(_first_by_end.end()));
  }
  const auto next = _first_by_end.upper_bound(first);
  if (next != _first_by_end.end() && next->second < end) {
    return false;
  }
  _first_by_end.try_emplace(next, end, first);
  return true;
}

void KnownRanges::Reset() {
  const absl::MutexLock guard{_mutex};
  _first_by_end.clear();
}

GroupBound::GroupBound(duckdb::Allocator& allocator,
                       std::span<const duckdb::LogicalType> group_types,
                       const duckdb::GroupLimit& group_limit)
  : is_by_hash{group_limit.by_hash},
    columns{BoundColumns(group_limit, group_types.size())},
    limit{group_limit.limit.GetIndex()},
    keys{KeysOf(group_types, columns, group_limit.KeyOrder(columns.size()),
                {})},
    keys_of_rows{KeysOf(group_types, columns,
                        group_limit.KeyOrder(columns.size()),
                        std::array{duckdb::LogicalType{
                          duckdb::LogicalTypeId::POINTER}})},
    boundary{keys.OrderTypes()[0], keys.OrderModifiers()[0],
             group_limit.filter},
    rows_in_ranges{limit, boundary},
    known_groups{allocator, limit, boundary},
    sample{std::make_unique<GroupSample>(allocator, limit)},
    _allocator{allocator} {}

bool GroupBound::Contains(const std::string& key) const {
  const auto last = boundary.Key().Newest();
  return !last || key <= *last;
}

void GroupBound::Reset() {
  boundary.Reset();
  ranges.Reset();
  rows_in_ranges.Reset();
  known_groups.Reset();
  sample = std::make_unique<GroupSample>(_allocator, limit);
}

GroupBoundFilter::GroupBoundFilter(duckdb::Allocator& allocator,
                                   const GroupBound& bound)
  : _allocator{allocator},
    _bound{bound},
    _filter{allocator, bound.keys.OrderTypes(), bound.keys.OrderModifiers()} {}

size_t GroupBoundFilter::Select(duckdb::DataChunk& keys,
                                duckdb::SelectionVector& sel) {
  if (!_bound.boundary.Key().HasValue()) {
    return keys.size();
  }
  return _filter.Select(_bound.boundary, keys, true, sel);
}

size_t GroupBoundFilter::Select(const duckdb::TupleDataCollection& groups,
                                duckdb::Vector& rows, size_t count,
                                duckdb::SelectionVector& sel) {
  if (!_bound.boundary.Key().HasValue()) {
    return count;
  }
  if (_gathered.ColumnCount() == 0) {
    _gathered.Initialize(_allocator, _bound.keys.OrderTypes());
  }
  GatherKeys(_bound, groups, rows, count, _gathered);
  return _filter.Select(_bound.boundary, _gathered, true, sel);
}

void GroupBoundFilter::Keep(const duckdb::TupleDataCollection& groups,
                            std::vector<duckdb::data_ptr_t>& rows) {
  duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
  std::array<duckdb::data_ptr_t, STANDARD_VECTOR_SIZE> selected;
  size_t kept = 0;
  VisitVectors(
    rows, [&](size_t begin, size_t count, duckdb::Vector& locations) {
      const size_t size = Select(groups, locations, count, sel);
      if (size != count) {
        for (size_t i = 0; i < size; ++i) {
          selected[i] = rows[begin + sel.get_index(i)];
        }
        std::copy_n(selected.begin(), size, rows.begin() + kept);
      } else if (kept != begin) {
        std::copy_n(rows.begin() + begin, count, rows.begin() + kept);
      }
      kept += size;
    });
  rows.resize(kept);
}

double GroupBoundFilter::KeptPart(
  const duckdb::GroupedAggregateHashTable& table) {
  constexpr size_t kSampled = 256;
  std::vector<duckdb::data_ptr_t> rows(kSampled);
  const size_t sampled = table.GroupRows(rows.data(), rows.size());
  rows.resize(sampled);
  Keep(*table.GetPartitionedData().GetPartitions()[0], rows);
  return static_cast<double>(rows.size()) / static_cast<double>(sampled);
}

std::vector<duckdb::data_ptr_t> GroupBoundFilter::RowsOf(
  duckdb::GroupedAggregateHashTable& table) {
  auto rows = table.AllRows();
  Keep(*table.GetPartitionedData().GetPartitions()[0], rows);
  return rows;
}

std::vector<duckdb::data_ptr_t> FirstRows(
  duckdb::ClientContext& context, const GroupBound& bound,
  const duckdb::TupleDataCollection& groups,
  std::span<duckdb::data_ptr_t> rows) {
  std::vector<duckdb::data_ptr_t> first;
  if (rows.empty()) {
    return first;
  }
  auto& allocator = duckdb::BufferAllocator::Get(context);
  duckdb::DataChunk keys;
  keys.Initialize(allocator, bound.keys.OrderTypes());
  duckdb::DataChunk keyed;
  bound.keys.Initialize(allocator, keyed);
  duckdb::DataChunk all;
  all.Initialize(allocator, bound.keys.Types(),
                 duckdb::NextPowerOfTwo(
                   std::max<size_t>(rows.size(), STANDARD_VECTOR_SIZE)));
  VisitVectors(rows, [&](size_t, size_t count, duckdb::Vector& locations) {
    context.InterruptCheck();
    GatherKeys(bound, groups, locations, count, keys);
    bound.keys.Fill(keys, keys, keyed);
    all.Append(keyed);
  });
  const auto sorted = BatchSorter{bound.keys, bound.limit}.Sort(
    all, 0, 1, [&] { context.InterruptCheck(); });
  first.reserve(sorted.rows.size());
  for (const auto row : sorted.rows) {
    first.push_back(rows[row]);
  }
  return first;
}

void SelectedGroups::Slice(const duckdb::DataChunk& groups,
                           const duckdb::DataChunk& payload,
                           const duckdb::SelectionVector& sel, size_t count) {
  if (_groups.ColumnCount() == 0) {
    _groups.InitializeEmpty(groups.GetTypes());
    _payload.InitializeEmpty(payload.GetTypes());
  }
  _groups.Slice(groups, sel, count);
  _payload.Slice(payload, sel, count);
}

size_t SelectedGroups::AddTo(duckdb::GroupedAggregateHashTable& table,
                             duckdb::DataChunk& groups,
                             duckdb::DataChunk& payload,
                             const std::vector<duckdb::idx_t>& filter,
                             const duckdb::SelectionVector& sel, size_t count) {
  if (count == groups.size()) {
    return table.AddChunk(groups, payload, filter);
  }
  Slice(groups, payload, sel, count);
  return table.AddChunk(_groups, _payload, filter);
}

size_t SelectedGroups::AddTo(duckdb::GroupedAggregateHashTable& table,
                             duckdb::DataChunk& groups,
                             duckdb::Vector& selected_hashes,
                             duckdb::DataChunk& payload,
                             const std::vector<duckdb::idx_t>& filter,
                             const duckdb::SelectionVector& sel, size_t count) {
  if (count == groups.size()) {
    return table.AddChunk(groups, selected_hashes, payload, filter);
  }
  Slice(groups, payload, sel, count);
  return table.AddChunk(_groups, selected_hashes, _payload, filter);
}

BoundedGroups::BoundedGroups(duckdb::Allocator& allocator, GroupBound& bound,
                             size_t threads)
  : _allocator{allocator},
    _bound{bound},
    _own_rows{bound.limit, bound.boundary},
    _counter{bound.known_groups},
    _filter{allocator, bound},
    _batch_rows{std::clamp<size_t>(bound.limit / kBatchesPerLimit, 1,
                                   STANDARD_VECTOR_SIZE)},
    _counted_rows{
      std::max({4 * bound.limit / threads, _batch_rows, kLeastCountedRows})},
    _sorter{bound.keys, bound.limit} {
  _keys.InitializeEmpty(bound.keys.OrderTypes());
  auto types = bound.keys.OrderTypes();
  types.push_back(duckdb::LogicalType::POINTER);
  _gathered.Initialize(allocator, types);
  bound.keys.Initialize(allocator, _keyed);
  if (bound.is_by_hash) {
    StartCounting(Counting::ByHash);
  } else if (threads == 1) {
    _own.emplace(allocator, bound.keys_of_rows, threads, _own_rows);
  } else {
    StartCounting(Counting::InRanges);
  }
}

void BoundedGroups::StartCounting(Counting counting) {
  _counting = counting;
  _batch.Initialize(_allocator, _bound.keys.Types(), 2 * STANDARD_VECTOR_SIZE);
}

void BoundedGroups::ReadKeys(duckdb::DataChunk& groups) {
  if (!_bound.is_by_hash) {
    _keys.ReferenceColumns(groups, _bound.columns);
    return;
  }
  groups.Hash(_group_hashes);
  _group_hashes.Flatten();
  _keys.data[0].Reference(_group_hashes);
  _keys.SetChildCardinality(groups.size());
}

size_t BoundedGroups::Select(duckdb::DataChunk& groups) {
  const bool narrows = _narrows && groups.size() > 2 * _bound.limit;
  _has_keys = narrows || _bound.boundary.Key().HasValue();
  if (!_has_keys) {
    return groups.size();
  }
  ReadKeys(groups);
  const size_t count = _filter.Select(_keys, _sel);
  if (!narrows || count <= 2 * _bound.limit) {
    return count;
  }
  const size_t left = Narrow(count);
  _narrows = 2 * left <= count;
  return left;
}

void BoundedGroups::AddTo(duckdb::GroupedAggregateHashTable& table,
                          duckdb::DataChunk& groups, duckdb::DataChunk& payload,
                          const std::vector<duckdb::idx_t>& filter,
                          size_t count) {
  table.KeepNewRows(true);
  size_t created;
  if (_bound.is_by_hash && _has_keys) {
    auto& hashes = SelectedHashes(_group_hashes, groups.size(), _sel, count,
                                  _selected_hashes);
    created =
      _selected.AddTo(table, groups, hashes, payload, filter, _sel, count);
  } else {
    created = _selected.AddTo(table, groups, payload, filter, _sel, count);
  }
  if (created == 0) {
    return;
  }
  _narrows |= created > 2 * _bound.limit;
  _offered += created * STANDARD_VECTOR_SIZE / count;
  Sample(table, created);
  const size_t held = table.Count();
  const bool reaches_limit = held >= _bound.limit &&
                             held < _bound.limit + created &&
                             !table.SkipsLookups();
  if (reaches_limit || HasEnoughNewGroups(table)) {
    ReadNewGroups(table);
  }
  if (reaches_limit && !_own && _knows_last_key) {
    _bound.boundary.Update(duckdb::string_t{_last_key});
  }
}

size_t BoundedGroups::Narrow(size_t count) {
  constexpr size_t kBits = 64;
  const bool is_whole = count == _keys.size();
  if (!is_whole) {
    _keys.Slice(_sel, count);
  }
  _bound.keys.Fill(_keys, _keys, _keyed);
  const auto first = _sorter.RowsOfFirstGroups(_keyed);
  if (first.size() == count) {
    return count;
  }
  _bound.boundary.Update(
    duckdb::string_t{_bound.keys.SortKeyOf(_keyed, first.back().row)});
  std::array<uint64_t, STANDARD_VECTOR_SIZE / kBits> is_first{};
  for (const auto& item : first) {
    is_first[item.row / kBits] |= uint64_t{1} << (item.row % kBits);
  }
  return _sel.SelectMask(is_first.data(), count, is_whole ? nullptr : &_sel);
}

void BoundedGroups::Sample(duckdb::GroupedAggregateHashTable& table,
                           size_t created) {
  if (_own || _bound.sample->HasAll()) {
    return;
  }
  _hashes.clear();
  for (const auto* const row : table.NewRows().last(created)) {
    _hashes.push_back(table.HashOf(row));
  }
  _bound.sample->Add(_hashes);
}

bool BoundedGroups::HasEnoughNewGroups(
  duckdb::GroupedAggregateHashTable& table) const {
  constexpr size_t kLeastWithoutDrops = STANDARD_VECTOR_SIZE / 2;
  const size_t rows = table.NewRows().size();
  if (table.Count() < _bound.limit) {
    const bool may_have_bound =
      !_own && (_counting == Counting::InRanges || _bound.sample->HasAll());
    return may_have_bound && rows >= _batch_rows;
  }
  const bool drops_rows = 4 * rows <= 3 * _offered;
  return rows >=
         (drops_rows ? _batch_rows : std::max(_batch_rows, kLeastWithoutDrops));
}

void BoundedGroups::ReadNewGroups(duckdb::GroupedAggregateHashTable& table) {
  if (table.NewRows().empty()) {
    return;
  }
  const auto counting = _counting;
  if (_own) {
    const size_t rows = table.NewRows().size();
    _own->Expect(rows);
    _own->CountDropped(_offered - std::min(_offered, rows));
    VisitKeys(table, [&](const duckdb::Vector& rows) {
      _gathered.data.back().Reference(rows);
      _own->Add(_gathered, _gathered);
    });
  } else {
    Count(SortNewGroups(table, BatchSorter::kQuantiles));
  }
  table.ForgetNewRows();
  _offered = 0;
  if (_counting != counting) {
    table.RenewRows();
  }
}

template<typename Use>
void BoundedGroups::VisitKeys(duckdb::GroupedAggregateHashTable& table,
                              Use use) {
  const auto& groups = *table.GetPartitionedData().GetPartitions()[0];
  VisitVectors(table.NewRows(),
               [&](size_t, size_t count, duckdb::Vector& locations) {
                 GatherKeys(_bound, groups, locations, count, _gathered);
                 use(locations);
               });
}

SortedBatch BoundedGroups::SortNewGroups(
  duckdb::GroupedAggregateHashTable& table, size_t quantiles) {
  const auto rows = table.NewRows();
  _may_repeat = table.SkipsLookups() || rows.size() > table.Count();
  _hashes.resize(rows.size());
  for (size_t i = 0; i < rows.size(); ++i) {
    _hashes[i] = table.HashOf(rows[i]);
  }
  _batch.Reset();
  VisitKeys(table, [&](const duckdb::Vector&) {
    _bound.keys.Fill(_gathered, _gathered, _keyed);
    _batch.Append(_keyed, duckdb::VectorAppendMode::ALLOW_RESIZE);
  });
  auto batch = _sorter.Sort(_batch, 0, quantiles);
  NoteKeys(batch);
  return batch;
}

void BoundedGroups::Count(const SortedBatch& batch) {
  if (!batch.bound.empty() && !_may_repeat) {
    _bound.boundary.Update(duckdb::string_t{batch.bound});
  }
  if (_counting == Counting::ByHash || !CountInRange(batch)) {
    CountByHash(batch);
  }
}

size_t BoundedGroups::DistinctGroups(std::span<const duckdb::sel_t> rows) {
  constexpr size_t kBitsPerRow = 32;
  constexpr size_t kBits = 64;
  if (!_may_repeat) {
    return rows.size();
  }
  _seen.assign(std::bit_ceil(rows.size() * kBitsPerRow / kBits), 0);
  const size_t mask = _seen.size() - 1;
  size_t groups = 0;
  for (const auto row : rows) {
    const auto hash = _hashes[row];
    uint64_t& word = _seen[(hash >> 6) & mask];
    const uint64_t bit = uint64_t{1} << (hash % kBits);
    groups += (word & bit) == 0;
    word |= bit;
  }
  return groups;
}

bool BoundedGroups::CountInRange(const SortedBatch& batch) {
  if (batch.rows_before_last_key == 0) {
    return false;
  }
  const size_t groups =
    DistinctGroups(std::span{batch.rows}.first(batch.rows_before_last_key));
  const auto& end = batch.quantiles.back().key;
  if (!_bound.ranges.Take(batch.quantiles.front().key, end,
                          _bound.boundary.Key().Newest())) {
    _groups_outside += groups;
    if (_groups_outside > _groups_in_ranges) {
      _counting = Counting::ByHash;
    }
    return false;
  }
  _groups_in_ranges += groups;
  _points_in_ranges.push_back({end, groups});
  _bound.rows_in_ranges.Add(_points_in_ranges);
  return true;
}

void BoundedGroups::CountByHash(const SortedBatch& batch) {
  using Quantile = SortedBatch::Quantile;
  auto quantiles = std::span{batch.quantiles};
  if (const auto enough =
        std::ranges::lower_bound(quantiles, _counted_rows, {}, &Quantile::row);
      enough != quantiles.end()) {
    quantiles = {quantiles.begin(), enough + 1};
  }
  if (const auto last = _bound.boundary.Key().Newest()) {
    quantiles = {quantiles.begin(), std::ranges::upper_bound(
                                      quantiles, *last, {}, &Quantile::key)};
  }
  _counted.resize(quantiles.empty() ? 0 : quantiles.back().row + 1);
  for (size_t i = 0; i < _counted.size(); ++i) {
    _counted[i] = _hashes[batch.rows[i]];
  }
  _counter.Count(_counted, quantiles);
}

void BoundedGroups::NoteKeys(const SortedBatch& batch) {
  const auto& first = batch.quantiles.front().key;
  const auto& last = batch.quantiles.back().key;
  if (_first_key.empty() || first < _first_key) {
    _first_key = first;
  }
  if (_last_key < last) {
    _last_key = last;
  }
  _knows_last_key &= batch.rows.size() == _batch.size();
}

void BoundedGroups::ForgetTable(duckdb::GroupedAggregateHashTable& table) {
  ReadNewGroups(table);
  if (_own) {
    _own.reset();
    StartCounting(Counting::ByHash);
  }
}

std::string BoundedGroups::Finish(duckdb::GroupedAggregateHashTable& table) {
  if (_own) {
    if (table.Count() >= _bound.limit) {
      ReadNewGroups(table);
    }
    return {};
  }
  if (!_bound.boundary.Key().HasValue()) {
    return {};
  }
  if (!table.NewRows().empty()) {
    SortNewGroups(table, 1);
    table.ForgetNewRows();
  }
  return std::move(_first_key);
}

std::vector<duckdb::data_ptr_t> BoundedGroups::RowsOf(
  duckdb::GroupedAggregateHashTable& table) {
  const bool are_inside = !_own && _knows_last_key && table.NewRows().empty() &&
                          _bound.Contains(_last_key);
  return are_inside ? table.AllRows() : _filter.RowsOf(table);
}

double BoundedGroups::KeptPart(duckdb::GroupedAggregateHashTable& table) {
  if (!_own) {
    return _filter.KeptPart(table);
  }
  _own->Cut();
  return static_cast<double>(_own->Best().size()) /
         static_cast<double>(table.Count());
}

std::vector<duckdb::data_ptr_t> BoundedGroups::BestRows(
  duckdb::GroupedAggregateHashTable& table) {
  if (!_own || !table.NewRows().empty()) {
    return RowsOf(table);
  }
  _own->Cut();
  const auto* const rows =
    FlatVector::GetData<duckdb::data_ptr_t>(_own->Rows().data.back());
  std::vector<duckdb::data_ptr_t> best;
  best.reserve(_own->Best().size());
  for (const auto& item : _own->Best()) {
    best.push_back(rows[item.row]);
  }
  return best;
}

void BoundedGroups::MovedTo(std::span<const duckdb::data_ptr_t> best_rows) {
  if (!_own) {
    return;
  }
  SDB_ASSERT(best_rows.size() == _own->Best().size());
  auto* const rows =
    FlatVector::GetDataMutable<duckdb::data_ptr_t>(_own->Rows().data.back());
  for (size_t i = 0; i < best_rows.size(); ++i) {
    rows[_own->Best()[i].row] = best_rows[i];
  }
}

GrowingSteps::GrowingSteps(size_t most, size_t threads)
  : _rows{std::clamp<size_t>(most / threads,
                             std::clamp<size_t>(most, 1, kSharedStep),
                             STANDARD_VECTOR_SIZE)} {}

duckdb::DataChunk& ChunkPart::Of(duckdb::DataChunk& chunk, size_t begin,
                                 size_t end) {
  if (end - begin == chunk.size()) {
    return chunk;
  }
  if (_part.ColumnCount() == 0) {
    _part.InitializeEmpty(chunk.GetTypes());
  }
  _part.Slice(chunk, begin, end);
  return _part;
}

FirstGroups::FirstGroups(SharedGroups& first, size_t threads)
  : _first{first}, _steps{first.Most(), threads} {}

bool FirstGroups::AddTo(duckdb::GroupedAggregateHashTable& table,
                        duckdb::DataChunk& groups, duckdb::DataChunk& payload,
                        const std::vector<duckdb::idx_t>& filter) {
  const size_t count = groups.size();
  _offered += count;
  const size_t begin = _steps.Add(
    count, [&] { return !_first.IsFinal(); },
    [&](size_t begin, size_t end) {
      return AddAndShare(table, _groups.Of(groups, begin, end),
                         _payload.Of(payload, begin, end), filter, _first);
    });
  if (begin == count) {
    return true;
  }
  return AddKnown(table, _groups.Of(groups, begin, count),
                  _payload.Of(payload, begin, count), filter) ||
         begin != 0;
}

bool FirstGroups::AddKnown(duckdb::GroupedAggregateHashTable& table,
                           duckdb::DataChunk& groups,
                           duckdb::DataChunk& payload,
                           const std::vector<duckdb::idx_t>& filter) {
  table.KeepNewRows(false);
  groups.Hash(_hashes);
  _hashes.Flatten();
  const std::span hashes{FlatVector::GetDataMutable<duckdb::hash_t>(_hashes),
                         groups.size()};
  const size_t count = _first.SelectKnown(hashes, _sel);
  if (count == 0) {
    return false;
  }
  _selected.AddTo(
    table, groups,
    SelectedHashes(_hashes, hashes.size(), _sel, count, _selected_hashes),
    payload, filter, _sel, count);
  return true;
}

FoundGroups::FoundGroups(CountedGroups& found, size_t threads)
  : _found{found}, _steps{found.Most(), threads} {}

void FoundGroups::AddTo(duckdb::GroupedAggregateHashTable& table,
                        duckdb::DataChunk& groups) {
  _steps.Add(
    groups.size(), [&] { return _found.IsOpen(); },
    [&](size_t begin, size_t end) {
      const size_t added = AddAndShare(table, _groups.Of(groups, begin, end),
                                       _no_payload, _no_filter, _found);
      if (!table.SkipsLookups() && table.Count() >= _found.Most()) {
        _found.Close();
      }
      return added;
    });
}

}  // namespace irs
