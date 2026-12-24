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
#include "iresearch/planner/bound_result_modifier.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/utils/assert.hpp"

namespace irs {
namespace {

using duckdb::FlatVector;

constexpr size_t kSharedStep = 64;
constexpr size_t kBatchesPerLimit = 8;
constexpr size_t kLeastCountedRows = 32;
constexpr size_t kLeastCountedWords = 8192;
constexpr size_t kMostSampledLimit = STANDARD_VECTOR_SIZE / 16;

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

std::vector<duckdb::column_t> LeadingGroups(const duckdb::GroupLimit& limit,
                                            size_t group_count) {
  const auto end = absl::c_find_if(
    limit.columns, [&](duckdb::idx_t column) { return column >= group_count; });
  return {limit.columns.begin(), end};
}

KeyedRows KeysOf(std::span<const duckdb::LogicalType> group_types,
                 GroupStatistics group_stats,
                 std::span<const duckdb::column_t> columns,
                 const std::vector<duckdb::OrderModifiers>& modifiers) {
  std::vector<duckdb::LogicalType> types;
  types.reserve(columns.size());
  for (const auto column : columns) {
    types.push_back(group_types[column]);
  }
  auto orders = OrdersByColumn(types, modifiers);
  for (size_t i = 0; i < columns.size() && !group_stats.empty(); ++i) {
    if (const auto& stats = group_stats[columns[i]]) {
      orders[i].stats = stats->ToUnique();
    }
  }
  return {orders, types, {}, KeyedRows::Texts::Whole};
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
    const bool is_open = groups.IsOpen();
    size_t added = 0;
    for (size_t i = begin; i < end; ++i) {
      const auto answer = groups.Add(hash_of(i), is_open);
      added += answer == LimitedGroups::Answer::Added;
      use(i, answer);
    }
    groups.Count(added);
  }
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
  if ((word.load(std::memory_order_relaxed) & bit) != 0) {
    return Answer::Known;
  }
  if (!is_open) {
    return Answer::Refused;
  }
  return (word.fetch_or(bit, std::memory_order_relaxed) & bit) != 0
           ? Answer::Known
           : Answer::Added;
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

size_t SharedGroups::AddAndSelect(std::span<const duckdb::hash_t> hashes,
                                  duckdb::SelectionVector& sel) {
  size_t count = 0;
  AddAll(
    *this, hashes.size(), [&](size_t i) { return hashes[i]; },
    [&](size_t i, Answer answer) {
      sel.set_index(count, i);
      count += answer != Answer::Refused;
    });
  return count;
}

size_t SharedGroups::SelectKnown(std::span<const duckdb::hash_t> hashes,
                                 duckdb::SelectionVector& sel) const {
  SDB_ASSERT(hashes.size() <= STANDARD_VECTOR_SIZE);
  std::array<uint8_t, STANDARD_VECTOR_SIZE> is_known;
  std::array<uint16_t, STANDARD_VECTOR_SIZE> left;
  const auto probe = [&](size_t count, size_t step, const auto& row_of) {
    size_t others = 0;
    for (size_t i = 0; i < count; ++i) {
      const size_t row = row_of(i);
      const auto hash = hashes[row];
      const uint16_t held =
        _slots[(hash + step) & _mask].load(std::memory_order_relaxed);
      const bool is_same = held == TagOf(hash);
      is_known[row] = is_same;
      left[others] = static_cast<uint16_t>(row);
      others += !is_same & IsGroup(held);
    }
    return others;
  };
  size_t others = probe(hashes.size(), 0, std::identity{});
  for (size_t step = 1; others != 0; ++step) {
    others = probe(others, step, [&](size_t i) { return left[i]; });
  }
  size_t count = 0;
  for (size_t row = 0; row < hashes.size(); ++row) {
    sel.set_index(count, row);
    count += is_known[row];
  }
  return count;
}

CountedGroups& KnownGroups::Set(size_t i) {
  const absl::MutexLock guard{_mutex};
  if (i == _sets.size()) {
    _sets.push_back(
      std::make_unique<CountedGroups>(_allocator, _first_most << i));
  }
  return *_sets[i];
}

void KnownGroups::Reset() {
  const absl::MutexLock guard{_mutex};
  _sets.clear();
}

CountedGroups& GroupCounter::Set(size_t i) {
  if (i == _sets.size()) {
    _sets.push_back(&_known.Set(i));
  }
  return *_sets[i];
}

void GroupCounter::MarkNew(std::span<const duckdb::hash_t> hashes,
                           std::span<uint8_t> is_new) {
  using Answer = LimitedGroups::Answer;
  _refused.clear();
  AddAll(
    Set(0), hashes.size(), [&](size_t i) { return hashes[i]; },
    [&](size_t i, Answer answer) {
      is_new[i] = answer == Answer::Added;
      if (answer == Answer::Refused) {
        _refused.push_back(i);
      }
    });
  for (size_t set = 1; !_refused.empty(); ++set) {
    size_t refused = 0;
    AddAll(
      Set(set), _refused.size(), [&](size_t i) { return hashes[_refused[i]]; },
      [&](size_t i, Answer answer) {
        const size_t row = _refused[i];
        is_new[row] = answer == Answer::Added;
        _refused[refused] = row;
        refused += answer == Answer::Refused;
      });
    _refused.resize(refused);
  }
}

bool KnownRanges::Take(const std::string& first, const std::string& end) {
  SDB_ASSERT(first < end);
  const absl::MutexLock guard{_mutex};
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
                       GroupStatistics group_stats,
                       const duckdb::GroupLimit& group_limit)
  : columns{LeadingGroups(group_limit, group_types.size())},
    limit{group_limit.limit.GetIndex()},
    keys{KeysOf(group_types, group_stats, columns, group_limit.order)},
    boundary{keys.OrderTypes()[0], keys.OrderModifiers()[0],
             group_limit.filter},
    rows_in_ranges{limit, boundary},
    known_groups{allocator, 2 * limit + 8192},
    rows_by_hash{limit, boundary} {}

bool GroupBound::Contains(const std::string& key) const {
  const auto last = boundary.Key().Newest();
  return !last || key <= *last;
}

void GroupBound::AddGroups(size_t count) {
  if (!HasEnoughGroups()) {
    _groups.fetch_add(count, std::memory_order_relaxed);
  }
}

void GroupBound::Reset() {
  boundary.Reset();
  ranges.Reset();
  rows_in_ranges.Reset();
  known_groups.Reset();
  rows_by_hash.Reset();
  _groups.store(0, std::memory_order_relaxed);
}

GroupBoundFilter::GroupBoundFilter(duckdb::Allocator& allocator,
                                   const GroupBound& bound)
  : _allocator{allocator},
    _bound{bound},
    _filter{allocator, bound.keys.OrderTypes(), bound.keys.OrderModifiers()} {
  _keys.InitializeEmpty(bound.keys.OrderTypes());
}

size_t GroupBoundFilter::Select(duckdb::DataChunk& groups,
                                duckdb::SelectionVector& sel) {
  _keys.ReferenceColumns(groups, _bound.columns);
  return _filter.Select(_bound.boundary, _keys, true, sel);
}

size_t GroupBoundFilter::Select(const duckdb::TupleDataCollection& groups,
                                duckdb::Vector& rows, size_t count,
                                duckdb::SelectionVector& sel) {
  if (_gathered.ColumnCount() == 0) {
    _gathered.Initialize(_allocator, _bound.keys.OrderTypes());
  }
  GatherKeys(_bound, groups, rows, count, _gathered);
  return _filter.Select(_bound.boundary, _gathered, true, sel);
}

void GroupBoundFilter::Keep(const duckdb::TupleDataCollection& groups,
                            std::vector<duckdb::data_ptr_t>& rows) {
  duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
  std::vector<duckdb::data_ptr_t> kept;
  kept.reserve(rows.size());
  VisitVectors(rows, [&](size_t begin, size_t count,
                         duckdb::Vector& locations) {
    const size_t selected = Select(groups, locations, count, sel);
    for (size_t i = 0; i < selected; ++i) {
      kept.push_back(rows[begin + (selected == count ? i : sel.get_index(i))]);
    }
  });
  rows = std::move(kept);
}

bool GroupBoundFilter::KeepsMost(
  const duckdb::GroupedAggregateHashTable& table) {
  constexpr size_t kSampled = 256;
  std::vector<duckdb::data_ptr_t> rows(kSampled);
  const size_t sampled = table.GroupRows(rows.data(), rows.size());
  rows.resize(sampled);
  Keep(*table.GetPartitionedData().GetPartitions()[0], rows);
  return 2 * rows.size() > sampled;
}

std::vector<duckdb::data_ptr_t> GroupBoundFilter::RowsOf(
  duckdb::GroupedAggregateHashTable& table) {
  auto rows = table.AllRows();
  Keep(*table.GetPartitionedData().GetPartitions()[0], rows);
  return rows;
}

std::vector<duckdb::data_ptr_t> FirstRows(
  duckdb::Allocator& allocator, const GroupBound& bound,
  const duckdb::TupleDataCollection& groups,
  std::span<duckdb::data_ptr_t> rows) {
  std::vector<duckdb::data_ptr_t> first;
  if (rows.empty()) {
    return first;
  }
  duckdb::DataChunk keys;
  keys.Initialize(allocator, bound.keys.OrderTypes());
  duckdb::DataChunk keyed;
  bound.keys.Initialize(allocator, keyed);
  duckdb::DataChunk all;
  all.Initialize(allocator, bound.keys.Types(),
                 duckdb::NextPowerOfTwo(
                   std::max<size_t>(rows.size(), STANDARD_VECTOR_SIZE)));
  VisitVectors(rows, [&](size_t, size_t count, duckdb::Vector& locations) {
    GatherKeys(bound, groups, locations, count, keys);
    bound.keys.Fill(keys, keys, keyed);
    all.Append(keyed);
  });
  const auto sorted = BatchSorter{bound.keys, bound.limit}.Sort(all, 0, 1);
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
                             std::span<const duckdb::LogicalType> group_types,
                             size_t threads)
  : _allocator{allocator},
    _bound{bound},
    _own_rows{bound.limit, bound.boundary},
    _counter{bound.known_groups},
    _filter{allocator, bound},
    _sample_rows{std::max<size_t>(4 * bound.limit, 64)},
    _batch_rows{std::clamp<size_t>(bound.limit / kBatchesPerLimit, 1,
                                   STANDARD_VECTOR_SIZE)},
    _counted_rows{
      std::max({4 * bound.limit / threads, _batch_rows, kLeastCountedRows})},
    _sorter{bound.keys, bound.limit} {
  _sample.InitializeEmpty(group_types);
  _new_groups.InitializeEmpty(group_types);
  _new_keys.InitializeEmpty(bound.keys.OrderTypes());
  bound.keys.Initialize(allocator, _keyed);
  if (threads == 1) {
    _own.emplace(allocator, bound.keys, threads, _own_rows);
  } else {
    StartCounting(Counting::InRanges);
  }
}

void BoundedGroups::StartCounting(Counting counting) {
  _counting = counting;
  _batch.Initialize(_allocator, _bound.keys.Types(), 2 * STANDARD_VECTOR_SIZE);
}

bool BoundedGroups::AddTo(duckdb::GroupedAggregateHashTable& table,
                          duckdb::DataChunk& groups, duckdb::DataChunk& payload,
                          const std::vector<duckdb::idx_t>& filter) {
  size_t count = _filter.Select(groups, _sel);
  if (std::exchange(_is_first, false) && _bound.limit > kMostSampledLimit &&
      count >= 2 * _bound.limit) {
    NarrowFirst(groups, count);
    count = _filter.Select(groups, _sel);
  }
  if (_samples_pay && count >= 4 * _sample_rows) {
    AddSample(table, groups, count);
    const size_t left = _filter.Select(groups, _sel);
    _samples_pay = 3 * left <= count;
    count = left;
  }
  if (count == 0) {
    return false;
  }
  const size_t created =
    _selected.AddTo(table, groups, payload, filter, _sel, count);
  AddNewGroups(table, created, created * groups.size() / count);
  if (_own) {
    return true;
  }
  const size_t held = table.Count();
  if (held >= _bound.limit && held < _bound.limit + created) {
    CountBatch();
    _bound.boundary.Update(duckdb::string_t{_last_key});
  } else if (ShouldCount(held, 4 * count <= 3 * groups.size())) {
    CountBatch();
  }
  return true;
}

bool BoundedGroups::ShouldCount(size_t own_groups, bool drops_rows) const {
  constexpr size_t kLeastWithoutDrops = STANDARD_VECTOR_SIZE / 2;
  const size_t least = own_groups >= _bound.limit && !drops_rows
                         ? std::max(_batch_rows, kLeastWithoutDrops)
                         : _batch_rows;
  return _batch.size() >= least &&
         (_counting == Counting::InRanges || _bound.HasEnoughGroups());
}

void BoundedGroups::NarrowFirst(duckdb::DataChunk& groups, size_t count) {
  _new_keys.ReferenceColumns(groups, _bound.columns);
  if (count != groups.size()) {
    _new_keys.Slice(_sel, count);
  }
  _bound.keys.Fill(_new_keys, _new_keys, _keyed);
  if (const auto bound = _sorter.BoundOfGroups(_keyed); !bound.empty()) {
    _bound.boundary.Update(duckdb::string_t{bound});
  }
}

void BoundedGroups::AddSample(duckdb::GroupedAggregateHashTable& table,
                              const duckdb::DataChunk& groups, size_t count) {
  const size_t step = count / _sample_rows;
  const bool is_whole = count == groups.size();
  size_t size = 0;
  for (size_t i = 0; i < count; i += step) {
    _sample_sel.set_index(size++, is_whole ? i : _sel.get_index(i));
  }
  _sample.Slice(groups, _sample_sel, size);
  const size_t created =
    table.FindOrCreateGroups(_sample, _addresses, _created);
  AddNewGroups(table, created, created);
  if (_own) {
    _own->Cut();
  } else if (_batch.size() >= _bound.limit) {
    const auto batch = _sorter.Sort(_batch, 0, 1);
    _bound.boundary.Update(duckdb::string_t{batch.bound});
  }
}

void BoundedGroups::AddNewGroups(duckdb::GroupedAggregateHashTable& table,
                                 size_t created, size_t offered) {
  if (created == 0) {
    return;
  }
  table.SliceNewGroups(_new_groups, created);
  _new_keys.ReferenceColumns(_new_groups, _bound.columns);
  if (_own) {
    _own->Add(_new_keys, _new_keys, offered);
    return;
  }
  _bound.keys.Fill(_new_keys, _new_keys, _keyed);
  _batch.Append(_keyed, duckdb::VectorAppendMode::ALLOW_RESIZE);
  _bound.AddGroups(created);
  const size_t size = _hashes.size();
  _hashes.resize(size + created);
  table.CopyNewGroupHashes(std::span{_hashes}.subspan(size));
}

void BoundedGroups::CountBatch() {
  const auto batch = _sorter.Sort(_batch, 0, BatchSorter::kQuantiles);
  NoteKeys(batch);
  if (!batch.bound.empty()) {
    _bound.boundary.Update(duckdb::string_t{batch.bound});
  }
  if (_counting == Counting::ByHash || !CountInRange(batch)) {
    CountByHash(batch);
  }
  _batch.Reset();
  _hashes.clear();
}

bool BoundedGroups::CountInRange(const SortedBatch& batch) {
  const size_t groups = batch.rows_before_last_key;
  if (groups == 0) {
    return false;
  }
  const auto& end = batch.quantiles.back().key;
  if (!_bound.ranges.Take(batch.quantiles.front().key, end)) {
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
  const size_t count = quantiles.empty() ? 0 : quantiles.back().row + 1;
  _counted.resize(count);
  _is_new.resize(count);
  for (size_t i = 0; i < count; ++i) {
    _counted[i] = _hashes[batch.rows[i]];
  }
  _counter.MarkNew(_counted, _is_new);
  auto begin = _is_new.cbegin();
  for (const auto& [key, row] : quantiles) {
    const auto end = _is_new.cbegin() + row + 1;
    if (const size_t groups = std::accumulate(begin, end, size_t{0})) {
      _points.push_back({key, groups});
    }
    begin = end;
  }
  _bound.rows_by_hash.Add(_points);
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
}

void BoundedGroups::ForgetTable() {
  if (_own) {
    _own->Cut();
    _own.reset();
    StartCounting(Counting::ByHash);
  } else if (_batch.size() != 0) {
    CountBatch();
  }
}

std::string BoundedGroups::Finish() {
  if (_own) {
    _own->Cut();
    return {};
  }
  if (!_bound.boundary.Key().Newest()) {
    return {};
  }
  if (_batch.size() != 0) {
    NoteKeys(_sorter.Sort(_batch, 0, 1));
  }
  return std::move(_first_key);
}

FirstGroups::FirstGroups(SharedGroups& first) : _first{first} {
  _first._threads_adding.fetch_add(1);
}

size_t FirstGroups::Select(std::span<const duckdb::hash_t> hashes,
                           duckdb::SelectionVector& sel) {
  if (_first.IsOpen()) {
    return _first.AddAndSelect(hashes, sel);
  }
  StopAdding();
  return _first._threads_adding.load() == 0 ? _first.SelectKnown(hashes, sel)
                                            : _first.AddAndSelect(hashes, sel);
}

void FirstGroups::StopAdding() {
  if (std::exchange(_is_adding, false)) {
    _first._threads_adding.fetch_sub(1);
  }
}

bool FirstGroups::AddTo(duckdb::GroupedAggregateHashTable& table,
                        duckdb::DataChunk& groups, duckdb::DataChunk& payload,
                        const std::vector<duckdb::idx_t>& filter) {
  groups.Hash(_hashes);
  _hashes.Flatten();
  const std::span hashes{FlatVector::GetDataMutable<duckdb::hash_t>(_hashes),
                         groups.size()};
  const size_t count = Select(hashes, _sel);
  if (count == 0) {
    return false;
  }
  if (count != hashes.size()) {
    for (size_t i = 0; i < count; ++i) {
      hashes[i] = hashes[_sel.get_index(i)];
    }
    FlatVector::SetSize(_hashes, count);
  }
  _selected.AddTo(table, groups, _hashes, payload, filter, _sel, count);
  return true;
}

FoundGroups::FoundGroups(CountedGroups& found, size_t threads)
  : _found{found},
    _step{std::clamp<size_t>(found.Most() / threads, kSharedStep,
                             STANDARD_VECTOR_SIZE)} {}

void FoundGroups::AddTo(duckdb::GroupedAggregateHashTable& table,
                        duckdb::DataChunk& groups) {
  if (!_may_reach_limit) {
    table.AddChunk(groups, _no_payload, _no_filter);
    return;
  }
  const size_t count = groups.size();
  for (size_t begin = 0; begin < count && _found.IsOpen();) {
    const size_t end = std::min(begin + _step, count);
    size_t added = 0;
    if (end - begin == count) {
      added = AddPart(table, groups);
    } else {
      if (_part.ColumnCount() == 0) {
        _part.InitializeEmpty(groups.GetTypes());
      }
      _part.Slice(groups, begin, end);
      added = AddPart(table, _part);
    }
    if (4 * added < end - begin) {
      _step = std::min<size_t>(2 * _step, STANDARD_VECTOR_SIZE);
    }
    begin = end;
  }
}

size_t FoundGroups::AddPart(duckdb::GroupedAggregateHashTable& table,
                            duckdb::DataChunk& groups) {
  constexpr size_t kSampledGroups = 4096;
  const size_t added = table.AddChunk(groups, _no_payload, _no_filter);
  if (added == 0) {
    return 0;
  }
  _hashes.resize(added);
  table.CopyNewGroupHashes(_hashes);
  AddAll(
    _found, added, [&](size_t i) { return _hashes[i]; },
    [&](size_t, LimitedGroups::Answer answer) {
      _known += answer == LimitedGroups::Answer::Known;
    });
  _counted += added;
  if (_counted >= kSampledGroups) {
    _may_reach_limit = _found.Size() * _counted >= _found.Most() * _known;
    _counted = 0;
    _known = 0;
  }
  return added;
}

}  // namespace irs
