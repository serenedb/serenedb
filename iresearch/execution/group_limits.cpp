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
#include <memory>
#include <utility>

#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/planner/bound_result_modifier.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"

namespace irs {
namespace {

using duckdb::FlatVector;

constexpr size_t kSharedStep = 64;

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
                 std::span<const duckdb::column_t> columns,
                 const std::vector<duckdb::OrderModifiers>& modifiers) {
  std::vector<duckdb::LogicalType> types;
  types.reserve(columns.size());
  for (const auto column : columns) {
    types.push_back(group_types[column]);
  }
  return {OrdersByColumn(types, modifiers), types, {}, KeyedRows::Texts::Whole};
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

SharedGroups::SharedGroups(duckdb::Allocator& allocator, size_t most,
                           size_t threads)
  : _most{most},
    _mask{std::bit_ceil(2 * (most + kSharedStep * threads)) - 1},
    _data{allocator.Allocate((_mask + 1) * sizeof(Slot))},
    _slots{reinterpret_cast<Slot*>(_data.get())} {
  std::uninitialized_value_construct_n(_slots, _mask + 1);
}

SharedGroups::Answer SharedGroups::Add(duckdb::hash_t hash, bool is_open) {
  const auto tag = static_cast<uint16_t>((hash >> 48) | 1);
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

void SharedGroups::AddAll(std::span<const duckdb::hash_t> hashes,
                          const auto& use) {
  for (size_t begin = 0; begin < hashes.size(); begin += kSharedStep) {
    const size_t end = std::min(begin + kSharedStep, hashes.size());
    const bool is_open = IsOpen();
    for (size_t row = begin; row < end; ++row) {
      __builtin_prefetch(&_slots[hashes[row] & _mask], 1);
    }
    size_t added = 0;
    for (size_t row = begin; row < end; ++row) {
      const auto answer = Add(hashes[row], is_open);
      added += answer == Answer::Added;
      use(row, answer);
    }
    if (added != 0) {
      _size.fetch_add(added, std::memory_order_relaxed);
    }
  }
}

size_t SharedGroups::CountNew(std::span<const duckdb::hash_t> hashes) {
  size_t count = 0;
  AddAll(hashes,
         [&](size_t, Answer answer) { count += answer == Answer::Added; });
  return count;
}

size_t SharedGroups::Select(std::span<const duckdb::hash_t> hashes,
                            duckdb::SelectionVector& sel) {
  size_t count = 0;
  AddAll(hashes, [&](size_t row, Answer answer) {
    sel.set_index(count, row);
    count += answer != Answer::Refused;
  });
  return count;
}

GroupBound::GroupBound(duckdb::Allocator& allocator,
                       std::span<const duckdb::LogicalType> group_types,
                       const duckdb::GroupLimit& group_limit, size_t threads)
  : columns{LeadingGroups(group_limit, group_types.size())},
    limit{group_limit.limit.GetIndex()},
    keys{KeysOf(group_types, columns, group_limit.order)},
    boundary{keys.OrderTypes()[0], keys.OrderModifiers()[0],
             group_limit.filter},
    _allocator{allocator},
    _threads{threads} {}

bool GroupBound::Contains(const std::string& key) const {
  std::string last;
  return !boundary.Get(last) || key <= last;
}

std::shared_ptr<KnownGroups> GroupBound::NextKnown(const KnownGroups* last) {
  const absl::MutexLock guard{_mutex};
  if (_known.get() == last) {
    _known =
      std::make_shared<KnownGroups>(_allocator, limit, _threads, boundary);
  }
  return _known;
}

void GroupBound::Reset(size_t threads) {
  boundary.Reset();
  const absl::MutexLock guard{_mutex};
  _threads = threads;
  _known = nullptr;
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
  VisitVectors(
    rows, [&](size_t begin, size_t count, duckdb::Vector& locations) {
      const size_t selected = Select(groups, locations, count, sel);
      for (size_t i = 0; i < selected; ++i) {
        kept.push_back(
          rows[begin + (selected == count ? i : sel.get_index(i))]);
      }
    });
  rows = std::move(kept);
}

std::vector<duckdb::data_ptr_t> GroupBoundFilter::RowsOf(
  const duckdb::GroupedAggregateHashTable& table) {
  std::vector<duckdb::data_ptr_t> rows(table.Count());
  rows.resize(table.GroupRows(rows.data(), rows.size()));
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
  all.Initialize(
    allocator, bound.keys.Types(),
    duckdb::NextPowerOfTwo(std::max<size_t>(rows.size(), STANDARD_VECTOR_SIZE)));
  VisitVectors(rows, [&](size_t, size_t count, duckdb::Vector& locations) {
    GatherKeys(bound, groups, locations, count, keys);
    bound.keys.Reference(keys, keys, keyed);
    all.Append(keyed);
  });
  const auto sorted =
    BatchSorter{bound.keys, bound.limit, bound.limit}.Sort(all, 0);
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
  : _bound{bound},
    _own_rows{bound.limit, bound.boundary},
    _can_repeat{threads > 1},
    _filter{allocator, bound},
    _sample_rows{std::max<size_t>(4 * bound.limit / threads, 64)},
    _batch_rows{BatchRows(bound.limit, threads, 32, STANDARD_VECTOR_SIZE)},
    _sorter{bound.keys, bound.limit, MostCountedRows(bound.limit, threads)} {
  _sample.InitializeEmpty(group_types);
  _new_groups.InitializeEmpty(group_types);
  _new_keys.InitializeEmpty(bound.keys.OrderTypes());
  bound.keys.Initialize(allocator, _keyed);
  _batch.Initialize(allocator, bound.keys.Types(),
                    _batch_rows + STANDARD_VECTOR_SIZE);
}

bool BoundedGroups::AddTo(duckdb::GroupedAggregateHashTable& table,
                          duckdb::DataChunk& groups, duckdb::DataChunk& payload,
                          const std::vector<duckdb::idx_t>& filter) {
  size_t count = _filter.Select(groups, _sel);
  if (count >= 4 * _sample_rows) {
    AddSample(table, groups, count);
    count = _filter.Select(groups, _sel);
  }
  if (count == 0) {
    return false;
  }
  AddToBatch(table,
             _selected.AddTo(table, groups, payload, filter, _sel, count));
  if (_batch.size() >= _batch_rows) {
    CountBatch();
  }
  return true;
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
  AddToBatch(table, table.FindOrCreateGroups(_sample, _addresses, _created));
  if (_batch.size() != 0) {
    CountBatch();
  }
}

void BoundedGroups::AddToBatch(duckdb::GroupedAggregateHashTable& table,
                               size_t created) {
  if (created == 0) {
    return;
  }
  table.SliceNewGroups(_new_groups, created);
  _new_keys.ReferenceColumns(_new_groups, _bound.columns);
  _bound.keys.Reference(_new_keys, _new_keys, _keyed);
  _batch.Append(_keyed);
  if (_can_repeat) {
    const size_t size = _hashes.size();
    _hashes.resize(size + created);
    table.CopyNewGroupHashes(std::span{_hashes}.subspan(size));
  }
}

void BoundedGroups::CountBatch() {
  auto batch = _sorter.Sort(_batch, 0);
  auto& quantiles = batch.quantiles;
  if (_first_key.empty() || quantiles.front().key < _first_key) {
    _first_key = quantiles.front().key;
  }
  if (!batch.bound.empty()) {
    _bound.boundary.Update(duckdb::string_t{batch.bound});
  }
  if (std::string last; _bound.boundary.Get(last)) {
    std::erase_if(quantiles, [&](const auto& quantile) {
      return quantile.key >= last;
    });
  }
  if (_can_repeat) {
    CountShared(batch);
  } else {
    batch.AddPoints(_points, &std::span<const duckdb::sel_t>::size);
    _own_rows.Add(_points);
  }
  _batch.Reset();
  _hashes.clear();
}

void BoundedGroups::CountShared(const SortedBatch& batch) {
  if (!_known || !_known->groups.IsOpen()) {
    _known = _bound.NextKnown(_known.get());
    _points.clear();
  }
  batch.AddPoints(_points, [&](std::span<const duckdb::sel_t> rows) {
    _counted.clear();
    for (const auto row : rows) {
      _counted.push_back(_hashes[row]);
    }
    return _known->groups.CountNew(_counted);
  });
  _known->rows.Add(_points);
}

bool BoundedGroups::DropDead(duckdb::GroupedAggregateHashTable& table) {
  auto rows = _filter.RowsOf(table);
  if (2 * rows.size() > table.ResizeThreshold()) {
    return false;
  }
  if (table.GetMaterializedCount() >= 2 * table.Capacity() &&
      table.GetAggregateAllocator()->SizeInBytes() == 0) {
    duckdb::TupleDataChunkState moved;
    table.CompactRows(moved, rows.data(), rows.size());
  } else {
    table.KeepRows(rows.data(), rows.size());
  }
  return true;
}

void BoundedGroups::ForgetTable() {
  if (_can_repeat) {
    return;
  }
  if (_batch.size() != 0) {
    CountBatch();
  }
  _can_repeat = true;
  _points.clear();
}

std::string BoundedGroups::TakeFirstKey() {
  if (_batch.size() != 0) {
    CountBatch();
  }
  return std::move(_first_key);
}

bool FirstGroups::AddTo(duckdb::GroupedAggregateHashTable& table,
                        duckdb::DataChunk& groups, duckdb::DataChunk& payload,
                        const std::vector<duckdb::idx_t>& filter) {
  groups.Hash(_hashes);
  _hashes.Flatten();
  const std::span hashes{FlatVector::GetDataMutable<duckdb::hash_t>(_hashes),
                         groups.size()};
  const size_t count = _first.Select(hashes, _sel);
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

}  // namespace irs
