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

#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/planner/bound_result_modifier.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"

namespace irs {
namespace {

using duckdb::FlatVector;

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

}  // namespace

KeyedRows PointersByKeys(std::span<const duckdb::LogicalType> key_types,
                         std::span<const duckdb::OrderModifiers> modifiers) {
  std::vector<duckdb::LogicalType> types{key_types.begin(), key_types.end()};
  types.push_back(duckdb::LogicalType::POINTER);
  const std::array<duckdb::idx_t, 1> pointers{key_types.size()};
  return {OrdersByColumn(key_types, modifiers), types, pointers,
          KeyedRows::Texts::Whole};
}

GroupBound::GroupBound(std::span<const duckdb::LogicalType> group_types,
                       const duckdb::GroupLimit& group_limit)
  : columns{LeadingGroups(group_limit, group_types.size())},
    limit{group_limit.limit.GetIndex()},
    keys{KeysOf(group_types, columns, group_limit.order)},
    boundary{keys.OrderTypes()[0], keys.OrderModifiers()[0],
             group_limit.filter} {}

GroupBoundFilter::GroupBoundFilter(duckdb::Allocator& allocator,
                                   const GroupBound& bound)
  : _bound{bound},
    _filter{allocator, bound.keys.OrderTypes(), bound.keys.OrderModifiers()} {
  _keys.InitializeEmpty(bound.keys.OrderTypes());
  _gathered.Initialize(allocator, bound.keys.OrderTypes());
}

size_t GroupBoundFilter::Select(duckdb::DataChunk& groups,
                                duckdb::SelectionVector& sel) {
  _keys.ReferenceColumns(groups, _bound.columns);
  return _filter.Select(_bound.boundary, _keys, true, sel);
}

size_t GroupBoundFilter::Select(const duckdb::TupleDataCollection& groups,
                                duckdb::Vector& rows, size_t count,
                                duckdb::SelectionVector& sel) {
  const auto& all = *FlatVector::IncrementalSelectionVector();
  _gathered.Reset();
  for (size_t i = 0; i < _bound.columns.size(); ++i) {
    groups.Gather(rows, all, count, _bound.columns[i], _gathered.data[i], all,
                  nullptr);
  }
  _gathered.SetChildCardinality(count);
  return _filter.Select(_bound.boundary, _gathered, true, sel);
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
                             std::span<const duckdb::LogicalType> group_types)
  : _bound{bound},
    _filter{allocator, bound},
    _top{allocator, bound.keys, bound.limit, bound.boundary} {
  _new_groups.InitializeEmpty(group_types);
  _new_keys.InitializeEmpty(bound.keys.OrderTypes());
}

bool BoundedGroups::AddTo(duckdb::GroupedAggregateHashTable& table,
                          duckdb::DataChunk& groups, duckdb::DataChunk& payload,
                          const std::vector<duckdb::idx_t>& filter) {
  const size_t count = _filter.Select(groups, _sel);
  if (count == 0) {
    return false;
  }
  const size_t created =
    _selected.AddTo(table, groups, payload, filter, _sel, count);
  if (created == 0 || table.SkipsLookups()) {
    return true;
  }
  if (table.Count() != _table_groups + created) {
    _top.Clear();
  }
  _table_groups = table.Count();
  table.SliceNewGroups(_new_groups, created);
  _new_keys.ReferenceColumns(_new_groups, _bound.columns);
  _top.Add(_new_keys, _new_keys);
  return true;
}

std::atomic<duckdb::hash_t>& FirstGroups::Slots::Find(
  duckdb::hash_t hash) const {
  hash |= 1;
  size_t slot = (hash >> 1) & mask;
  while (true) {
    const auto found = hashes[slot].load(std::memory_order_relaxed);
    if (found == hash || found == 0) {
      return hashes[slot];
    }
    slot = (slot + 1) & mask;
  }
}

void FirstGroups::Reset() {
  constexpr size_t kSmallest = 1024;
  const absl::MutexLock guard{_mutex};
  _grown.clear();
  _grown.push_back(std::make_unique<const Slots>(kSmallest));
  _slots.store(_grown.back().get(), std::memory_order_relaxed);
  _size = 0;
  _is_full.store(_limit == 0, std::memory_order_relaxed);
}

const FirstGroups::Slots& FirstGroups::SlotsForOneMore() {
  const Slots& slots = *_grown.back();
  if (2 * _size <= slots.mask) {
    return slots;
  }
  auto larger = std::make_unique<const Slots>(4 * (slots.mask + 1));
  for (size_t i = 0; i <= slots.mask; ++i) {
    if (const auto hash = slots.hashes[i].load(std::memory_order_relaxed)) {
      larger->Find(hash).store(hash, std::memory_order_relaxed);
    }
  }
  _grown.push_back(std::move(larger));
  _slots.store(_grown.back().get(), std::memory_order_release);
  return *_grown.back();
}

bool FirstGroups::TakesAll(std::span<const duckdb::hash_t> hashes) {
  const Slots& known = *_slots.load(std::memory_order_acquire);
  std::array<duckdb::hash_t, STANDARD_VECTOR_SIZE> unknown;
  size_t count = 0;
  for (const auto hash : hashes) {
    unknown[count] = hash;
    count += !known.Contains(hash);
  }
  if (count == 0) {
    return true;
  }
  const absl::MutexLock guard{_mutex};
  for (const auto hash : std::span{unknown}.first(count)) {
    if (_size == _limit) {
      return false;
    }
    auto& slot = SlotsForOneMore().Find(hash);
    if (slot.load(std::memory_order_relaxed) == 0) {
      slot.store(hash | 1, std::memory_order_relaxed);
      ++_size;
      _is_full.store(_size == _limit, std::memory_order_release);
    }
  }
  return true;
}

size_t FirstGroups::Select(std::span<const duckdb::hash_t> hashes,
                           duckdb::SelectionVector& sel) {
  if (!_is_full.load(std::memory_order_acquire) && TakesAll(hashes)) {
    return hashes.size();
  }
  const Slots& slots = *_slots.load(std::memory_order_acquire);
  size_t selected = 0;
  for (size_t i = 0; i < hashes.size(); ++i) {
    sel.set_index(selected, i);
    selected += slots.Contains(hashes[i]);
  }
  return selected;
}

bool FirstGroupsOnly::AddTo(duckdb::GroupedAggregateHashTable& table,
                            duckdb::DataChunk& groups,
                            duckdb::DataChunk& payload,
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

}  // namespace irs
