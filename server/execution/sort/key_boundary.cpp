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

#include "server/execution/sort/key_boundary.hpp"

#include <algorithm>
#include <mutex>

#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"

namespace duckdb {

SortKeyBoundary::SortKeyBoundary(
  const LogicalType& first_type, OrderModifiers first_modifiers_p,
  std::shared_ptr<DynamicFilterData> dynamic_filter_p)
  : dynamic_filter(std::move(dynamic_filter_p)),
    first_modifiers(first_modifiers_p),
    first_value(first_type, 1) {}

SortKeyBoundary::~SortKeyBoundary() {
  if (dynamic_filter) {
    dynamic_filter->Reset();
  }
}

void SortKeyBoundary::Update(string_t new_key) {
  {
    const absl::MutexLock guard{lock};
    if (!Tighten(new_key)) {
      return;
    }
  }
  UpdateFilter();
}

void SortKeyBoundary::TryUpdate(string_t new_key) {
  SDB_IF_FAILURE("sort_key_boundary_is_busy") { return; }
  {
    const std::unique_lock guard{lock, std::try_to_lock};
    if (!guard || !Tighten(new_key)) {
      return;
    }
  }
  UpdateFilter();
}

bool SortKeyBoundary::Tighten(string_t new_key) {
  if (key.HasValue() && !(new_key < string_t(tightest))) {
    return false;
  }
  tightest.assign(new_key.GetData(), new_key.GetSize());
  key.Set(tightest);
  return true;
}

void SortKeyBoundary::UpdateFilter() {
  if (!dynamic_filter ||
      filter_updates.fetch_add(1, std::memory_order_acq_rel) != 0) {
    return;
  }
  uint32_t updates = 1;
  do {
    SetFilter();
  } while (!filter_updates.compare_exchange_strong(updates, 0,
                                                   std::memory_order_acq_rel));
}

void SortKeyBoundary::SetFilter() {
  if (!filter_key.Refresh(key) || !filter_key) {
    return;
  }
  FlatVector::ValidityMutable(first_value).SetAllValid(1);
  CreateSortKeyHelpers::DecodeSortKey(string_t(*filter_key), first_value, 0,
                                      first_modifiers);
  dynamic_filter->SetValue(first_value.GetValue(0));
}

void SortKeyBoundary::Reset() {
  const absl::MutexLock guard{lock};
  key.Reset();
  if (dynamic_filter) {
    dynamic_filter->Reset();
  }
}

SortKeyBoundaryFilter::SortKeyBoundaryFilter(
  Allocator& allocator, std::span<const LogicalType> types,
  std::vector<OrderModifiers> modifiers_p)
  : modifiers(std::move(modifiers_p)),
    comparison_cache(allocator, LogicalType::TINYINT),
    comparison(comparison_cache),
    ties(STANDARD_VECTOR_SIZE) {
  D_ASSERT(modifiers.size() == types.size());
  compare_chunk.InitializeEmpty(types);
  boundary_values.Initialize(allocator, types);
}

void SortKeyBoundaryFilter::TakeNewest(const SortKeyBoundary& boundary) {
  if (key.Refresh(boundary.Key())) {
    DecodeKey();
  }
}

void SortKeyBoundaryFilter::TryTakeNewest(const SortKeyBoundary& boundary) {
  SDB_IF_FAILURE("sort_key_boundary_is_busy") { return; }
  if (key.TryRefresh(boundary.Key())) {
    DecodeKey();
  }
}

void SortKeyBoundaryFilter::DecodeKey() {
  dictionary_id.clear();
  if (key) {
    boundary_values.Reset();
    CreateSortKeyHelpers::DecodeSortKey(string_t(*key), boundary_values, 0,
                                        modifiers);
    for (auto& column : boundary_values.data) {
      column.SetVectorType(VectorType::CONSTANT_VECTOR);
    }
  }
}

void SortKeyBoundaryFilter::Compare(const Vector& input, idx_t col,
                                    Vector& result, idx_t count) {
  const auto& modifier = modifiers[col];
  const bool descending = modifier.order_type == OrderType::DESCENDING;
  if (descending == (modifier.null_type == OrderByNullType::NULLS_FIRST)) {
    VectorOperations::DistinctComparatorFill(input, boundary_values.data[col],
                                             result, count);
  } else {
    VectorOperations::DistinctComparatorNullsFirstFill(
      input, boundary_values.data[col], result, count);
  }
}

const int8_t* SortKeyBoundaryFilter::DictionaryOrders(const Vector& input,
                                                      idx_t count) {
  static constexpr idx_t MAX_DICTIONARY_SIZE_THRESHOLD = 20000;
  if (input.GetVectorType() != VectorType::DICTIONARY_VECTOR) {
    return nullptr;
  }
  const auto size = DictionaryVector::DictionarySize(input);
  const auto& id = DictionaryVector::DictionaryId(input);
  if (!size.IsValid() || id.empty() ||
      size.GetIndex() >= MAX_DICTIONARY_SIZE_THRESHOLD) {
    return nullptr;
  }
  const auto dictionary_size = size.GetIndex();
  if (id != dictionary_id) {
    if (dictionary_size > STANDARD_VECTOR_SIZE &&
        2 * count <= STANDARD_VECTOR_SIZE) {
      return nullptr;
    }
    if (dictionary_size > dictionary_capacity) {
      dictionary_orders =
        std::make_unique<Vector>(LogicalType::TINYINT, dictionary_size);
      dictionary_capacity = dictionary_size;
    }
    dictionary_id.clear();
    boundary_values.SetChildCardinality(dictionary_size);
    Compare(DictionaryVector::Child(input), 0, *dictionary_orders,
            dictionary_size);
    boundary_values.SetChildCardinality(count);
    dictionary_orders->Flatten();
    dictionary_id = id;
  }
  return FlatVector::GetData<int8_t>(*dictionary_orders);
}

void SortKeyBoundaryFilter::GatherOrders(const int8_t* dictionary,
                                         const Vector& input, idx_t count) {
  comparison.ResetFromCache(comparison_cache);
  const auto& rows = DictionaryVector::SelVector(input);
  auto result = FlatVector::GetDataMutable<int8_t>(comparison);
  for (idx_t i = 0; i < count; i++) {
    result[i] = dictionary[rows.get_index(i)];
  }
  FlatVector::SetSize(comparison, count);
}

void SortKeyBoundaryFilter::Orders(const Vector& input, idx_t col,
                                   idx_t count) {
  if (const auto dictionary =
        col == 0 ? DictionaryOrders(input, count) : nullptr) {
    GatherOrders(dictionary, input, count);
    return;
  }
  comparison.ResetFromCache(comparison_cache);
  Compare(input, col, comparison, count);
}

idx_t SortKeyBoundaryFilter::Select(const SortKeyBoundary& boundary,
                                    DataChunk& keys, const bool inclusive,
                                    SelectionVector& sel) {
  const auto count = keys.size();
  TryTakeNewest(boundary);
  if (!key) {
    return count;
  }
  boundary_values.SetChildCardinality(count);
  const auto sel_data = sel.data();
  const auto tie_data = ties.data();
  idx_t selected = 0;
  auto tied = count;
  bool all_tied = true;
  const auto take_ties = [&] {
    if (all_tied) {
      return count;
    }
    std::copy_n(tie_data, tied, sel_data + selected);
    return selected + tied;
  };
  for (idx_t col = 0; col < modifiers.size() && tied != 0; col++) {
    if (all_tied) {
      Orders(keys.data[col], col, tied);
    } else {
      compare_chunk.data[col].Slice(keys.data[col], ties, tied);
      Orders(compare_chunk.data[col], col, tied);
    }
    const auto before = modifiers[col].order_type == OrderType::DESCENDING
                          ? int8_t(1)
                          : int8_t(-1);
    if (comparison.GetVectorType() == VectorType::CONSTANT_VECTOR) {
      const auto order = *ConstantVector::GetData<int8_t>(comparison);
      if (order == 0) {
        continue;
      }
      return order == before ? take_ties() : selected;
    }
    const auto orders = FlatVector::GetData<int8_t>(comparison);
    bool any_before = false;
    bool any_after = false;
    bool any_tie = false;
    for (idx_t i = 0; i < tied; i++) {
      any_before |= orders[i] == before;
      any_after |= orders[i] == -before;
      any_tie |= orders[i] == 0;
    }
    if (!any_before && !any_after) {
      continue;
    }
    if (all_tied && !any_after &&
        (!any_tie || (inclusive && col + 1 == modifiers.size()))) {
      return count;
    }
    idx_t still_tied = 0;
    for (idx_t i = 0; i < tied; i++) {
      const auto row = all_tied ? sel_t(i) : tie_data[i];
      sel_data[selected] = row;
      selected += orders[i] == before;
      tie_data[still_tied] = row;
      still_tied += orders[i] == 0;
    }
    tied = still_tied;
    all_tied = false;
  }
  return inclusive ? take_ties() : selected;
}

bool SortKeyBoundaryFilter::Slice(const SortKeyBoundary& boundary,
                                  DataChunk& keys, DataChunk& rows,
                                  SelectionVector& sel) {
  const auto kept = Select(boundary, keys, false, sel);
  if (kept != 0 && kept != rows.size()) {
    keys.Slice(sel, kept);
    rows.Slice(sel, kept);
  }
  return kept != 0;
}

}  // namespace duckdb
