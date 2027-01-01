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

#include "iresearch/types/variant/builder.hpp"

#include <absl/algorithm/container.h>

#include <limits>

#include "iresearch/types/variant/utils.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/variant.hpp"

namespace duckdb {
namespace {

void FinishKeys(Vector& list, std::span<const string_t> keys,
                std::span<const sel_t> slots) {
  irs::ScratchVector<uint32_t> order(keys.size());
  absl::c_iota(order, 0);
  irs::ordering::UnstableSort(
    std::span{order},
    [&](uint32_t left, uint32_t right) { return keys[left] < keys[right]; });
  ListVector::Reserve(list, keys.size());
  auto& entries = ListVector::GetChildMutable(list);
  auto* const sorted = FlatVector::GetDataMutable<string_t>(entries);
  irs::ScratchVector<sel_t> places(keys.size());
  for (sel_t place = 0; place < keys.size(); place++) {
    sorted[place] = keys[order[place]];
    places[order[place]] = place;
  }
  FlatVector::SetSize(entries, keys.size());

  SelectionVector selection(slots.size());
  for (idx_t slot = 0; slot < slots.size(); slot++) {
    selection.set_index(slot, places[slots[slot]]);
  }
  entries.Slice(selection, slots.size());
}

}  // namespace

VariantBuilder::VariantBuilder(Vector& result)
  : result(result),
    blobs(FlatVector::GetDataMutable<string_t>(VariantVector::GetData(result))),
    row_key_lists(
      FlatVector::GetDataMutable<list_entry_t>(VariantVector::GetKeys(result))),
    row_child_lists(FlatVector::GetDataMutable<list_entry_t>(
      VariantVector::GetChildren(result))),
    row_value_lists(FlatVector::GetDataMutable<list_entry_t>(
      VariantVector::GetValues(result))),
    child_has_key(
      FlatVector::ValidityMutable(VariantVector::GetChildrenKeysIndex(result))),
    blob(StringVector::GetStringAllocator(VariantVector::GetData(result))
           .Allocate(0)),
    dictionary(StringVector::GetStringAllocator(
      ListVector::GetChildMutable(VariantVector::GetKeys(result)))) {
  GrowValues(0);
  GrowChildren(0);
}

void VariantBuilder::GrowValues(idx_t n) {
  auto& values = VariantVector::GetValues(result);
  ListVector::Reserve(values, value_count + n);
  value_capacity = ListVector::GetListCapacity(values);
  type_ids =
    FlatVector::GetDataMutable<uint8_t>(VariantVector::GetValuesTypeId(result));
  byte_offsets = FlatVector::GetDataMutable<uint32_t>(
    VariantVector::GetValuesByteOffset(result));
}

void VariantBuilder::GrowChildren(idx_t n) {
  auto& children = VariantVector::GetChildren(result);
  ListVector::Reserve(children, child_count + n);
  child_capacity = ListVector::GetListCapacity(children);
  child_keys = FlatVector::GetDataMutable<uint32_t>(
    VariantVector::GetChildrenKeysIndex(result));
  child_values = FlatVector::GetDataMutable<uint32_t>(
    VariantVector::GetChildrenValuesIndex(result));
}

void VariantBuilder::GrowBlob(idx_t size) {
  constexpr idx_t LEAST_ROOM = 1024;
  const auto capacity = blob_size + std::max({size, blob_size, LEAST_ROOM});
  blob = StringVector::GetStringAllocator(VariantVector::GetData(result))
           .Reallocate(blob, blob_capacity, capacity);
  blob_capacity = capacity;
}

uint32_t VariantBuilder::KeyIndex(const string_t& key) {
  const auto [entry, is_new] =
    dictionary.emplace({key, static_cast<uint32_t>(keys.size())});
  if (is_new) {
    keys.push_back(entry->first);
  }
  return entry->second;
}

void VariantBuilder::FinishRow(idx_t row) {
  const auto value_total = value_count - row_values;
  if (std::max(blob_size, value_total) > std::numeric_limits<uint32_t>::max()) {
    VariantUtils::ThrowRowTooLarge();
  }
  row_key_lists[row] = list_entry_t(row_keys, key_slots.size() - row_keys);
  row_child_lists[row] = list_entry_t(row_children, child_count - row_children);
  row_value_lists[row] = list_entry_t(row_values, value_total);
  last_row_keys = std::exchange(row_keys, key_slots.size());
  row_children = child_count;
  row_values = value_count;

  blobs[row] =
    string_t(const_char_ptr_cast(blob), static_cast<uint32_t>(blob_size));
  if (!blobs[row].IsInlined()) {
    blob += blob_size;
    blob_capacity -= blob_size;
  }
  blob_size = 0;
}

void VariantBuilder::Finish(idx_t count) {
  StringVector::GetStringAllocator(VariantVector::GetData(result))
    .ShrinkHead(blob_capacity);
  ListVector::SetListSize(VariantVector::GetChildren(result), child_count);
  ListVector::SetListSize(VariantVector::GetValues(result), value_count);
  FinishKeys(VariantVector::GetKeys(result), keys, key_slots);
  FlatVector::SetSize(result, count);
  result.Verify();
}

}  // namespace duckdb
