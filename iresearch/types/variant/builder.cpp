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

#include <limits>

#include "iresearch/types/variant/utils.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/variant.hpp"

namespace duckdb {
namespace {

constexpr idx_t MAX_ROW_SIZE = std::numeric_limits<uint32_t>::max();

ArenaAllocator& HeapOf(Vector& result) {
  return StringVector::GetStringAllocator(VariantVector::GetData(result));
}

template<typename T>
T* RowsOf(Vector& column) {
  return FlatVector::GetDataMutable<T>(column);
}

}  // namespace

VariantBuilder::VariantBuilder(Vector& result,
                               optional_ptr<const VariantRowSizes> sizes)
  : result(result),
    sizes(sizes),
    child_has_key(
      FlatVector::ValidityMutable(VariantVector::GetChildrenKeysIndex(result))),
    blobs(RowsOf<string_t>(VariantVector::GetData(result))),
    key_lists(RowsOf<list_entry_t>(VariantVector::GetKeys(result))),
    child_lists(RowsOf<list_entry_t>(VariantVector::GetChildren(result))),
    value_lists(RowsOf<list_entry_t>(VariantVector::GetValues(result))),
    dictionary(StringVector::GetStringAllocator(
      ListVector::GetChildMutable(VariantVector::GetKeys(result)))) {
  GrowValues(0);
  GrowChildren(0);
  row.bytes = HeapOf(result).Allocate(STRING_COPY_SLACK);
}

void VariantBuilder::GrowValues(idx_t n) {
  auto& values = VariantVector::GetValues(result);
  ListVector::Reserve(values, value_total + row.value_count + n);
  row.value_room = ListVector::GetListCapacity(values) - value_total;
  row.type_ids =
    RowsOf<uint8_t>(VariantVector::GetValuesTypeId(result)) + value_total;
  row.byte_offsets =
    RowsOf<uint32_t>(VariantVector::GetValuesByteOffset(result)) + value_total;
}

void VariantBuilder::GrowChildren(idx_t n) {
  auto& children = VariantVector::GetChildren(result);
  ListVector::Reserve(children, child_total + row.child_count + n);
  row.child_room = ListVector::GetListCapacity(children) - child_total;
  row.child_keys =
    RowsOf<uint32_t>(VariantVector::GetChildrenKeysIndex(result)) + child_total;
  row.child_values =
    RowsOf<uint32_t>(VariantVector::GetChildrenValuesIndex(result)) +
    child_total;
}

void VariantBuilder::GrowKeys(idx_t n) {
  key_slots.resize(
    std::max(2 * key_slots.size(), key_total + row.key_count + n));
  row.key_room = key_slots.size() - key_total;
  row.key_slots = key_slots.data() + key_total;
}

void VariantBuilder::GrowBytes(idx_t room) {
  constexpr idx_t LEAST_ROOM = 2048;
  auto& heap = HeapOf(result);
  heap.ShrinkHead(row.byte_room + STRING_COPY_SLACK - row.byte_count);
  row.byte_room = std::max(room, row.byte_count + LEAST_ROOM);
  row.bytes = heap.Reallocate(row.bytes, row.byte_count,
                              row.byte_room + STRING_COPY_SLACK);
}

void VariantBuilder::GrowRow(idx_t n) {
  constexpr idx_t LARGE_ROW = ArenaAllocator::ARENA_ALLOCATOR_MAX_CAPACITY;
  auto room = row.byte_count + std::max(n, row.byte_count);
  if (sizes && room > LARGE_ROW) {
    const auto size = sizes->SizeOf(row_count);
    if (size > MAX_ROW_SIZE) {
      VariantUtils::ThrowRowTooLarge();
    }
    room = std::max(row.byte_count + n, size + size / 32);
  }
  GrowBytes(room);
}

uint32_t VariantBuilder::FindKey(const string_t& key) {
  const auto [entry, is_new] =
    dictionary.emplace({key, static_cast<uint32_t>(keys.size())});
  *next_key = entry->second;
  if (is_new) {
    keys.push_back({entry->first});
  }
  next_key = &keys[entry->second].next;
  return entry->second;
}

void VariantBuilder::FinishRow() {
  if (std::max(row.byte_count, row.value_count) > MAX_ROW_SIZE) {
    VariantUtils::ThrowRowTooLarge();
  }
  const auto index = row_count++;
  value_lists[index] = list_entry_t(value_total, row.value_count);
  value_total += row.value_count;
  row.type_ids += row.value_count;
  row.byte_offsets += row.value_count;
  row.value_room -= std::exchange(row.value_count, 0);

  child_lists[index] = list_entry_t(child_total, row.child_count);
  child_total += row.child_count;
  row.child_keys += row.child_count;
  row.child_values += row.child_count;
  row.child_room -= std::exchange(row.child_count, 0);

  key_lists[index] = list_entry_t(key_total, row.key_count);
  key_total += row.key_count;
  row.key_slots += row.key_count;
  row.key_room -= std::exchange(row.key_count, 0);
  next_key = &first_key;

  blobs[index] = string_t(const_char_ptr_cast(row.bytes),
                          static_cast<uint32_t>(row.byte_count));
  if (!blobs[index].IsInlined()) {
    row.bytes += row.byte_count;
    row.byte_room -= row.byte_count;
  }
  row.byte_count = 0;
}

void VariantBuilder::Finish() {
  HeapOf(result).ShrinkHead(row.byte_room + STRING_COPY_SLACK);
  ListVector::SetListSize(VariantVector::GetChildren(result), child_total);
  ListVector::SetListSize(VariantVector::GetValues(result), value_total);

  irs::ScratchVector<uint32_t> order(keys.size());
  absl::c_iota(order, 0);
  irs::ordering::UnstableSort(std::span{order},
                              [&](uint32_t left, uint32_t right) {
                                return keys[left].text < keys[right].text;
                              });
  auto& key_list = VariantVector::GetKeys(result);
  ListVector::Reserve(key_list, keys.size());
  auto& texts = ListVector::GetChildMutable(key_list);
  auto* const sorted = RowsOf<string_t>(texts);
  for (uint32_t place = 0; place < keys.size(); place++) {
    sorted[place] = keys[order[place]].text;
    keys[order[place]].next = place;
  }
  FlatVector::SetSize(texts, keys.size());
  SelectionVector places(key_total);
  for (idx_t slot = 0; slot < key_total; slot++) {
    places.set_index(slot, keys[key_slots[slot]].next);
  }
  texts.Slice(places, key_total);

  FlatVector::SetSize(result, row_count);
  result.Verify();
}

}  // namespace duckdb
