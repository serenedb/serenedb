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

VariantBuilder::VariantBuilder(Vector& result, const idx_t rows,
                               optional_ptr<const VariantRowSizes> sizes)
  : result(result),
    rows(rows),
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

idx_t VariantBuilder::RoomFor(const idx_t needed) const {
  constexpr idx_t MOST_EXPECTED_PER_ROW = 64;
  const auto expected = needed * rows / (row_count + 1);
  return std::max(needed, std::min(expected, MOST_EXPECTED_PER_ROW * rows));
}

void VariantBuilder::GrowValues(idx_t n) {
  auto& values = VariantVector::GetValues(result);
  ListVector::Reserve(values, RoomFor(value_total + row.value_count + n));
  value_room = ListVector::GetListCapacity(values) - value_total;
  row.type_ids =
    RowsOf<uint8_t>(VariantVector::GetValuesTypeId(result)) + value_total;
  row.byte_offsets =
    RowsOf<uint32_t>(VariantVector::GetValuesByteOffset(result)) + value_total;
}

void VariantBuilder::GrowChildren(idx_t n) {
  auto& children = VariantVector::GetChildren(result);
  ListVector::Reserve(children, RoomFor(child_total + row.child_count + n));
  child_room = ListVector::GetListCapacity(children) - child_total;
  row.child_keys =
    RowsOf<uint32_t>(VariantVector::GetChildrenKeysIndex(result)) + child_total;
  row.child_values =
    RowsOf<uint32_t>(VariantVector::GetChildrenValuesIndex(result)) +
    child_total;
}

void VariantBuilder::GrowKeys(idx_t n) {
  key_slots.resize(std::max<idx_t>(2 * key_slots.size(),
                                   RoomFor(key_total + row.key_count + n)));
  key_room = key_slots.size() - key_total;
  row.key_slots = key_slots.data() + key_total;
}

void VariantBuilder::GrowBytes(idx_t room) {
  constexpr idx_t LEAST_ROOM = 2048;
  auto& heap = HeapOf(result);
  heap.ShrinkHead(byte_room + STRING_COPY_SLACK - row.byte_count);
  byte_room = std::max(room, row.byte_count + LEAST_ROOM);
  row.bytes =
    heap.Reallocate(row.bytes, row.byte_count, byte_room + STRING_COPY_SLACK);
}

void VariantBuilder::GrowRow(idx_t n) {
  constexpr idx_t LARGE_ROW = ArenaAllocator::ARENA_ALLOCATOR_MAX_CAPACITY;
  auto room = row.byte_count + std::max(n, row.byte_count);
  if (sizes && room > LARGE_ROW) {
    const auto [bytes, children] = sizes->SizeOf(row_count);
    if (bytes > MAX_ROW_SIZE) {
      VariantUtils::ThrowRowTooLarge();
    }
    if (bytes >= row.byte_count + n) {
      room = bytes + bytes / 32;
    }
    if (children > row.child_count) {
      const auto more = children - row.child_count;
      Reserve(more, more, 0, 0);
    }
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

void VariantBuilder::EmitJSON(const JSONNode& root, idx_t text_size) {
  constexpr idx_t MAX_NODE_SIZE = 2 * Row::MAX_COUNT_SIZE;
  const auto* node = &root;
  const auto* const end = root.Next();
  const auto count = static_cast<idx_t>(end - node);
  Reserve(count, count, count, text_size + count * MAX_NODE_SIZE);
  auto out = row;
  auto room = byte_room;
  Level level;
  while (true) {
    switch (node->type) {
      case JSONValueType::JSON_NULL:
        out.AddValue(VariantLogicalType::VARIANT_NULL);
        break;
      case JSONValueType::BOOLEAN:
        out.AddValue(node->boolean ? VariantLogicalType::BOOL_TRUE
                                   : VariantLogicalType::BOOL_FALSE);
        break;
      case JSONValueType::UNSIGNED_INTEGER:
        out.AddValue(VariantLogicalType::UINT64);
        out.AddPayload(node->unsigned_integer);
        break;
      case JSONValueType::SIGNED_INTEGER:
        out.AddValue(VariantLogicalType::INT64);
        out.AddPayload(node->signed_integer);
        break;
      case JSONValueType::DOUBLE:
      case JSONValueType::RAW:
        out.AddValue(VariantLogicalType::DOUBLE);
        out.AddPayload(node->GetNumber());
        break;
      case JSONValueType::STRING: {
        const auto needed =
          node->size + static_cast<idx_t>(end - node) * MAX_NODE_SIZE;
        if (needed > room - out.byte_count) [[unlikely]] {
          row = out;
          Reserve(0, 0, 0, needed);
          out = row;
          room = byte_room;
        }
        out.AddValue(VariantLogicalType::VARCHAR);
        out.AddPayload(node->GetString());
        break;
      }
      case JSONValueType::ARRAY:
        levels.push_back(level);
        level = {
          .members = node->size,
          .child = out.AddContainer(VariantLogicalType::ARRAY, node->size)};
        HaveNoKeys(level.child, level.members);
        break;
      case JSONValueType::OBJECT:
        levels.push_back(level);
        level = {.members = node->size,
                 .slot = out.key_count,
                 .value = out.value_count,
                 .keys = node->size};
        level.child = out.AddContainer(VariantLogicalType::OBJECT, node->size);
        out.key_count += node->size;
        break;
      default:
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("Unknown JSON value type in a cast to VARIANT"));
    }
    ++node;
    while (level.members == 0) {
      if (levels.empty()) {
        row = out;
        return;
      }
      if (level.keys > 1 &&
          !KeysDiffer({out.key_slots + level.slot - level.keys, level.keys}))
        [[unlikely]] {
        LeaveOutRepeated(level, out);
      }
      level = levels.back();
      levels.pop_back();
    }
    --level.members;
    if (level.keys != 0) {
      out.child_keys[level.child] = static_cast<uint32_t>(level.slot);
      out.key_slots[level.slot++] = KeyIndex(string_t(node->GetString()));
      ++node;
    }
    out.child_values[level.child++] = static_cast<uint32_t>(out.value_count);
  }
}

bool VariantBuilder::KeysDiffer(std::span<const uint32_t> indexes) {
  const auto object = ++object_count;
  for (const auto index : indexes) {
    if (std::exchange(keys[index].object, object) == object) [[unlikely]] {
      return false;
    }
  }
  return true;
}

void VariantBuilder::LeaveOutRepeated(const Level& object, const Row& row) {
  auto* const indexes = row.key_slots + object.slot - object.keys;
  auto* const values = row.child_values + object.child - object.keys;
  const auto number = ++object_count;
  uint32_t count = 0;
  for (idx_t i = 0; i < object.keys; i++) {
    auto& key = keys[indexes[i]];
    if (std::exchange(key.object, number) == number) {
      values[key.place] = values[i];
      continue;
    }
    key.place = count;
    values[count] = values[i];
    indexes[count] = indexes[i];
    ++count;
  }
  std::fill(values + count, values + object.keys, values[0]);
  std::fill(indexes + count, indexes + object.keys, indexes[0]);

  auto* const size = row.bytes + row.byte_offsets[object.value];
  const auto width =
    EncodingUtil::LEB128Size(static_cast<uint32_t>(object.keys));
  for (idx_t i = 0; i < width; i++) {
    const uint32_t more = i + 1 < width ? 0x80 : 0;
    size[i] = static_cast<uint8_t>(((count >> (7 * i)) & 0x7F) | more);
  }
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
  value_room -= std::exchange(row.value_count, 0);

  child_lists[index] = list_entry_t(child_total, row.child_count);
  child_total += row.child_count;
  row.child_keys += row.child_count;
  row.child_values += row.child_count;
  child_room -= std::exchange(row.child_count, 0);

  key_lists[index] = list_entry_t(key_total, row.key_count);
  key_total += row.key_count;
  row.key_slots += row.key_count;
  key_room -= std::exchange(row.key_count, 0);
  next_key = &first_key;

  blobs[index] = string_t(const_char_ptr_cast(row.bytes),
                          static_cast<uint32_t>(row.byte_count));
  if (!blobs[index].IsInlined()) {
    row.bytes += row.byte_count;
    byte_room -= row.byte_count;
  }
  row.byte_count = 0;
}

void VariantBuilder::Finish() {
  HeapOf(result).ShrinkHead(byte_room + STRING_COPY_SLACK);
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
