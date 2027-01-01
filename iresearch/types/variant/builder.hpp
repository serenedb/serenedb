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

#pragma once

#include <algorithm>
#include <bit>
#include <cstring>
#include <limits>
#include <magic_enum/magic_enum.hpp>
#include <numeric>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/types/date.hpp"
#include "iresearch/types/datetime.hpp"
#include "iresearch/types/decimal.hpp"
#include "iresearch/types/hugeint_t.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/variant/blob_writer.hpp"
#include "iresearch/types/variant/iterator.hpp"
#include "iresearch/types/variant/type_axis.hpp"
#include "iresearch/types/variant/utils.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/owning_string_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/variant.hpp"
#include "iresearch/vector/writer.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Building a VARIANT in a single pass
//===--------------------------------------------------------------------===//
// The canonical (unshredded) VARIANT layout is built directly while traversing
// the source tree once. Rather than a separate "analyze sizes" pass followed by
// an in-place "convert" pass, the blob bytes and the (values / children / keys)
// entries are accumulated into growable buffers, and copied into the result
// vectors once the per-row sizes are known. The data is sourced either from a
// vector<VariantValue>, a VariantIterator (unshredding), or a
// ParquetVariantIterator (the parquet reader).

//! Sentinel marking an array child (whose 'key_id' is NULL)
constexpr uint32_t VARIANT_INVALID_KEY = std::numeric_limits<uint32_t>::max();

//! Accumulates the canonical representation of a single chunk while traversing
//! the source once.
struct VariantBuilder {
  explicit VariantBuilder(OrderedOwningStringMap<uint32_t>& dictionary)
    : dictionary(dictionary) {}

  //! values: (type_id, byte_offset) in pre-order
  irs::ScratchVector<uint8_t> type_ids;
  irs::ScratchVector<uint32_t> byte_offsets;
  //! children: (key_id, value_id) - key_id is VARIANT_INVALID_KEY for array
  //! elements
  irs::ScratchVector<uint32_t> child_key_ids;
  irs::ScratchVector<uint32_t> child_value_ids;
  //! one (unsorted) dictionary index per object-child key slot, those of an
  //! object follow each other
  irs::ScratchVector<uint32_t> key_slots;
  //! the blob of the row currently being built (reused across rows)
  irs::ScratchVector<char> blob;
  //! maps a key string to its (unsorted) dictionary index, owned by the
  //! result's keys vector
  OrderedOwningStringMap<uint32_t>& dictionary;
  //! the key strings by their (unsorted) dictionary index
  std::vector<string_t> keys;

  //! the offsets at which the current row's entries begin
  idx_t row_values = 0;
  idx_t row_children = 0;
  idx_t row_keys = 0;
  //! the offset at which the keys of the row before begin
  idx_t last_row_keys = 0;

  void BeginRow() {
    row_values = type_ids.size();
    row_children = child_value_ids.size();
    last_row_keys = std::exchange(row_keys, key_slots.size());
    blob.clear();
  }
  //! The current value / child / key index, relative to the start of the row
  uint32_t LocalValue() const {
    return NumericCast<uint32_t>(type_ids.size() - row_values);
  }
  uint32_t LocalChild() const {
    return NumericCast<uint32_t>(child_value_ids.size() - row_children);
  }
  uint32_t LocalKey() const {
    return NumericCast<uint32_t>(key_slots.size() - row_keys);
  }

  //! Start a value of 'type_id'; its payload, if any, is appended to 'blob'
  //! next
  void BeginValue(VariantLogicalType type_id) {
    type_ids.push_back(static_cast<uint8_t>(type_id));
    //! 'blob' may already exceed uint32_t mid-row; this offset is only read
    //! once the row is known to fit (checked in BuildVariant once the row is
    //! fully emitted), so a narrowing wrap here is harmless.
    byte_offsets.push_back(static_cast<uint32_t>(blob.size()));
  }

  //! Emit a VARIANT_NULL value
  void EmitNull() { BeginValue(VariantLogicalType::VARIANT_NULL); }

  //! Emit a boolean value
  void EmitBool(bool value) {
    BeginValue(value ? VariantLogicalType::BOOL_TRUE
                     : VariantLogicalType::BOOL_FALSE);
  }

  //! Emit a primitive value of 'type_id'
  template<typename T, typename PAYLOAD = PlainPayload>
  IRS_FORCE_INLINE void Emit(VariantLogicalType type_id, const T& value,
                             const PAYLOAD& payload = {}) {
    BeginValue(type_id);
    Append(value, payload);
  }

  //! Emit an OBJECT value with 'n' children. 'key_fn(i)' returns the (string_t)
  //! key of child i; 'emit_fn(i)' must emit exactly one value for child i.
  template<typename KEY_FN, typename EMIT_FN>
  void EmitObject(idx_t n, KEY_FN&& key_fn, EMIT_FN&& emit_fn) {
    const auto block = BeginObject(n);
    for (idx_t i = 0; i < n; i++) {
      SetKey(block, i, key_fn(i));
      BeginChild(block, i);
      emit_fn(i);
    }
  }

  //! Emit an ARRAY value with 'n' elements. 'emit_fn(i)' must emit exactly one
  //! value for element i.
  template<typename EMIT_FN>
  void EmitArray(idx_t n, EMIT_FN&& emit_fn) {
    const auto block = BeginArray(n);
    for (idx_t i = 0; i < n; i++) {
      BeginChild(block, i);
      emit_fn(i);
    }
  }

  //! Emit an ARRAY of fixed-width values of 'type_id'
  template<typename T>
  void EmitArrayOf(VariantLogicalType type_id, const T* values, idx_t n) {
    const auto block = BeginArray(n);
    const auto first = LocalValue();
    const auto begin = blob.size();
    const auto position = type_ids.size();
    type_ids.resize(position + n);
    byte_offsets.resize(position + n);
    blob.resize(begin + n * sizeof(T));
    memset(type_ids.data() + position, static_cast<uint8_t>(type_id), n);
    memcpy(blob.data() + begin, values, n * sizeof(T));
    auto* const offsets = byte_offsets.data() + position;
    auto* const children = child_value_ids.data() + block;
    for (idx_t i = 0; i < n; i++) {
      offsets[i] = static_cast<uint32_t>(begin + i * sizeof(T));
      children[i] = first + static_cast<uint32_t>(i);
    }
  }

  //! Emit a primitive value sourced from a VariantNode-like cursor. The
  //! fixed-width payload is fetched by value via 'it.GetData<T>()' (chosen by
  //! 'type_id'); strings via 'it.GetString()'; decimals via 'it.GetDecimal()',
  //! whose value is read at the physical type implied by the width.
  template<typename NODE>
  void EmitPrimitiveNode(const NODE& it, VariantLogicalType type_id) {
    BeginValue(type_id);
    irs::ResolveOr<FixedVariantTypes>(
      type_id,
      [&]<typename T> IRS_FORCE_INLINE { Append(it.template GetData<T>()); },
      [&] IRS_FORCE_INLINE { AppendOther(it, type_id); });
  }

  //! Start an ARRAY of 'n' elements, returns the block of its children
  idx_t BeginArray(idx_t n) {
    const auto block = BeginContainer(VariantLogicalType::ARRAY, n);
    std::fill_n(child_key_ids.data() + block, n, VARIANT_INVALID_KEY);
    return block;
  }

  //! Start an OBJECT of 'n' children, returns the block of its children
  idx_t BeginObject(idx_t n) {
    const auto block = BeginContainer(VariantLogicalType::OBJECT, n);
    const auto slot = LocalKey();
    key_slots.resize(key_slots.size() + n);
    std::iota(child_key_ids.data() + block, child_key_ids.data() + block + n,
              slot);
    return block;
  }

  //! Set the key of child 'i' of an OBJECT
  void SetKey(idx_t block, idx_t i, const string_t& key) {
    const auto slot = child_key_ids[block + i];
    key_slots[row_keys + slot] = KeyIndex(key, slot);
  }

  //! The next value is child 'i' of the container
  void BeginChild(idx_t block, idx_t i) {
    child_value_ids[block + i] = LocalValue();
  }

  //! The (unsorted) dictionary index of a key in slot 'slot' of this row. Rows
  //! tend to have the same keys at the same place
  IRS_FORCE_INLINE uint32_t KeyIndex(const string_t& key, idx_t slot) {
    const auto guess = last_row_keys + slot;
    if (guess < row_keys && keys[key_slots[guess]] == key) {
      return key_slots[guess];
    }
    return FindKey(key);
  }

 private:
  template<typename NODE>
  IRS_FORCE_INLINE void AppendOther(const NODE& it,
                                    VariantLogicalType type_id) {
    switch (type_id) {
      case VariantLogicalType::VARIANT_NULL:
      case VariantLogicalType::BOOL_TRUE:
      case VariantLogicalType::BOOL_FALSE:
        break;
      case VariantLogicalType::DECIMAL: {
        const auto decimal = it.GetDecimal();
        irs::Resolve<DecimalTypes>(
          VariantDecimalData::PhysicalTypeOf(decimal.width),
          [&]<typename T> IRS_FORCE_INLINE {
            Append(decimal.template GetValue<T>(),
                   DecimalPayload{decimal.width, decimal.scale});
          });
        break;
      }
      case VariantLogicalType::VARCHAR:
      case VariantLogicalType::BLOB:
      case VariantLogicalType::BIGNUM:
      case VariantLogicalType::BITSTRING:
      case VariantLogicalType::GEOMETRY:
        Append(it.GetString());
        break;
      default:
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("EmitPrimitiveNode: unhandled VariantLogicalType (",
                  static_cast<int>(type_id), ")"));
    }
  }

  template<typename T, typename PAYLOAD = PlainPayload>
  IRS_FORCE_INLINE void Append(const T& value, const PAYLOAD& payload = {}) {
    const auto begin = blob.size();
    blob.resize(begin + VariantValueSize(value, payload));
    WriteVariantValue(data_ptr_cast(blob.data() + begin), value, payload);
  }

  idx_t BeginContainer(VariantLogicalType type_id, idx_t n) {
    Emit(type_id, VariantNestedData{NumericCast<uint32_t>(n), LocalChild()});
    const auto block = child_value_ids.size();
    child_value_ids.resize(block + n);
    child_key_ids.resize(block + n);
    return block;
  }

  IRS_NO_INLINE uint32_t FindKey(const string_t& key) {
    const auto [entry, is_new] =
      dictionary.emplace({key, static_cast<uint32_t>(keys.size())});
    if (is_new) {
      keys.push_back(entry->first);
    }
    return entry->second;
  }
};

//===--------------------------------------------------------------------===//
// Emit (source: a VariantNode-like cursor)
//===--------------------------------------------------------------------===//
//! Traverses VariantNode-like cursors (any type exposing the node concept) into
//! a builder.
template<typename NODE>
class VariantEmitter {
 public:
  void Emit(const NODE& root, VariantBuilder& builder) {
    Begin(root, builder);
    while (!stack.empty()) {
      auto& frame = stack.back();
      if (frame.index == frame.count) {
        stack.pop_back();
        continue;
      }

      const auto i = frame.index++;
      if (const auto* object = std::get_if<ObjectT>(&frame.children)) {
        const auto& [key, position] = frame.keys[i];
        builder.SetKey(frame.block, i, key);
        builder.BeginChild(frame.block, i);
        Begin(object->Value(position), builder);
      } else {
        builder.BeginChild(frame.block, i);
        Begin(std::get<ArrayT>(frame.children)[i], builder);
      }
    }
  }

 private:
  using ObjectT = NODE::Object;
  using ArrayT = NODE::Array;

  struct Frame {
    template<typename CHILDREN>
    Frame(std::in_place_type_t<CHILDREN> type, const NODE& node)
      : children(type, node) {}

    std::variant<ObjectT, ArrayT> children;
    const VariantObjectKey* keys;
    idx_t count;
    idx_t block;
    idx_t index = 0;
  };

  void Begin(const NODE& node, VariantBuilder& builder) {
    if (node.IsNull() || node.IsMissing()) {
      builder.EmitNull();
      return;
    }
    const auto type_id = node.GetTypeId();
    switch (type_id) {
      case VariantLogicalType::OBJECT: {
        const auto depth = stack.size();
        auto& frame = stack.emplace_back(std::in_place_type<ObjectT>, node);
        const auto keys =
          key_sorter.Sort(std::get<ObjectT>(frame.children), depth);
        frame.keys = keys.data();
        frame.count = keys.size();
        frame.block = builder.BeginObject(frame.count);
        break;
      }
      case VariantLogicalType::ARRAY: {
        auto& frame = stack.emplace_back(std::in_place_type<ArrayT>, node);
        frame.count = std::get<ArrayT>(frame.children).size();
        frame.block = builder.BeginArray(frame.count);
        break;
      }
      default:
        builder.EmitPrimitiveNode(node, type_id);
        break;
    }
  }

  std::vector<Frame> stack;
  VariantKeySorter key_sorter;
};

//===--------------------------------------------------------------------===//
// Build driver
//===--------------------------------------------------------------------===//
//! Build the canonical (unshredded) VARIANT 'result' vector for 'count' rows by
//! emitting each row of 'source' (which provides 'bool Emit(idx_t row,
//! VariantBuilder &builder)' returning whether the row is a SQL NULL) into a
//! shared VariantBuilder, then materializing the accumulated buffers.
template<typename SOURCE>
void BuildVariant(SOURCE& source, idx_t count, Vector& result) {
  if (count == 0) {
    return;
  }

  auto& keys = VariantVector::GetKeys(result);
  auto& keys_entry = ListVector::GetChildMutable(keys);
  auto& children = VariantVector::GetChildren(result);
  auto& values = VariantVector::GetValues(result);
  auto& blob_vector = VariantVector::GetData(result);
  auto blob_writer = FlatVector::Writer<string_t>(blob_vector, count);

  //! The dictionary is backed by the keys vector's string allocator so the
  //! finalized keys are owned by the result (see FinalizeVariantKeys).
  OrderedOwningStringMap<uint32_t> dictionary(
    StringVector::GetStringAllocator(keys_entry));
  VariantBuilder builder(dictionary);

  auto* const keys_entries = FlatVector::GetDataMutable<list_entry_t>(keys);
  auto* const children_entries =
    FlatVector::GetDataMutable<list_entry_t>(children);
  auto* const values_entries = FlatVector::GetDataMutable<list_entry_t>(values);

  for (idx_t row = 0; row < count; row++) {
    builder.BeginRow();
    const bool is_null = source.Emit(row, builder);
    const auto blob_size = builder.blob.size();
    if (blob_size > std::numeric_limits<uint32_t>::max()) {
      VariantUtils::ThrowRowTooLarge();
    }
    blob_writer.WriteValue(
      string_t(builder.blob.data(), static_cast<uint32_t>(blob_size)));
    if (is_null) {
      //! SPEC: If a Variant is missing in a context where a value is required,
      //! readers must return a Variant null
      FlatVector::SetNull(result, row, true);
    }
    keys_entries[row] = list_entry_t(builder.row_keys, builder.LocalKey());
    children_entries[row] =
      list_entry_t(builder.row_children, builder.LocalChild());
    values_entries[row] =
      list_entry_t(builder.row_values, builder.LocalValue());
  }

  auto total_keys = builder.key_slots.size();
  auto total_children = builder.child_value_ids.size();
  auto total_values = builder.type_ids.size();

  //! Size the list child vectors now that the totals are known
  ListVector::Reserve(keys, total_keys);
  ListVector::SetListSize(keys, total_keys);
  ListVector::Reserve(children, total_children);
  ListVector::SetListSize(children, total_children);
  ListVector::Reserve(values, total_values);
  ListVector::SetListSize(values, total_values);

  VariantVectorData variant_data(result);

  //! values
  if (total_values) {
    memcpy(variant_data.type_ids_data, builder.type_ids.data(),
           total_values * sizeof(uint8_t));
    memcpy(variant_data.byte_offset_data, builder.byte_offsets.data(),
           total_values * sizeof(uint32_t));
  }

  //! children
  if (total_children) {
    memcpy(variant_data.values_index_data, builder.child_value_ids.data(),
           total_children * sizeof(uint32_t));
    memcpy(variant_data.keys_index_data, builder.child_key_ids.data(),
           total_children * sizeof(uint32_t));
  }
  for (idx_t i = 0; i < total_children; i++) {
    if (builder.child_key_ids[i] == VARIANT_INVALID_KEY) {
      variant_data.keys_index_validity.SetInvalid(i);
    }
  }

  //! keys: map each key slot to its (unsorted) dictionary index, then finalize
  //! (sort + remap)
  SelectionVector keys_selvec(total_keys);
  std::copy_n(builder.key_slots.data(), total_keys, keys_selvec.data());
  VariantUtils::FinalizeVariantKeys(result, dictionary, keys_selvec,
                                    total_keys);
  keys_entry.Slice(keys_selvec, total_keys);

  FlatVector::SetSize(result, count);
  result.Verify();
}

//! Build an all-NULL canonical (unshredded) VARIANT vector with no
//! values/children/keys. Used as the unshredded pool of a SHREDDED vector when
//! a chunk has no leftover data: the pool is never consulted, so only its
//! structural validity matters. Far cheaper than BuildVariant (no per-row
//! traversal / key finalize).
inline void BuildEmptyVariant(idx_t count, Vector& result) {
  if (count == 0) {
    return;
  }
  //! Every row is a (never-consulted) VARIANT NULL; the real row validity lives
  //! on the shredded component. The pool is never read, so represent it as a
  //! single constant NULL (children come along as NULL for free).
  ConstantVector::SetNull(result, count_t(count));
}

}  // namespace duckdb
