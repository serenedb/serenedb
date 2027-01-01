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
#include <cstring>
#include <numeric>
#include <span>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/variant/blob_writer.hpp"
#include "iresearch/types/variant/iterator.hpp"
#include "iresearch/types/variant/type_axis.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/owning_string_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// VariantBuilder
//===--------------------------------------------------------------------===//
// Single-pass writer of a VARIANT vector: the rows are emitted one after the
// other straight into the lists and the heap of the result. The data is sourced
// either from a column of any type (the cast), a VariantIterator (unshredding),
// or a ParquetVariantIterator (the parquet reader).

class VariantBuilder {
 public:
  explicit VariantBuilder(Vector& result);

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
    BeginArrayOfPrimitives(n);
    if (n > value_capacity - value_count) [[unlikely]] {
      GrowValues(n);
    }
    auto* const offsets = byte_offsets + value_count;
    for (idx_t i = 0; i < n; i++) {
      offsets[i] = static_cast<uint32_t>(blob_size + i * sizeof(T));
    }
    memset(type_ids + value_count, static_cast<uint8_t>(type_id), n);
    value_count += n;
    memcpy(AddBytes(n * sizeof(T)), values, n * sizeof(T));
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
  IRS_FORCE_INLINE idx_t BeginArray(idx_t n) {
    const auto block = BeginContainer(VariantLogicalType::ARRAY, n);
    child_has_key.SetInvalidRange(block, block + n);
    return block;
  }

  //! Start an ARRAY of 'n' elements that are single values
  IRS_FORCE_INLINE void BeginArrayOfPrimitives(idx_t n) {
    const auto block = BeginArray(n);
    std::iota(child_values + block, child_values + block + n, LocalValue());
  }

  //! Start an OBJECT of 'n' children, returns the block of its children
  IRS_FORCE_INLINE idx_t BeginObject(idx_t n) {
    const auto block = BeginContainer(VariantLogicalType::OBJECT, n);
    std::iota(child_keys + block, child_keys + block + n,
              static_cast<uint32_t>(key_slots.size() - row_keys));
    key_slots.resize(key_slots.size() + n);
    return block;
  }

  //! Start an OBJECT with the 'n' keys an object before has from 'slot' on
  IRS_FORCE_INLINE idx_t BeginObjectLike(idx_t slot, idx_t n) {
    const auto block = BeginObject(n);
    std::copy_n(key_slots.data() + slot, n, key_slots.end() - n);
    return block;
  }

  //! Start an OBJECT with the keys of these (unsorted) dictionary indexes
  IRS_FORCE_INLINE idx_t BeginObject(std::span<const uint32_t> keys) {
    const auto block = BeginObject(keys.size());
    std::copy(keys.begin(), keys.end(), key_slots.end() - keys.size());
    return block;
  }

  //! Set the key of child 'i' of an OBJECT
  IRS_FORCE_INLINE void SetKey(idx_t block, idx_t i, const string_t& key) {
    const auto slot = child_keys[block + i];
    key_slots[row_keys + slot] = KeyIndex(key, slot);
  }

  //! The next value is child 'i' of the container
  IRS_FORCE_INLINE void BeginChild(idx_t block, idx_t i) {
    child_values[block + i] = LocalValue();
  }

  //! The current value, relative to the start of the row
  uint32_t LocalValue() const {
    return static_cast<uint32_t>(value_count - row_values);
  }

  //! The (unsorted) dictionary index of a key, it is remapped to the sorted one
  //! at the end
  uint32_t KeyIndex(const string_t& key);

  //! The offset of the next key slot, and the keys of the slots before it
  idx_t KeySlots() const { return key_slots.size(); }
  const string_t& KeyOfSlot(idx_t slot) const { return keys[key_slots[slot]]; }

  void FinishRow(idx_t row);
  void Finish(idx_t count);

 private:
  //! Start a value of 'type_id'; its payload, if any, is appended next. The row
  //! may already exceed uint32_t here; these offsets are only read once it is
  //! known to fit (checked in FinishRow), so a narrowing wrap is harmless.
  IRS_FORCE_INLINE void BeginValue(VariantLogicalType type_id) {
    if (value_count == value_capacity) [[unlikely]] {
      GrowValues(1);
    }
    const auto position = value_count++;
    byte_offsets[position] = static_cast<uint32_t>(blob_size);
    type_ids[position] = static_cast<uint8_t>(type_id);
  }

  IRS_FORCE_INLINE idx_t BeginContainer(VariantLogicalType type_id, idx_t n) {
    Emit(type_id,
         VariantNestedData{static_cast<uint32_t>(n),
                           static_cast<uint32_t>(child_count - row_children)});
    if (n > child_capacity - child_count) [[unlikely]] {
      GrowChildren(n);
    }
    return std::exchange(child_count, child_count + n);
  }

  IRS_FORCE_INLINE data_ptr_t AddBytes(idx_t size) {
    if (size > blob_capacity - blob_size) [[unlikely]] {
      GrowBlob(size);
    }
    return blob + std::exchange(blob_size, blob_size + size);
  }

  template<typename T, typename PAYLOAD = PlainPayload>
  IRS_FORCE_INLINE void Append(const T& value, const PAYLOAD& payload = {}) {
    WriteVariantValue(AddBytes(VariantValueSize(value, payload)), value,
                      payload);
  }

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

  //! Rows tend to have the same keys at the same place
  IRS_FORCE_INLINE uint32_t KeyIndex(const string_t& key, idx_t slot) {
    const auto guess = last_row_keys + slot;
    if (guess < row_keys && KeyOfSlot(guess) == key) {
      return key_slots[guess];
    }
    return KeyIndex(key);
  }

  void GrowValues(idx_t n);
  void GrowChildren(idx_t n);
  void GrowBlob(idx_t size);

  Vector& result;

  //! the entries of the rows
  string_t* const blobs;
  list_entry_t* const row_key_lists;
  list_entry_t* const row_child_lists;
  list_entry_t* const row_value_lists;

  //! values: (type_id, byte_offset) in pre-order
  uint8_t* type_ids;
  uint32_t* byte_offsets;
  idx_t value_count = 0;
  idx_t value_capacity = 0;

  //! children: (key_id, value_id), an array element has no key_id
  uint32_t* child_keys;
  uint32_t* child_values;
  ValidityMask& child_has_key;
  idx_t child_count = 0;
  idx_t child_capacity = 0;

  //! the bytes of the row currently being built, the last allocation in the
  //! heap of the result
  data_ptr_t blob;
  idx_t blob_size = 0;
  idx_t blob_capacity = 0;

  //! the offsets at which the entries of the current row begin, and the keys of
  //! the row before
  idx_t row_values = 0;
  idx_t row_children = 0;
  idx_t row_keys = 0;
  idx_t last_row_keys = 0;

  //! one (unsorted) dictionary index per object-child key slot, those of an
  //! object follow each other
  irs::ScratchVector<sel_t> key_slots;
  //! maps a key string to its (unsorted) dictionary index, owned by the
  //! result's keys vector
  OwningStringMap<uint32_t> dictionary;
  //! the key strings by their (unsorted) dictionary index
  std::vector<string_t> keys;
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
//! VariantBuilder &builder)' returning whether the row is a SQL NULL).
template<typename SOURCE>
void BuildVariant(SOURCE& source, idx_t count, Vector& result) {
  if (count == 0) {
    return;
  }
  VariantBuilder builder{result};
  for (idx_t row = 0; row < count; row++) {
    if (source.Emit(row, builder)) {
      //! SPEC: If a Variant is missing in a context where a value is required,
      //! readers must return a Variant null
      FlatVector::SetNull(result, row, true);
    }
    builder.FinishRow(row);
  }
  builder.Finish(count);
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
