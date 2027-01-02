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
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/string_copy.hpp"
#include "iresearch/types/variant/iterator.hpp"
#include "iresearch/types/variant/type_axis.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/owning_string_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/json/document.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/serializer/encoding_util.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

struct PlainPayload {};

struct EnumPayload {
  const string_t* values;
};

struct DecimalPayload {
  uint32_t width;
  uint32_t scale;
};

struct VariantSize {
  idx_t bytes = 0;
  idx_t children = 0;

  void AddText(const string_t& text) {
    bytes += EncodingUtil::LEB128Size(static_cast<uint32_t>(text.GetSize())) +
             text.GetSize();
  }

  void AddContainer(idx_t n) {
    bytes += EncodingUtil::LEB128Size(static_cast<uint32_t>(n));
    if (n != 0) {
      bytes += EncodingUtil::LEB128Size(static_cast<uint32_t>(children));
    }
    children += n;
  }
};

class VariantRowSizes {
 public:
  virtual ~VariantRowSizes() = default;

  virtual VariantSize SizeOf(idx_t row) const = 0;
};

//===--------------------------------------------------------------------===//
// VariantBuilder
//===--------------------------------------------------------------------===//
// Single-pass writer of a VARIANT vector: the rows are emitted one after the
// other straight into the lists and the heap of the result. The data is sourced
// either from a column of any type (the cast), a VariantIterator (unshredding),
// or a ParquetVariantIterator (the parquet reader).

class VariantBuilder {
 public:
  VariantBuilder(Vector& result, idx_t rows,
                 optional_ptr<const VariantRowSizes> sizes = nullptr);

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
    AddPayload(value, payload);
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
    Reserve(n, 0, 0, 0);
    ReserveBytes(n * sizeof(T));
    auto* const offsets = row.byte_offsets + row.value_count;
    for (idx_t i = 0; i < n; i++) {
      offsets[i] = static_cast<uint32_t>(row.byte_count + i * sizeof(T));
    }
    memset(row.type_ids + row.value_count, static_cast<uint8_t>(type_id), n);
    memcpy(row.bytes + row.byte_count, values, n * sizeof(T));
    row.value_count += n;
    row.byte_count += n * sizeof(T);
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
      [&]<typename T> IRS_FORCE_INLINE {
        AddPayload(it.template GetData<T>());
      },
      [&] IRS_FORCE_INLINE { AddOther(it, type_id); });
  }

  void EmitJSON(const JSONNode& root, idx_t text_size);

  //! Start an ARRAY of 'n' elements, returns the first of its children
  IRS_FORCE_INLINE idx_t BeginArray(idx_t n) {
    const auto block = BeginContainer(VariantLogicalType::ARRAY, n);
    HaveNoKeys(block, n);
    return block;
  }

  IRS_FORCE_INLINE void BeginArrayOfPrimitives(idx_t n) {
    const auto block = BeginArray(n);
    std::iota(row.child_values + block, row.child_values + block + n,
              LocalValue());
  }

  //! Start an OBJECT of 'n' children, returns the first of its children
  IRS_FORCE_INLINE idx_t BeginObject(idx_t n) {
    Reserve(0, 0, n, 0);
    const auto block = BeginContainer(VariantLogicalType::OBJECT, n);
    std::iota(row.child_keys + block, row.child_keys + block + n,
              static_cast<uint32_t>(row.key_count));
    row.key_count += n;
    return block;
  }

  IRS_FORCE_INLINE idx_t BeginObject(std::span<const uint32_t> indexes) {
    const auto block = BeginObject(indexes.size());
    absl::c_copy(indexes, row.key_slots + row.key_count - indexes.size());
    return block;
  }

  //! Set the key of child 'i' of an OBJECT
  IRS_FORCE_INLINE void SetKey(idx_t block, idx_t i, const string_t& key) {
    row.key_slots[row.child_keys[block + i]] = KeyIndex(key);
  }

  //! The next value is child 'i' of the container
  IRS_FORCE_INLINE void BeginChild(idx_t block, idx_t i) {
    row.child_values[block + i] = LocalValue();
  }

  //! The current value, relative to the start of the row
  uint32_t LocalValue() const { return static_cast<uint32_t>(row.value_count); }

  //! The (unsorted) dictionary index of a key, it is remapped to the sorted one
  //! at the end
  IRS_FORCE_INLINE uint32_t KeyIndex(const string_t& key) {
    const auto guess = *next_key;
    if (guess == keys.size() || !(keys[guess].text == key)) [[unlikely]] {
      return FindKey(key);
    }
    next_key = &keys[guess].next;
    return guess;
  }

  VariantSize RowSize() const { return {row.byte_count, row.child_count}; }

  void FinishRow();
  void Finish();

 private:
  struct Row {
    static constexpr idx_t MAX_COUNT_SIZE =
      EncodingUtil::MaxLEB128Size<uint32_t>();

    //! values: (type_id, byte_offset) in pre-order
    uint8_t* type_ids = nullptr;
    uint32_t* byte_offsets = nullptr;
    idx_t value_count = 0;

    //! children: (key_id, value_id), an array element has no key_id
    uint32_t* child_keys = nullptr;
    uint32_t* child_values = nullptr;
    idx_t child_count = 0;

    //! one (unsorted) dictionary index per object-child key slot, those of an
    //! object follow each other
    uint32_t* key_slots = nullptr;
    idx_t key_count = 0;

    //! the payloads
    data_ptr_t bytes = nullptr;
    idx_t byte_count = 0;

    //! Start a value of 'type_id'; its payload, if any, is added next. The row
    //! may already exceed uint32_t here; this offset is only read once the row
    //! is known to fit (checked in FinishRow), so a narrowing wrap is harmless.
    IRS_FORCE_INLINE void AddValue(VariantLogicalType type_id) {
      byte_offsets[value_count] = static_cast<uint32_t>(byte_count);
      type_ids[value_count] = static_cast<uint8_t>(type_id);
      ++value_count;
    }

    template<typename T, typename PAYLOAD = PlainPayload>
    IRS_FORCE_INLINE void AddPayload(const T& value,
                                     const PAYLOAD& payload = {}) {
      if constexpr (std::is_same_v<PAYLOAD, EnumPayload>) {
        AddPayload(payload.values[value]);
      } else if constexpr (std::is_same_v<T, string_t>) {
        AddCount(static_cast<uint32_t>(value.GetSize()));
        CopyStringWithSlack(bytes + byte_count, value);
        byte_count += value.GetSize();
      } else if constexpr (std::is_same_v<T, std::string_view>) {
        AddCount(static_cast<uint32_t>(value.size()));
        CopyBytesWithSlack(bytes + byte_count, value.data(), value.size());
        byte_count += value.size();
      } else if constexpr (!std::is_same_v<T, bool>) {
        if constexpr (std::is_same_v<PAYLOAD, DecimalPayload>) {
          AddCount(payload.width);
          AddCount(payload.scale);
        }
        Store(value, bytes + byte_count);
        byte_count += sizeof(T);
      }
    }

    //! Start an OBJECT or ARRAY of 'n' children, returns the first of them
    IRS_FORCE_INLINE idx_t AddContainer(VariantLogicalType type_id, idx_t n) {
      AddValue(type_id);
      AddCount(static_cast<uint32_t>(n));
      if (n != 0) {
        AddCount(static_cast<uint32_t>(child_count));
      }
      return std::exchange(child_count, child_count + n);
    }

   private:
    IRS_FORCE_INLINE void AddCount(uint32_t count) {
      byte_count +=
        EncodingUtil::EncodeUnsignedLEB128(bytes + byte_count, count);
    }
  };

  struct Key {
    string_t text;
    idx_t object = 0;
    uint32_t place = 0;
    uint32_t next = 0;
  };

  struct Level {
    idx_t members = 0;
    idx_t child = 0;
    idx_t slot = 0;
    idx_t value = 0;
    idx_t keys = 0;
  };

  void HaveNoKeys(idx_t block, idx_t n) {
    child_has_key.SetInvalidRange(child_total + block, child_total + block + n);
  }

  IRS_FORCE_INLINE void Reserve(idx_t values, idx_t children, idx_t keys,
                                idx_t bytes) {
    if (values > value_room - row.value_count) [[unlikely]] {
      GrowValues(values);
    }
    if (children > child_room - row.child_count) [[unlikely]] {
      GrowChildren(children);
    }
    if (keys > key_room - row.key_count) [[unlikely]] {
      GrowKeys(keys);
    }
    if (bytes > byte_room - row.byte_count) [[unlikely]] {
      GrowBytes(row.byte_count + std::max(bytes, row.byte_count));
    }
  }

  bool KeysDiffer(std::span<const uint32_t> indexes);
  void LeaveOutRepeated(const Level& object, const Row& row);

  IRS_FORCE_INLINE void BeginValue(VariantLogicalType type_id) {
    Reserve(1, 0, 0, 0);
    row.AddValue(type_id);
  }

  IRS_FORCE_INLINE idx_t BeginContainer(VariantLogicalType type_id, idx_t n) {
    Reserve(1, n, 0, 0);
    ReserveBytes(2 * Row::MAX_COUNT_SIZE);
    return row.AddContainer(type_id, n);
  }

  template<typename T, typename PAYLOAD = PlainPayload>
  IRS_FORCE_INLINE void AddPayload(const T& value,
                                   const PAYLOAD& payload = {}) {
    ReserveBytes(MaxPayloadSize(value, payload));
    row.AddPayload(value, payload);
  }

  IRS_FORCE_INLINE void ReserveBytes(idx_t n) {
    if (n > byte_room - row.byte_count) [[unlikely]] {
      GrowRow(n);
    }
  }

  template<typename T, typename PAYLOAD>
  static idx_t MaxPayloadSize(const T& value, const PAYLOAD& payload) {
    if constexpr (std::is_same_v<PAYLOAD, EnumPayload>) {
      return MaxPayloadSize(payload.values[value], PlainPayload{});
    } else if constexpr (std::is_same_v<T, string_t>) {
      return Row::MAX_COUNT_SIZE + value.GetSize();
    } else if constexpr (std::is_same_v<T, std::string_view>) {
      return Row::MAX_COUNT_SIZE + value.size();
    } else {
      return 2 * Row::MAX_COUNT_SIZE + sizeof(T);
    }
  }

  template<typename NODE>
  IRS_FORCE_INLINE void AddOther(const NODE& it, VariantLogicalType type_id) {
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
            AddPayload(decimal.template GetValue<T>(),
                       DecimalPayload{decimal.width, decimal.scale});
          });
        break;
      }
      case VariantLogicalType::VARCHAR:
      case VariantLogicalType::BLOB:
      case VariantLogicalType::BIGNUM:
      case VariantLogicalType::BITSTRING:
      case VariantLogicalType::GEOMETRY:
      case VariantLogicalType::GEOGRAPHY:
        AddPayload(it.GetString());
        break;
      default:
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("EmitPrimitiveNode: unhandled VariantLogicalType (",
                  static_cast<int>(type_id), ")"));
    }
  }

  uint32_t FindKey(const string_t& key);
  //! The room for 'needed' entries and those of the rows to come
  idx_t RoomFor(idx_t needed) const;
  void GrowValues(idx_t n);
  void GrowChildren(idx_t n);
  void GrowKeys(idx_t n);
  void GrowBytes(idx_t room);
  void GrowRow(idx_t n);

  Vector& result;
  const idx_t rows;
  const optional_ptr<const VariantRowSizes> sizes;
  ValidityMask& child_has_key;

  Row row;
  idx_t value_room = 0;
  idx_t child_room = 0;
  idx_t key_room = 0;
  idx_t byte_room = 0;
  idx_t row_count = 0;
  idx_t object_count = 0;
  idx_t value_total = 0;
  idx_t child_total = 0;
  idx_t key_total = 0;

  string_t* const blobs;
  list_entry_t* const key_lists;
  list_entry_t* const child_lists;
  list_entry_t* const value_lists;

  irs::ScratchVector<uint32_t> key_slots;
  //! maps a key string to its (unsorted) dictionary index, owned by the
  //! result's keys vector
  OwningStringMap<uint32_t> dictionary;
  std::vector<Key> keys;
  std::vector<Level> levels;
  uint32_t first_key = 0;
  uint32_t* next_key = &first_key;
};

//===--------------------------------------------------------------------===//
// Emit (source: a VariantNode-like cursor)
//===--------------------------------------------------------------------===//
//! Traverses VariantNode-like cursors (any type exposing the node concept) into
//! a builder.
template<typename NODE>
class VariantEmitter {
 public:
  template<typename BUILDER>
  void Emit(const NODE& root, BUILDER& builder) {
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

  template<typename BUILDER>
  void Begin(const NODE& node, BUILDER& builder) {
    if (node.IsNull() || node.IsMissing()) {
      builder.EmitNull();
      return;
    }
    if constexpr (std::is_same_v<NODE, VariantNode>) {
      if (const auto* plain = node.GetUnshredded()) {
        plain_emitter.Emit(*plain, builder);
        return;
      }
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

  struct Nothing {};

  std::vector<Frame> stack;
  VariantKeySorter key_sorter;
  [[no_unique_address]] std::conditional_t<std::is_same_v<NODE, VariantNode>,
                                           VariantEmitter<PlainVariantNode>,
                                           Nothing> plain_emitter;
};

//===--------------------------------------------------------------------===//
// Build driver
//===--------------------------------------------------------------------===//
//! Build the canonical (unshredded) VARIANT 'result' vector for 'count' rows by
//! emitting each row of 'source' (which provides 'bool Emit(idx_t row,
//! VariantBuilder &builder)' returning whether the row is a SQL NULL).
template<typename SOURCE>
void BuildVariant(SOURCE& source, idx_t count, Vector& result,
                  optional_ptr<const VariantRowSizes> sizes = nullptr) {
  if (count == 0) {
    return;
  }
  VariantBuilder builder{result, count, sizes};
  for (idx_t row = 0; row < count; row++) {
    if (source.Emit(row, builder)) {
      //! SPEC: If a Variant is missing in a context where a value is required,
      //! readers must return a Variant null
      FlatVector::SetNull(result, row, true);
    }
    builder.FinishRow();
  }
  builder.Finish();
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
