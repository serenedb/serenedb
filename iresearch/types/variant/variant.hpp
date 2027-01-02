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

#include <string>

#include "iresearch/types/decimal.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/serializer/encoding_util.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "iresearch/vector/variant.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

enum class VariantChildLookupMode : uint8_t {
  INVALID,
  BY_KEY,
  BY_INDEX,
};

struct VariantPathComponent {
 public:
  explicit VariantPathComponent()
    : lookup_mode(VariantChildLookupMode::INVALID) {}
  explicit VariantPathComponent(std::string_view key)
    : lookup_mode(VariantChildLookupMode::BY_KEY), key(key) {}
  explicit VariantPathComponent(uint32_t index)
    : lookup_mode(VariantChildLookupMode::BY_INDEX), index(index) {}

  bool operator==(const VariantPathComponent& other) const {
    if (lookup_mode != other.lookup_mode) {
      return false;
    }
    switch (lookup_mode) {
      case VariantChildLookupMode::BY_KEY:
        return key == other.key;
      case VariantChildLookupMode::BY_INDEX:
        return index == other.index;
      default:
        return false;
    }
  }

 public:
  VariantChildLookupMode lookup_mode;
  uint32_t index;
  std::string key;
};

struct VariantNestedData {
  //! The amount of children in the nested structure
  uint32_t child_count;
  //! Index of the first child
  uint32_t children_idx;
};

struct VariantDecimalData {
 public:
  VariantDecimalData(uint32_t width, uint32_t scale, const_data_ptr_t value_ptr)
    : width(width), scale(scale), value_ptr(value_ptr) {}

 public:
  static constexpr PhysicalType PhysicalTypeOf(uint32_t width) {
    if (width > DecimalWidth<int64_t>::max) {
      return PhysicalType::INT128;
    } else if (width > DecimalWidth<int32_t>::max) {
      return PhysicalType::INT64;
    } else if (width > DecimalWidth<int16_t>::max) {
      return PhysicalType::INT32;
    }
    return PhysicalType::INT16;
  }
  PhysicalType GetPhysicalType() const { return PhysicalTypeOf(width); }
  template<typename T>
  T GetValue() const {
    return Load<T>(value_ptr);
  }

 public:
  uint32_t width;
  uint32_t scale;
  const_data_ptr_t value_ptr = nullptr;
};

enum class VariantLogicalType : uint8_t {
  VARIANT_NULL = 0,
  BOOL_TRUE = 1,
  BOOL_FALSE = 2,
  INT8 = 3,
  INT16 = 4,
  INT32 = 5,
  INT64 = 6,
  INT128 = 7,
  UINT8 = 8,
  UINT16 = 9,
  UINT32 = 10,
  UINT64 = 11,
  UINT128 = 12,
  FLOAT = 13,
  DOUBLE = 14,
  DECIMAL = 15,
  VARCHAR = 16,
  BLOB = 17,
  UUID = 18,
  DATE = 19,
  TIME_MICROS = 20,
  TIME_NANOS = 21,
  TIMESTAMP_SEC = 22,
  TIMESTAMP_MILIS = 23,
  TIMESTAMP_MICROS = 24,
  TIMESTAMP_NANOS = 25,
  TIME_MICROS_TZ = 26,
  TIMESTAMP_MICROS_TZ = 27,
  INTERVAL = 28,
  OBJECT = 29,
  ARRAY = 30,
  BIGNUM = 31,
  BITSTRING = 32,
  GEOMETRY = 33,
  TIMESTAMP_NANOS_TZ = 34,
  GEOGRAPHY = 35,
  ENUM_SIZE, /* always kept as last item of the enum */
};

struct UnifiedVariantVectorData {
 public:
  explicit UnifiedVariantVectorData(const RecursiveUnifiedVectorFormat& variant)
    : rows(variant.unified.sel->data()),
      validity(variant.unified.validity),
      keys(UnifiedVariantVector::GetKeys(variant)),
      keys_entry(UnifiedVariantVector::GetKeysEntry(variant)),
      children(UnifiedVariantVector::GetChildren(variant)),
      keys_index(UnifiedVariantVector::GetChildrenKeysIndex(variant)),
      values_index(UnifiedVariantVector::GetChildrenValuesIndex(variant)),
      values(UnifiedVariantVector::GetValues(variant)),
      type_id(UnifiedVariantVector::GetValuesTypeId(variant)),
      byte_offset(UnifiedVariantVector::GetValuesByteOffset(variant)),
      data(UnifiedVariantVector::GetData(variant)),
      keys_index_validity(
        UnifiedVariantVector::GetChildrenKeysIndex(variant).validity) {}

 public:
  bool CanHaveNull() const { return validity.CanHaveNull(); }
  bool RowIsValid(idx_t row) const {
    return validity.RowIsValid(rows ? rows[row] : row);
  }
  bool KeysIndexIsValid(idx_t row, idx_t index) const {
    return keys_index_validity.RowIsValid(
      keys_index.At(children[row].offset + index));
  }
  list_entry_t GetChildrenListEntry(idx_t row) const { return children[row]; }
  list_entry_t GetValuesListEntry(idx_t row) const { return values[row]; }
  const string_t& GetKey(idx_t row, idx_t index) const {
    return keys_entry[keys[row].offset + index];
  }
  idx_t GetKeysCount(idx_t row) const { return keys[row].length; }
  uint32_t GetKeysIndex(idx_t row, idx_t child_index) const {
    return keys_index[children[row].offset + child_index];
  }
  uint32_t GetValuesIndex(idx_t row, idx_t child_index) const {
    return values_index[children[row].offset + child_index];
  }
  idx_t GetFirstKey(idx_t row) const { return keys[row].offset; }
  const string_t& GetKeyOfChild(idx_t first_key, idx_t child) const {
    return keys_entry[first_key + keys_index[child]];
  }
  uint32_t GetValueOfChild(idx_t child) const { return values_index[child]; }
  VariantLogicalType GetTypeId(idx_t row, idx_t value_index) const {
    return static_cast<VariantLogicalType>(
      type_id[values[row].offset + value_index]);
  }
  const uint8_t* GetTypeIds(idx_t row, idx_t value_index, idx_t count) const {
    return type_id.Range(values[row].offset + value_index, count);
  }
  uint32_t GetByteOffset(idx_t row, idx_t value_index) const {
    return byte_offset[values[row].offset + value_index];
  }
  const string_t& GetData(idx_t row) const { return data[row]; }

 private:
  template<typename T>
  struct Column {
    explicit Column(const UnifiedVectorFormat& format)
      : sel(format.sel->data()), values(format.GetData<T>()) {}

    idx_t At(idx_t index) const { return sel ? sel[index] : index; }
    const T& operator[](idx_t index) const { return values[At(index)]; }
    const T* Range(idx_t first, idx_t count) const {
      const auto begin = At(first);
      for (idx_t i = 1; sel && i < count; i++) {
        if (sel[first + i] != begin + i) {
          return nullptr;
        }
      }
      return values + begin;
    }

    const sel_t* sel;
    const T* values;
  };

  const sel_t* rows;
  const ValidityMask& validity;
  Column<list_entry_t> keys;
  Column<string_t> keys_entry;
  Column<list_entry_t> children;
  Column<uint32_t> keys_index;
  Column<uint32_t> values_index;
  Column<list_entry_t> values;
  Column<uint8_t> type_id;
  Column<uint32_t> byte_offset;
  Column<string_t> data;
  const ValidityMask& keys_index_validity;
};

class PlainVariantObject;
class PlainVariantArray;

class PlainVariantNode {
 public:
  using Object = PlainVariantObject;
  using Array = PlainVariantArray;

  PlainVariantNode() = default;
  PlainVariantNode(const UnifiedVariantVectorData& variant, idx_t row,
                   uint32_t value_index)
    : variant(&variant),
      row(UnsafeNumericCast<uint32_t>(row)),
      value_index(value_index) {}

 public:
  PlainVariantNode InSameRow(uint32_t index) const {
    return {*variant, row, index};
  }
  PlainVariantNode In(const UnifiedVariantVectorData& variants) const {
    return {variants, row, value_index};
  }
  const UnifiedVariantVectorData& Variants() const { return *variant; }
  uint32_t Row() const { return row; }
  uint32_t ValueIndex() const { return value_index; }

  static constexpr bool IsNull() { return false; }
  static constexpr bool IsMissing() { return false; }

  VariantLogicalType GetTypeId() const {
    return variant->GetTypeId(row, value_index);
  }
  template<typename T>
  T GetData() const {
    return Load<T>(GetDataPointer());
  }
  IRS_FORCE_INLINE const_data_ptr_t GetDataPointer() const {
    return const_data_ptr_cast(variant->GetData(row).GetData()) +
           variant->GetByteOffset(row, value_index);
  }
  string_t GetString(this PlainVariantNode self) {
    auto data = self.GetDataPointer();
    uint32_t length;
    data += EncodingUtil::DecodeUnsignedLEB128(data, length);
    return string_t(const_char_ptr_cast(data), length);
  }
  VariantDecimalData GetDecimal(this PlainVariantNode self) {
    D_ASSERT(self.GetTypeId() == VariantLogicalType::DECIMAL);
    auto data = self.GetDataPointer();
    uint32_t width;
    data += EncodingUtil::DecodeUnsignedLEB128(data, width);
    uint32_t scale;
    data += EncodingUtil::DecodeUnsignedLEB128(data, scale);
    return VariantDecimalData(width, scale, data);
  }
  IRS_FORCE_INLINE VariantNestedData GetNestedData(this PlainVariantNode self) {
    D_ASSERT(self.GetTypeId() == VariantLogicalType::ARRAY ||
             self.GetTypeId() == VariantLogicalType::OBJECT);
    auto data = self.GetDataPointer();
    VariantNestedData result;
    data += EncodingUtil::DecodeUnsignedLEB128(data, result.child_count);
    if (result.child_count) {
      EncodingUtil::DecodeUnsignedLEB128(data, result.children_idx);
    } else {
      result.children_idx = 0;
    }
    return result;
  }
  uint32_t GetChildKeyIndex(idx_t child_index) const {
    return variant->GetKeysIndex(row, child_index);
  }
  const string_t& GetKey(uint32_t key_index) const {
    return variant->GetKey(row, key_index);
  }
  const string_t& GetChildKey(idx_t child_index) const {
    return GetKey(GetChildKeyIndex(child_index));
  }
  uint32_t FindChild(this PlainVariantNode self, VariantNestedData object,
                     const string_t& key) {
    uint32_t child = 0;
    while (child < object.child_count &&
           self.GetChildKey(object.children_idx + child) != key) {
      child++;
    }
    return child;
  }
  PlainVariantNode GetChild(idx_t child_index) const {
    return InSameRow(variant->GetValuesIndex(row, child_index));
  }
  PlainVariantObject GetObjectChildren() const;
  idx_t BlobSize() const { return variant->GetData(row).GetSize(); }
  idx_t ChildrenOfRow() const {
    return variant->GetChildrenListEntry(row).length;
  }

 private:
  const UnifiedVariantVectorData* variant;
  uint32_t row;
  uint32_t value_index;
};

class PlainVariantObject {
 public:
  PlainVariantObject() = default;
  IRS_FORCE_INLINE explicit PlainVariantObject(PlainVariantNode object)
    : PlainVariantObject(object, object.GetNestedData()) {}
  IRS_FORCE_INLINE PlainVariantObject(PlainVariantNode object,
                                      VariantNestedData children)
    : object(object), count(children.child_count) {
    if (count != 0) {
      const auto& variants = object.Variants();
      first_child = variants.GetChildrenListEntry(object.Row()).offset +
                    children.children_idx;
      first_key = variants.GetFirstKey(object.Row());
    }
  }

 public:
  PlainVariantNode Object() const { return object; }
  PlainVariantObject In(const UnifiedVariantVectorData& variants) const {
    auto result = *this;
    result.object = object.In(variants);
    return result;
  }
  idx_t size() const { return count; }
  static constexpr bool IsMissing(idx_t) { return false; }
  const string_t& Key(idx_t position) const {
    return object.Variants().GetKeyOfChild(first_key, first_child + position);
  }
  PlainVariantNode Value(idx_t position) const {
    return object.InSameRow(
      object.Variants().GetValueOfChild(first_child + position));
  }

 private:
  PlainVariantNode object;
  idx_t count;
  idx_t first_child;
  idx_t first_key;
};

struct VariantFixedValues {
  VariantLogicalType type_id;
  idx_t value_size = 0;
  const_data_ptr_t data = nullptr;
};

class PlainVariantArray {
 public:
  PlainVariantArray() = default;
  IRS_FORCE_INLINE explicit PlainVariantArray(PlainVariantNode array)
    : array(array) {
    const auto children = array.GetNestedData();
    count = children.child_count;
    if (count != 0) {
      first_child = array.Variants().GetChildrenListEntry(array.Row()).offset +
                    children.children_idx;
    }
  }

 public:
  idx_t size() const { return count; }
  PlainVariantNode operator[](idx_t i) const {
    return array.InSameRow(array.Variants().GetValueOfChild(first_child + i));
  }
  VariantFixedValues GetFixedValues() const;

 private:
  PlainVariantNode array;
  idx_t count;
  idx_t first_child;
};

inline PlainVariantObject PlainVariantNode::GetObjectChildren() const {
  return PlainVariantObject(*this);
}

}  // namespace duckdb
