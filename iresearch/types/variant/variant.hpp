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

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/string_type.hpp"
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

//! The (width, scale) of a DECIMAL value - the physical storage type (and hence
//! the payload) follows from the width (see
//! VariantDecimalData::GetPhysicalType)
struct VariantDecimalProperties {
  VariantDecimalProperties(uint32_t width, uint32_t scale)
    : width(width), scale(scale) {}

  uint32_t width;
  uint32_t scale;
};

struct VariantDecimalData {
 public:
  VariantDecimalData(uint32_t width, uint32_t scale, const_data_ptr_t value_ptr)
    : width(width), scale(scale), value_ptr(value_ptr) {}

 public:
  PhysicalType GetPhysicalType() const;

 public:
  uint32_t width;
  uint32_t scale;
  const_data_ptr_t value_ptr = nullptr;
};

struct VariantVectorData {
 public:
  explicit VariantVectorData(Vector& variant)
    : variant(variant),
      keys(VariantVector::GetKeys(variant)),
      blob_data(
        FlatVector::GetDataMutable<string_t>(VariantVector::GetData(variant))),
      type_ids_data(FlatVector::GetDataMutable<uint8_t>(
        VariantVector::GetValuesTypeId(variant))),
      byte_offset_data(FlatVector::GetDataMutable<uint32_t>(
        VariantVector::GetValuesByteOffset(variant))),
      keys_index_data(FlatVector::GetDataMutable<uint32_t>(
        VariantVector::GetChildrenKeysIndex(variant))),
      values_index_data(FlatVector::GetDataMutable<uint32_t>(
        VariantVector::GetChildrenValuesIndex(variant))),
      keys_index_validity(FlatVector::ValidityMutable(
        VariantVector::GetChildrenKeysIndex(variant))),
      values_data(FlatVector::GetDataMutable<list_entry_t>(
        VariantVector::GetValues(variant))),
      children_data(FlatVector::GetDataMutable<list_entry_t>(
        VariantVector::GetChildren(variant))),
      keys_data(FlatVector::GetDataMutable<list_entry_t>(keys)) {}

 public:
  Vector& variant;
  Vector& keys;

  //! value
  string_t* blob_data;

  //! values
  uint8_t* type_ids_data;
  uint32_t* byte_offset_data;

  //! children
  uint32_t* keys_index_data;
  uint32_t* values_index_data;
  ValidityMask& keys_index_validity;

  //! values | children | keys
  list_entry_t* values_data;
  list_entry_t* children_data;
  list_entry_t* keys_data;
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
    : variant(variant),
      keys(UnifiedVariantVector::GetKeys(variant)),
      keys_entry(UnifiedVariantVector::GetKeysEntry(variant)),
      children(UnifiedVariantVector::GetChildren(variant)),
      keys_index(UnifiedVariantVector::GetChildrenKeysIndex(variant)),
      values_index(UnifiedVariantVector::GetChildrenValuesIndex(variant)),
      values(UnifiedVariantVector::GetValues(variant)),
      type_id(UnifiedVariantVector::GetValuesTypeId(variant)),
      byte_offset(UnifiedVariantVector::GetValuesByteOffset(variant)),
      data(UnifiedVariantVector::GetData(variant)),
      keys_data(keys.GetData<list_entry_t>()),
      keys_entry_data(keys_entry.GetData<string_t>()),
      children_data(children.GetData<list_entry_t>()),
      keys_index_data(keys_index.GetData<uint32_t>()),
      values_index_data(values_index.GetData<uint32_t>()),
      values_data(values.GetData<list_entry_t>()),
      type_id_data(type_id.GetData<uint8_t>()),
      byte_offset_data(byte_offset.GetData<uint32_t>()),
      blob_data(data.GetData<string_t>()),
      keys_index_validity(keys_index.validity) {}

 public:
  bool RowIsValid(idx_t row) const {
    return variant.unified.validity.RowIsValid(
      variant.unified.sel->get_index(row));
  }
  bool KeysIndexIsValid(idx_t row, idx_t index) const {
    return keys_index_validity.RowIsValid(
      keys_index.sel->get_index(GetChildrenListEntry(row).offset + index));
  }
  list_entry_t GetChildrenListEntry(idx_t row) const {
    return children_data[children.sel->get_index(row)];
  }
  list_entry_t GetValuesListEntry(idx_t row) const {
    return values_data[values.sel->get_index(row)];
  }
  const string_t& GetKey(idx_t row, idx_t index) const {
    const auto offset = keys_data[keys.sel->get_index(row)].offset + index;
    return keys_entry_data[keys_entry.sel->get_index(offset)];
  }
  idx_t GetKeysCount(idx_t row) const {
    return keys_data[keys.sel->get_index(row)].length;
  }
  uint32_t GetKeysIndex(idx_t row, idx_t child_index) const {
    const auto offset = GetChildrenListEntry(row).offset + child_index;
    return keys_index_data[keys_index.sel->get_index(offset)];
  }
  uint32_t GetValuesIndex(idx_t row, idx_t child_index) const {
    const auto offset = GetChildrenListEntry(row).offset + child_index;
    return values_index_data[values_index.sel->get_index(offset)];
  }
  VariantLogicalType GetTypeId(idx_t row, idx_t value_index) const {
    const auto offset = GetValuesListEntry(row).offset + value_index;
    return static_cast<VariantLogicalType>(
      type_id_data[type_id.sel->get_index(offset)]);
  }
  uint32_t GetByteOffset(idx_t row, idx_t value_index) const {
    const auto offset = GetValuesListEntry(row).offset + value_index;
    return byte_offset_data[byte_offset.sel->get_index(offset)];
  }
  const string_t& GetData(idx_t row) const {
    return blob_data[data.sel->get_index(row)];
  }

 private:
  const RecursiveUnifiedVectorFormat& variant;
  const UnifiedVectorFormat& keys;
  const UnifiedVectorFormat& keys_entry;
  const UnifiedVectorFormat& children;
  const UnifiedVectorFormat& keys_index;
  const UnifiedVectorFormat& values_index;
  const UnifiedVectorFormat& values;
  const UnifiedVectorFormat& type_id;
  const UnifiedVectorFormat& byte_offset;
  const UnifiedVectorFormat& data;

  const list_entry_t* keys_data;
  const string_t* keys_entry_data;
  const list_entry_t* children_data;
  const uint32_t* keys_index_data;
  const uint32_t* values_index_data;
  const list_entry_t* values_data;
  const uint8_t* type_id_data;
  const uint32_t* byte_offset_data;
  const string_t* blob_data;

  const ValidityMask& keys_index_validity;
};

}  // namespace duckdb
