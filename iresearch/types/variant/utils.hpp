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

#include <span>

#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/containers/owning_string_map.hpp"
#include "iresearch/utils/serializer/encoding_util.hpp"
#include "iresearch/vector/selection.hpp"

namespace duckdb {

class VariantIterator;

struct VariantUtils {
  static bool IsNestedType(const UnifiedVariantVectorData& variant, idx_t row,
                           uint32_t value_index) {
    const auto type_id = variant.GetTypeId(row, value_index);
    return type_id == VariantLogicalType::ARRAY ||
           type_id == VariantLogicalType::OBJECT;
  }
  static const_data_ptr_t GetValueData(const UnifiedVariantVectorData& variant,
                                       idx_t row, uint32_t value_index) {
    return const_data_ptr_cast(variant.GetData(row).GetData()) +
           variant.GetByteOffset(row, value_index);
  }
  static VariantDecimalData DecodeDecimalData(const_data_ptr_t value) {
    uint32_t width;
    value += EncodingUtil::DecodeUnsignedLEB128(value, width);
    uint32_t scale;
    value += EncodingUtil::DecodeUnsignedLEB128(value, scale);
    return VariantDecimalData(width, scale, value);
  }
  static VariantNestedData DecodeNestedData(const_data_ptr_t value) {
    VariantNestedData result;
    value += EncodingUtil::DecodeUnsignedLEB128(value, result.child_count);
    if (result.child_count) {
      EncodingUtil::DecodeUnsignedLEB128(value, result.children_idx);
    } else {
      result.children_idx = 0;
    }
    return result;
  }
  static string_t DecodeStringData(const_data_ptr_t value) {
    uint32_t length;
    value += EncodingUtil::DecodeUnsignedLEB128(value, length);
    return string_t(const_char_ptr_cast(value), length);
  }
  static VariantDecimalData DecodeDecimalData(
    const UnifiedVariantVectorData& variant, idx_t row, uint32_t value_index) {
    D_ASSERT(variant.GetTypeId(row, value_index) ==
             VariantLogicalType::DECIMAL);
    return DecodeDecimalData(GetValueData(variant, row, value_index));
  }
  static VariantNestedData DecodeNestedData(
    const UnifiedVariantVectorData& variant, idx_t row, uint32_t value_index) {
    D_ASSERT(IsNestedType(variant, row, value_index));
    return DecodeNestedData(GetValueData(variant, row, value_index));
  }
  static string_t DecodeStringData(const UnifiedVariantVectorData& variant,
                                   idx_t row, uint32_t value_index) {
    return DecodeStringData(GetValueData(variant, row, value_index));
  }
  static std::vector<std::string> GetObjectKeys(
    const UnifiedVariantVectorData& variant, idx_t row,
    const VariantNestedData& nested_data);
  static void FindChildValues(const UnifiedVariantVectorData& variant,
                              const VariantPathComponent& component,
                              const SelectionVector& rows, idx_t count,
                              std::span<const VariantNestedData> nested_data,
                              const ValidityMask& validity,
                              SelectionVector& result, ValidityMask& found);
  template<typename OTHER>
  static void CollectNestedData(const UnifiedVariantVectorData& variant,
                                VariantLogicalType expected_type,
                                const SelectionVector& rows,
                                const SelectionVector& values, idx_t count,
                                std::span<VariantNestedData> nested_data,
                                ValidityMask& validity, OTHER&& other) {
    for (idx_t i = 0; i < count; i++) {
      if (!validity.RowIsValid(i)) {
        continue;
      }
      const auto type_id = variant.GetTypeId(rows.get_index(i), values[i]);
      if (type_id == expected_type) {
        nested_data[i] =
          DecodeNestedData(variant, rows.get_index(i), values[i]);
        continue;
      }
      validity.SetInvalid(i);
      if (type_id != VariantLogicalType::VARIANT_NULL) {
        other(i);
      }
    }
  }
  static Value ConvertVariantToValue(const UnifiedVariantVectorData& variant,
                                     idx_t row, uint32_t values_idx);
  //! The index will later be remapped to the sorted idx (see
  //! FinalizeVariantKeys)
  static uint32_t GetOrCreateIndex(OrderedOwningStringMap<uint32_t>& dictionary,
                                   const string_t& key) {
    return dictionary.emplace({key, dictionary.size()}).first->second;
  }
  static void FinalizeVariantKeys(Vector& variant,
                                  OrderedOwningStringMap<uint32_t>& dictionary,
                                  SelectionVector& sel, idx_t sel_size);
  static void VariantExtract(const Vector& input,
                             std::span<const VariantPathComponent> components,
                             Vector& result, idx_t count);
  static void UnshredVariantData(Vector& input, Vector& output, idx_t count);
  //! Returns the type of a shredded vector that is shredded on "type"
  static LogicalType ShreddedType(const LogicalType& type);

  //! Whether or not a type is natively supported in variant
  static bool VariantSupportsType(const LogicalType& type);

  //! Build a canonical (unshredded) VARIANT vector by traversing a variant
  //! directly through a VariantIterator - avoids materializing the intermediate
  //! vector<VariantValue> tree
  static void ToVariant(const VariantIterator& state, idx_t count,
                        Vector& result);
};

}  // namespace duckdb
