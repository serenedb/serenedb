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

#include "iresearch/types/value.hpp"
#include "iresearch/types/variant/visitor.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

struct ValueConverter {
  using result_type = Value;

  static Value VisitNull() { return Value(LogicalType::SQLNULL); }

  static Value VisitBoolean(bool val) { return Value::BOOLEAN(val); }

  template<VariantLogicalType ID, typename T>
  static Value VisitFixed(T value) {
    if constexpr (ID == VariantLogicalType::UUID) {
      return Value::UUID(value);
    } else {
      return Value::CreateValue(value);
    }
  }

  template<VariantLogicalType ID>
  static Value VisitText(const string_t& text) {
    const auto data = const_data_ptr_cast(text.GetData());
    if constexpr (ID == VariantLogicalType::VARCHAR) {
      return Value(text);
    } else if constexpr (ID == VariantLogicalType::BLOB) {
      return Value::BLOB(data, text.GetSize());
    } else if constexpr (ID == VariantLogicalType::BIGNUM) {
      return Value::BIGNUM(data, text.GetSize());
    } else if constexpr (ID == VariantLogicalType::GEOMETRY) {
      return Value::GEO(text.AsView(), LogicalType::GEOMETRY());
    } else if constexpr (ID == VariantLogicalType::GEOGRAPHY) {
      return Value::GEO(text.AsView(), LogicalType::GEOGRAPHY());
    } else {
      static_assert(ID == VariantLogicalType::BITSTRING);
      return Value::BIT(data, text.GetSize());
    }
  }

  template<typename T>
  static Value VisitDecimal(T value, uint32_t width, uint32_t scale) {
    return Value::DECIMAL(value, static_cast<uint8_t>(width),
                          static_cast<uint8_t>(scale));
  }

  static Value VisitArray(const UnifiedVariantVectorData& variant, idx_t row,
                          const VariantNestedData& nested_data, idx_t depth) {
    auto array_items = VariantVisitor<ValueConverter>::VisitArrayItems(
      variant, row, nested_data, depth);
    if (array_items.empty()) {
      return Value::LIST(LogicalType::VARIANT(), std::move(array_items));
    }
    auto& child_type = array_items[0].type();
    for (idx_t i = 1; i < array_items.size(); i++) {
      if (child_type != array_items[i].type()) {
        return Value::LIST(LogicalType::VARIANT(), std::move(array_items));
      }
    }
    return Value::LIST(child_type, std::move(array_items));
  }

  static Value VisitObject(const UnifiedVariantVectorData& variant, idx_t row,
                           const VariantNestedData& nested_data, idx_t depth) {
    auto object_children = VariantVisitor<ValueConverter>::VisitObjectItems(
      variant, row, nested_data, depth);
    if (object_children.size() == 1 && object_children[0].first.empty()) {
      // an empty key can't be a STRUCT member name (it would become a TUPLE) -
      // use a MAP instead
      auto& child = object_children[0].second;
      return Value::MAP(LogicalType::VARCHAR, child.type(), {Value("")},
                        {child});
    }
    return Value::STRUCT(std::move(object_children));
  }
};

}  // namespace duckdb
