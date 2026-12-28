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

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <algorithm>
#include <magic_enum/magic_enum.hpp>

#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/variant/json_writer.hpp"
#include "iresearch/types/statistics/variant.hpp"
#include "iresearch/types/variant/utils.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/error/binder_exception.hpp"
#include "iresearch/utils/error/conversion_exception.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/shredded.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"

namespace duckdb {
namespace {

struct FromVariantConversionData {
 public:
  FromVariantConversionData(RecursiveUnifiedVectorFormat& variant_format,
                            optional_ptr<ClientContext> client)
    : variant(variant_format), client(client), json_writer(client) {}

  std::optional<Value> TryCastAs(const Value& value,
                                 const LogicalType& target_type) {
    if (client) {
      return value.TryCastAs(*client, target_type);
    }
    return value.DefaultTryCastAs(target_type);
  }

 public:
  //! The input Variant column
  UnifiedVariantVectorData variant;
  //! The optional client to use for casting
  optional_ptr<ClientContext> client;
  //! If unsuccessful - the error of the conversion
  std::string error;
  VariantJSONWriter json_writer;
};

struct EmptyConversionPayloadFromVariant {};

//! string data
struct StringConversionPayload {
 public:
  explicit StringConversionPayload(Vector& vec) : vec(vec) {}

 public:
  //! The string vector that needs to own the non-inlined data
  Vector& vec;
};

//! decimal
struct DecimalConversionPayloadFromVariant {
 public:
  DecimalConversionPayloadFromVariant(idx_t width, idx_t scale)
    : width(width), scale(scale) {}

 public:
  idx_t width;
  idx_t scale;
};

struct ToVariantCastData : public BoundCastData {
 public:
  explicit ToVariantCastData(optional_ptr<ClientContext> client)
    : client(client) {}

  std::unique_ptr<BoundCastData> Copy() const override {
    auto copy = std::make_unique<ToVariantCastData>(client);
    copy->base_type = base_type;
    copy->domain_cast = domain_cast.Copy();
    return copy;
  }

 public:
  optional_ptr<ClientContext> client;
  LogicalType base_type;
  BoundCastInfo domain_cast{nullptr};
};

}  // namespace

//===--------------------------------------------------------------------===//
// VARIANT -> ANY
//===--------------------------------------------------------------------===//

static bool FinalizeErrorMessage(FromVariantConversionData& conversion_data,
                                 Vector& result, CastParameters& parameters) {
  auto conversion_error = absl::StrCat(conversion_data.error, " to '",
                                       result.GetType().ToString(), "'");
  if (parameters.error_message) {
    *parameters.error_message = std::move(conversion_error);
    return false;
  }
  throw ConversionException(conversion_error);
}

//! ------- Primitive Conversion Methods -------

//! bool
struct VariantBooleanConversion {
  using type = bool;
  static bool Convert(const VariantLogicalType type_id, uint32_t byte_offset,
                      const_data_ptr_t value, bool& ret,
                      const EmptyConversionPayloadFromVariant& payload,
                      std::string& error) {
    if (type_id != VariantLogicalType::BOOL_FALSE &&
        type_id != VariantLogicalType::BOOL_TRUE) {
      if (error.empty()) {
        error = absl::StrCat("Can't convert from VARIANT(",
                             magic_enum::enum_name(type_id), ")");
      }
      return false;
    }
    ret = type_id == VariantLogicalType::BOOL_TRUE;
    return true;
  }
};

//! any direct conversion (int8, date_t, dtime_t, timestamp, etc..)
template<typename T, VariantLogicalType TYPE_ID>
struct VariantDirectConversion {
  using type = T;
  static bool Convert(const VariantLogicalType type_id, uint32_t byte_offset,
                      const_data_ptr_t value, T& ret,
                      const EmptyConversionPayloadFromVariant& payload,
                      std::string& error) {
    if (type_id != TYPE_ID) {
      if (error.empty()) {
        error = absl::StrCat("Can't convert from VARIANT(",
                             magic_enum::enum_name(type_id), ")");
      }
      return false;
    }
    ret = Load<T>(value + byte_offset);
    return true;
  }

  static bool Convert(const VariantLogicalType type_id, uint32_t byte_offset,
                      const_data_ptr_t value, T& ret,
                      const StringConversionPayload& payload,
                      std::string& error) {
    if (type_id != TYPE_ID) {
      if (error.empty()) {
        error = absl::StrCat("Can't convert from VARIANT(",
                             magic_enum::enum_name(type_id), ")");
      }
      return false;
    }
    ret = StringVector::CopyBlob(
      payload.vec, VariantUtils::DecodeStringData(value + byte_offset));
    return true;
  }
};

//! decimal
template<typename T>
struct VariantDecimalConversion {
  using type = T;
  static constexpr VariantLogicalType TYPE_ID = VariantLogicalType::DECIMAL;
  static bool Convert(const VariantLogicalType type_id, uint32_t byte_offset,
                      const_data_ptr_t value, T& ret,
                      const DecimalConversionPayloadFromVariant& payload,
                      std::string& error) {
    if (type_id != TYPE_ID) {
      if (error.empty()) {
        error = absl::StrCat("Can't convert from VARIANT(",
                             magic_enum::enum_name(type_id), ")");
      }
      return false;
    }
    const auto decimal = VariantUtils::DecodeDecimalData(value + byte_offset);
    if (decimal.width != payload.width || decimal.scale != payload.scale) {
      error = absl::StrCat("Can't convert from VARIANT(DECIMAL(", decimal.width,
                           ", ", decimal.scale, "))");
      return false;
    }
    ret = Load<T>(decimal.value_ptr);
    return true;
  }
};

template<typename OP, typename T = typename OP::type, typename PAYLOAD_CLASS>
static bool CastVariantToPrimitive(FromVariantConversionData& conversion_data,
                                   Vector& result, const SelectionVector& sel,
                                   idx_t offset, idx_t count, optional_idx row,
                                   PAYLOAD_CLASS payload) {
  auto& variant = conversion_data.variant;

  auto& target_type = result.GetType();
  auto result_data = FlatVector::GetDataMutable<T>(result);
  auto& result_validity = FlatVector::ValidityMutable(result);

  bool all_valid = true;
  for (idx_t i = 0; i < count; i++) {
    auto row_index = row.IsValid() ? row.GetIndex() : i;

    if (!variant.RowIsValid(row_index)) {
      result_validity.SetInvalid(offset + i);
      continue;
    }
    if (!result_validity.RowIsValid(offset + i)) {
      continue;
    }

    auto type_id = variant.GetTypeId(row_index, sel[i]);
    auto byte_offset = variant.GetByteOffset(row_index, sel[i]);
    auto value_blob_data =
      const_data_ptr_cast(variant.GetData(row_index).GetData());
    bool converted = false;
    if (type_id != VariantLogicalType::OBJECT &&
        type_id != VariantLogicalType::ARRAY) {
      if (OP::Convert(type_id, byte_offset, value_blob_data,
                      result_data[i + offset], payload,
                      conversion_data.error)) {
        converted = true;
      }
    }
    if (!converted) {
      auto value = VariantUtils::ConvertVariantToValue(conversion_data.variant,
                                                       row_index, sel[i]);
      auto cast_value = conversion_data.TryCastAs(value, target_type);
      if (!cast_value) {
        conversion_data.error =
          absl::StrCat("Can't convert VARIANT(", magic_enum::enum_name(type_id),
                       ") value '", value.ToString(), "'");
        cast_value = Value(target_type);
        all_valid = false;
      }
      result.SetValue(i + offset, *cast_value);
    }
  }
  return all_valid;
}

static bool FindValues(UnifiedVariantVectorData& variant, idx_t row_index,
                       SelectionVector& sel,
                       const VariantNestedData& nested_data_entry) {
  for (idx_t child_idx = 0; child_idx < nested_data_entry.child_count;
       child_idx++) {
    auto value_id = variant.GetValuesIndex(
      row_index, nested_data_entry.children_idx + child_idx);
    sel[child_idx] = value_id;
  }
  return true;
}

static bool CastVariant(FromVariantConversionData& conversion_data,
                        Vector& result, const SelectionVector& sel,
                        idx_t offset, idx_t count, optional_idx row);

static bool ConvertVariantToList(FromVariantConversionData& conversion_data,
                                 Vector& result, const SelectionVector& sel,
                                 idx_t offset, idx_t count, optional_idx row) {
  const auto owned_child_data =
    std::make_unique_for_overwrite<VariantNestedData[]>(count);
  const std::span child_data(owned_child_data.get(), count);

  //! Initialize the validity with that of the result (in case some rows are
  //! already set to invalid, we need to respect that)
  auto& result_validity = FlatVector::ValidityMutable(result);
  ValidityMask validity(count);
  for (idx_t i = 0; i < count; i++) {
    if (!result_validity.RowIsValid(offset + i)) {
      validity.SetInvalid(i);
    }
  }

  const auto collection_result = VariantUtils::CollectNestedData(
    conversion_data.variant, VariantLogicalType::ARRAY, sel, count, row, offset,
    child_data, validity);
  if (!collection_result.success) {
    conversion_data.error =
      absl::StrCat("Expected to find VARIANT(ARRAY), found VARIANT(",
                   magic_enum::enum_name(collection_result.wrong_type),
                   ") instead, can't convert");
    return false;
  }
  idx_t total_children = 0;
  idx_t max_children = 0;
  for (idx_t i = 0; i < count; i++) {
    auto& child_data_entry = child_data[i];
    if (!validity.RowIsValid(i)) {
      continue;
    }
    if (child_data_entry.child_count > max_children) {
      max_children = child_data_entry.child_count;
    }
    total_children += child_data_entry.child_count;
  }

  SelectionVector new_sel;
  new_sel.Initialize(max_children);
  idx_t total_offset = 0;
  if (offset) {
    total_offset += ListVector::GetListSize(result);
  }

  ListVector::Reserve(result, total_offset + total_children);
  auto& child = ListVector::GetChildMutable(result);
  auto result_data = FlatVector::Writer<list_entry_t>(result, count, offset);
  for (idx_t i = 0; i < count; i++) {
    auto row_index = row.IsValid() ? row.GetIndex() : i;
    auto& child_data_entry = child_data[i];

    if (!validity.RowIsValid(i)) {
      result_data.WriteNull();
      continue;
    }

    list_entry_t entry;
    entry.offset = total_offset;
    entry.length = child_data_entry.child_count;
    result_data.WriteValue(entry);
    total_offset += entry.length;

    FindValues(conversion_data.variant, row_index, new_sel, child_data_entry);
    if (!CastVariant(conversion_data, child, new_sel, entry.offset,
                     child_data_entry.child_count, row_index)) {
      // a TRY_CAST reports the failure by returning false rather than throwing,
      // so the writer has to be told it is deliberately short of count before
      // it goes out of scope
      result_data.Truncate();
      return false;
    }
  }
  ListVector::SetListSize(result, total_offset);
  return true;
}

static bool ConvertVariantToArray(FromVariantConversionData& conversion_data,
                                  Vector& result, const SelectionVector& sel,
                                  idx_t offset, idx_t count, optional_idx row) {
  const auto owned_child_data =
    std::make_unique_for_overwrite<VariantNestedData[]>(count);
  const std::span child_data(owned_child_data.get(), count);

  //! Initialize the validity with that of the result (in case some rows are
  //! already set to invalid, we need to respect that)
  auto& result_validity = FlatVector::ValidityMutable(result);
  ValidityMask validity(count);
  for (idx_t i = 0; i < count; i++) {
    if (!result_validity.RowIsValid(offset + i)) {
      validity.SetInvalid(i);
    }
  }

  auto collection_result = VariantUtils::CollectNestedData(
    conversion_data.variant, VariantLogicalType::ARRAY, sel, count, row, offset,
    child_data, validity);
  if (!collection_result.success) {
    conversion_data.error =
      absl::StrCat("Expected to find VARIANT(ARRAY), found VARIANT(",
                   magic_enum::enum_name(collection_result.wrong_type),
                   ") instead, can't convert");
    return false;
  }

  const auto array_size = ArrayType::GetSize(result.GetType());
  for (idx_t i = 0; i < count; i++) {
    auto& child_data_entry = child_data[i];
    if (!validity.RowIsValid(i)) {
      continue;
    }
    if (child_data_entry.child_count != array_size) {
      conversion_data.error =
        absl::StrCat("Array size '", array_size, "' was expected, found '",
                     child_data_entry.child_count, "', can't convert VARIANT");
      return false;
    }
  }

  SelectionVector new_sel;
  new_sel.Initialize(array_size);

  auto& child = ArrayVector::GetChildMutable(result);
  idx_t total_offset = offset * array_size;
  for (idx_t i = 0; i < count; i++) {
    auto row_index = row.IsValid() ? row.GetIndex() : i;
    auto& child_data_entry = child_data[i];

    if (!validity.RowIsValid(i)) {
      FlatVector::SetNull(result, offset + i, true);
      total_offset += array_size;
      continue;
    }

    FindValues(conversion_data.variant, row_index, new_sel, child_data_entry);
    if (!CastVariant(conversion_data, child, new_sel, total_offset, array_size,
                     row_index)) {
      return false;
    }
    total_offset += array_size;
  }
  return true;
}

static bool ConvertVariantToStruct(FromVariantConversionData& conversion_data,
                                   Vector& result, const SelectionVector& sel,
                                   idx_t offset, idx_t count,
                                   optional_idx row) {
  auto& target_type = result.GetType();
  const auto owned_child_data =
    std::make_unique_for_overwrite<VariantNestedData[]>(count);
  std::span child_data(owned_child_data.get(), count);

  //! Initialize the validity with that of the result (in case some rows are
  //! already set to invalid, we need to respect that)
  auto& result_validity = FlatVector::ValidityMutable(result);
  ValidityMask validity(count);
  for (idx_t i = 0; i < count; i++) {
    if (!result_validity.RowIsValid(offset + i)) {
      validity.SetInvalid(i);
    }
  }

  auto collection_result = VariantUtils::CollectNestedData(
    conversion_data.variant, VariantLogicalType::OBJECT, sel, count, row,
    offset, child_data, validity);
  if (!collection_result.success) {
    conversion_data.error =
      absl::StrCat("Expected to find VARIANT(OBJECT), found VARIANT(",
                   magic_enum::enum_name(collection_result.wrong_type),
                   ") instead, can't convert");
    return false;
  }

  for (idx_t i = 0; i < count; i++) {
    if (!validity.RowIsValid(i)) {
      FlatVector::SetNull(result, offset + i, true);
    }
  }

  auto& children = StructVector::GetEntries(result);
  auto& child_types = StructType::GetChildTypes(target_type);

  SelectionVector child_values_sel;
  child_values_sel.Initialize(count);

  auto row_sel = SelectionVector::Incremental(0ULL, count);
  if (row.IsValid()) {
    auto row_index = row.GetIndex();
    for (idx_t i = 0; i < count; i++) {
      row_sel[i] = static_cast<uint32_t>(row_index);
    }
  }

  for (idx_t child_idx = 0; child_idx < child_types.size(); child_idx++) {
    auto& child_name = child_types[child_idx].first;

    //! Then find the relevant child of the OBJECTs we're converting
    //! FIXME: there is nothing preventing an OBJECT from containing the same
    //! key twice I believe ?
    VariantPathComponent component;
    component.key = child_name.GetIdentifierName();
    component.lookup_mode = VariantChildLookupMode::BY_KEY;
    ValidityMask lookup_validity(count);
    VariantUtils::FindChildValues(conversion_data.variant, component, row_sel,
                                  child_values_sel, lookup_validity, child_data,
                                  validity, count);
    if (lookup_validity.CanHaveNull()) {
      optional_idx nested_index;
      for (idx_t i = 0; i < count; i++) {
        if (!lookup_validity.RowIsValid(i)) {
          nested_index = i;
          break;
        }
      }
      D_ASSERT(nested_index.IsValid());
      auto row_index = row.IsValid() ? row.GetIndex() : nested_index.GetIndex();
      auto object_keys =
        VariantUtils::GetObjectKeys(conversion_data.variant, row_index,
                                    child_data[nested_index.GetIndex()]);
      absl::c_sort(object_keys);
      conversion_data.error =
        absl::StrCat("VARIANT(OBJECT(", absl::StrJoin(object_keys, ","),
                     ")) is missing key '", component.key, "'");
      return false;
    }
    //! Now cast all the values we found to the target type
    auto& child = children[child_idx];
    if (!CastVariant(conversion_data, child, child_values_sel, offset, count,
                     row)) {
      return false;
    }
  }
  return true;
}

//! A TUPLE is read from a variant ARRAY - each element is read positionally
//! into the matching tuple child
static bool ConvertVariantToTuple(FromVariantConversionData& conversion_data,
                                  Vector& result, const SelectionVector& sel,
                                  idx_t offset, idx_t count, optional_idx row) {
  auto& target_type = result.GetType();
  const auto owned_child_data =
    std::make_unique_for_overwrite<VariantNestedData[]>(count);
  std::span child_data(owned_child_data.get(), count);

  auto& result_validity = FlatVector::ValidityMutable(result);
  ValidityMask validity(count);
  for (idx_t i = 0; i < count; i++) {
    if (!result_validity.RowIsValid(offset + i)) {
      validity.SetInvalid(i);
    }
  }

  auto collection_result = VariantUtils::CollectNestedData(
    conversion_data.variant, VariantLogicalType::ARRAY, sel, count, row, offset,
    child_data, validity);
  if (!collection_result.success) {
    conversion_data.error =
      absl::StrCat("Expected to find VARIANT(ARRAY), found VARIANT(",
                   magic_enum::enum_name(collection_result.wrong_type),
                   ") instead, can't convert");
    return false;
  }

  for (idx_t i = 0; i < count; i++) {
    if (!validity.RowIsValid(i)) {
      FlatVector::SetNull(result, offset + i, true);
    }
  }

  auto& children = StructVector::GetEntries(result);
  auto& child_types = StructType::GetChildTypes(target_type);

  SelectionVector child_values_sel;
  child_values_sel.Initialize(count);

  auto row_sel = SelectionVector::Incremental(0ULL, count);
  if (row.IsValid()) {
    auto row_index = row.GetIndex();
    for (idx_t i = 0; i < count; i++) {
      row_sel[i] = static_cast<uint32_t>(row_index);
    }
  }

  for (idx_t child_idx = 0; child_idx < child_types.size(); child_idx++) {
    //! Find the relevant element of the ARRAYs we're converting by position
    VariantPathComponent component(NumericCast<uint32_t>(child_idx));
    ValidityMask lookup_validity(count);
    VariantUtils::FindChildValues(conversion_data.variant, component, row_sel,
                                  child_values_sel, lookup_validity, child_data,
                                  validity, count);
    if (lookup_validity.CanHaveNull()) {
      conversion_data.error =
        absl::StrCat("VARIANT(ARRAY) is missing element at index ", child_idx,
                     ", can't convert to TUPLE");
      return false;
    }
    //! Now cast all the values we found to the target type
    auto& child = children[child_idx];
    if (!CastVariant(conversion_data, child, child_values_sel, offset, count,
                     row)) {
      return false;
    }
  }
  return true;
}

static bool CastVariantToJSON(FromVariantConversionData& conversion_data,
                              Vector& result, const SelectionVector& sel,
                              idx_t offset, idx_t count, optional_idx row) {
  auto& error = conversion_data.error;

  auto& variant = conversion_data.variant;
  auto result_data = FlatVector::Writer<string_t>(result, count, offset);
  for (idx_t i = 0; i < count; i++) {
    const auto row_index = row.IsValid() ? row.GetIndex() : i;
    if (!variant.RowIsValid(row_index)) {
      // a SQL NULL row stays a SQL NULL - rendering it as the JSON token `null`
      // would make it indistinguishable from a JSON null actually stored in the
      // variant
      result_data.WriteNull();
      continue;
    }
    const auto serialized = conversion_data.json_writer.Write(
      variant, row_index, sel[i], result_data.GetHeap(), error);
    if (!serialized) {
      // same as the list path: a TRY_CAST returns false instead of throwing, so
      // the writer must be told it is deliberately short of count
      result_data.Truncate();
      return false;
    }

    result_data.WriteStringRef(*serialized);
  }

  return true;
}

//! * @param conversion_data The constant data relevant at all rows of the
//! conversion
//! * @param result The typed Vector to populate in this call
//! * @param sel The selection of value indices to cast
//! * @param offset The offset into the result where to write the converted
//! values
//! * @param count The amount of values we're converting
//! * @param row The row of the Variant to pull data from, if 'IsValid()' is
//! true
static bool CastVariant(FromVariantConversionData& conversion_data,
                        Vector& result, const SelectionVector& sel,
                        idx_t offset, idx_t count, optional_idx row) {
  auto& target_type = result.GetType();
  auto& error = conversion_data.error;

  if (target_type.IsNested()) {
    switch (target_type.id()) {
      case LogicalTypeId::STRUCT: {
        if (ConvertVariantToStruct(conversion_data, result, sel, offset, count,
                                   row)) {
          return true;
        }
        break;
      }
      case LogicalTypeId::TUPLE: {
        if (ConvertVariantToTuple(conversion_data, result, sel, offset, count,
                                  row)) {
          return true;
        }
        break;
      }
      case LogicalTypeId::ARRAY:
        if (ConvertVariantToArray(conversion_data, result, sel, offset, count,
                                  row)) {
          return true;
        }
        break;
      case LogicalTypeId::LIST:
      case LogicalTypeId::MAP: {
        if (ConvertVariantToList(conversion_data, result, sel, offset, count,
                                 row)) {
          return true;
        }
        break;
      }
      case LogicalTypeId::UNION: {
        error = "Can't convert VARIANT";
        for (idx_t i = 0; i < count; i++) {
          FlatVector::SetNull(result, offset + i, true);
        }
        return false;
      }
      default: {
        error = absl::StrCat("Nested type: '", target_type.ToString(),
                             "' not handled, can't convert VARIANT");
        for (idx_t i = 0; i < count; i++) {
          FlatVector::SetNull(result, offset + i, true);
        }
        return false;
      }
    };

    // Fallback: try to convert to Value and then cast
    // This may throw bind-time exceptions for incompatible type combinations
    // In those cases, we should fail gracefully
    bool all_valid = true;
    for (idx_t i = 0; i < count; i++) {
      auto row_index = row.IsValid() ? row.GetIndex() : i;

      //! Get the index into 'values'
      uint32_t value_index = sel[i];
      auto value = VariantUtils::ConvertVariantToValue(conversion_data.variant,
                                                       row_index, value_index);
      try {
        auto cast_value = conversion_data.TryCastAs(value, target_type);
        if (!cast_value) {
          cast_value = Value(target_type);
          all_valid = false;
        }
        result.SetValue(i + offset, *cast_value);
      } catch (const BinderException&) {
        // Bind-time exceptions (e.g., incompatible struct layouts) should be
        // treated as conversion failures Set the value to NULL and mark as
        // failed
        FlatVector::SetNull(result, offset + i, true);
        all_valid = false;
      }
    }
    return all_valid;
  } else {
    EmptyConversionPayloadFromVariant empty_payload;
    switch (target_type.id()) {
      case LogicalTypeId::BOOLEAN:
        return CastVariantToPrimitive<VariantBooleanConversion>(
          conversion_data, result, sel, offset, count, row, empty_payload);
      case LogicalTypeId::TINYINT:
        return CastVariantToPrimitive<
          VariantDirectConversion<int8_t, VariantLogicalType::INT8>>(
          conversion_data, result, sel, offset, count, row, empty_payload);
      case LogicalTypeId::SMALLINT:
        return CastVariantToPrimitive<
          VariantDirectConversion<int16_t, VariantLogicalType::INT16>>(
          conversion_data, result, sel, offset, count, row, empty_payload);
      case LogicalTypeId::INTEGER:
        return CastVariantToPrimitive<
          VariantDirectConversion<int32_t, VariantLogicalType::INT32>>(
          conversion_data, result, sel, offset, count, row, empty_payload);
      case LogicalTypeId::BIGINT:
        return CastVariantToPrimitive<
          VariantDirectConversion<int64_t, VariantLogicalType::INT64>>(
          conversion_data, result, sel, offset, count, row, empty_payload);
      case LogicalTypeId::HUGEINT:
        return CastVariantToPrimitive<
          VariantDirectConversion<hugeint_t, VariantLogicalType::INT128>>(
          conversion_data, result, sel, offset, count, row, empty_payload);
      case LogicalTypeId::UTINYINT:
        return CastVariantToPrimitive<
          VariantDirectConversion<uint8_t, VariantLogicalType::UINT8>>(
          conversion_data, result, sel, offset, count, row, empty_payload);
      case LogicalTypeId::USMALLINT:
        return CastVariantToPrimitive<
          VariantDirectConversion<uint16_t, VariantLogicalType::UINT16>>(
          conversion_data, result, sel, offset, count, row, empty_payload);
      case LogicalTypeId::UINTEGER:
        return CastVariantToPrimitive<
          VariantDirectConversion<uint32_t, VariantLogicalType::UINT32>>(
          conversion_data, result, sel, offset, count, row, empty_payload);
      case LogicalTypeId::UBIGINT:
        return CastVariantToPrimitive<
          VariantDirectConversion<uint64_t, VariantLogicalType::UINT64>>(
          conversion_data, result, sel, offset, count, row, empty_payload);
      case LogicalTypeId::UHUGEINT:
        return CastVariantToPrimitive<
          VariantDirectConversion<uhugeint_t, VariantLogicalType::UINT128>>(
          conversion_data, result, sel, offset, count, row, empty_payload);
      case LogicalTypeId::FLOAT:
        return CastVariantToPrimitive<
          VariantDirectConversion<float, VariantLogicalType::FLOAT>>(
          conversion_data, result, sel, offset, count, row, empty_payload);
      case LogicalTypeId::DOUBLE:
        return CastVariantToPrimitive<
          VariantDirectConversion<double, VariantLogicalType::DOUBLE>>(
          conversion_data, result, sel, offset, count, row, empty_payload);
      case LogicalTypeId::DATE:
        return CastVariantToPrimitive<
          VariantDirectConversion<date_t, VariantLogicalType::DATE>>(
          conversion_data, result, sel, offset, count, row, empty_payload);
      case LogicalTypeId::TIMESTAMP:
        return CastVariantToPrimitive<VariantDirectConversion<
          timestamp_t, VariantLogicalType::TIMESTAMP_MICROS>>(
          conversion_data, result, sel, offset, count, row, empty_payload);
      case LogicalTypeId::TIMESTAMP_MS:
        return CastVariantToPrimitive<VariantDirectConversion<
          timestamp_ms_t, VariantLogicalType::TIMESTAMP_MILIS>>(
          conversion_data, result, sel, offset, count, row, empty_payload);
      case LogicalTypeId::TIMESTAMP_SEC:
        return CastVariantToPrimitive<VariantDirectConversion<
          timestamp_sec_t, VariantLogicalType::TIMESTAMP_SEC>>(
          conversion_data, result, sel, offset, count, row, empty_payload);
      case LogicalTypeId::TIMESTAMP_NS:
        return CastVariantToPrimitive<VariantDirectConversion<
          timestamp_ns_t, VariantLogicalType::TIMESTAMP_NANOS>>(
          conversion_data, result, sel, offset, count, row, empty_payload);
      case LogicalTypeId::BLOB: {
        StringConversionPayload string_payload(result);
        return CastVariantToPrimitive<
          VariantDirectConversion<string_t, VariantLogicalType::BLOB>>(
          conversion_data, result, sel, offset, count, row, string_payload);
      }
      case LogicalTypeId::GEOMETRY: {
        StringConversionPayload string_payload(result);
        return CastVariantToPrimitive<
          VariantDirectConversion<string_t, VariantLogicalType::GEOMETRY>>(
          conversion_data, result, sel, offset, count, row, string_payload);
      }
      case LogicalTypeId::VARCHAR: {
        if (target_type.IsJSONType()) {
          return CastVariantToJSON(conversion_data, result, sel, offset, count,
                                   row);
        }
        StringConversionPayload string_payload(result);
        return CastVariantToPrimitive<
          VariantDirectConversion<string_t, VariantLogicalType::VARCHAR>>(
          conversion_data, result, sel, offset, count, row, string_payload);
      }
      case LogicalTypeId::INTERVAL:
        return CastVariantToPrimitive<
          VariantDirectConversion<interval_t, VariantLogicalType::INTERVAL>>(
          conversion_data, result, sel, offset, count, row, empty_payload);
      case LogicalTypeId::DECIMAL: {
        auto physical_type = target_type.InternalType();
        uint8_t width;
        uint8_t scale;
        target_type.GetDecimalProperties(width, scale);
        DecimalConversionPayloadFromVariant decimal_payload(width, scale);

        switch (physical_type) {
          case PhysicalType::INT16:
            return CastVariantToPrimitive<VariantDecimalConversion<int16_t>>(
              conversion_data, result, sel, offset, count, row,
              decimal_payload);
          case PhysicalType::INT32:
            return CastVariantToPrimitive<VariantDecimalConversion<int32_t>>(
              conversion_data, result, sel, offset, count, row,
              decimal_payload);
          case PhysicalType::INT64:
            return CastVariantToPrimitive<VariantDecimalConversion<int64_t>>(
              conversion_data, result, sel, offset, count, row,
              decimal_payload);
          case PhysicalType::INT128:
            return CastVariantToPrimitive<VariantDecimalConversion<hugeint_t>>(
              conversion_data, result, sel, offset, count, row,
              decimal_payload);
          default:
            throw NotImplementedException(
              "Can't convert VARIANT to DECIMAL value of physical type: %s",
              magic_enum::enum_name(physical_type));
        };
      }
      case LogicalTypeId::TIME:
        return CastVariantToPrimitive<
          VariantDirectConversion<dtime_t, VariantLogicalType::TIME_MICROS>>(
          conversion_data, result, sel, offset, count, row, empty_payload);
      case LogicalTypeId::TIME_NS:
        return CastVariantToPrimitive<
          VariantDirectConversion<dtime_ns_t, VariantLogicalType::TIME_NANOS>>(
          conversion_data, result, sel, offset, count, row, empty_payload);
      case LogicalTypeId::TIME_TZ:
        return CastVariantToPrimitive<VariantDirectConversion<
          dtime_tz_t, VariantLogicalType::TIME_MICROS_TZ>>(
          conversion_data, result, sel, offset, count, row, empty_payload);
      case LogicalTypeId::TIMESTAMP_TZ:
        return CastVariantToPrimitive<VariantDirectConversion<
          timestamp_tz_t, VariantLogicalType::TIMESTAMP_MICROS_TZ>>(
          conversion_data, result, sel, offset, count, row, empty_payload);
      case LogicalTypeId::TIMESTAMP_TZ_NS:
        return CastVariantToPrimitive<VariantDirectConversion<
          timestamp_tz_ns_t, VariantLogicalType::TIMESTAMP_NANOS_TZ>>(
          conversion_data, result, sel, offset, count, row, empty_payload);
      case LogicalTypeId::UUID:
        return CastVariantToPrimitive<
          VariantDirectConversion<hugeint_t, VariantLogicalType::UUID>>(
          conversion_data, result, sel, offset, count, row, empty_payload);
      case LogicalTypeId::BIT: {
        StringConversionPayload string_payload(result);
        return CastVariantToPrimitive<
          VariantDirectConversion<string_t, VariantLogicalType::BITSTRING>>(
          conversion_data, result, sel, offset, count, row, string_payload);
      }
      case LogicalTypeId::BIGNUM: {
        StringConversionPayload string_payload(result);
        return CastVariantToPrimitive<
          VariantDirectConversion<string_t, VariantLogicalType::BIGNUM>>(
          conversion_data, result, sel, offset, count, row, string_payload);
      }
      default:
        error = "Can't convert VARIANT";
        for (idx_t i = 0; i < count; i++) {
          FlatVector::SetNull(result, offset + i, true);
        }
        return false;
    }
  }
}

static bool TryFromShreddedCast(Vector& variant_vec, Vector& result) {
  if (variant_vec.GetVectorType() != VectorType::SHREDDED_VECTOR) {
    // input vector is not shredded
    return false;
  }
  // check if we are fully shredded on this type
  if (result.GetType().IsNested()) {
    // shredded casts for nested types not yet supported
    return false;
  }
  auto& shredded_vec = ShreddedVector::GetShreddedVector(variant_vec);
  if (shredded_vec.GetType() == result.GetType()) {
    // direct type match: variant vector is fully shredded on this primitive
    // type
    result.Reference(shredded_vec);
    return true;
  }
  // check if this is a {typed_value ..., untyped_value ...} struct with an
  // empty (constant NULL) untyped_value
  if (ShreddedVector::IsFullyShredded(variant_vec) &&
      shredded_vec.GetType().id() == LogicalTypeId::STRUCT) {
    // it is! check if the type of the typed_value entry matches
    auto& shredded_entries = StructVector::GetEntries(shredded_vec);
    auto& typed_value = shredded_entries[VariantStats::TYPED_VALUE_INDEX];
    if (typed_value.GetType() == result.GetType()) {
      // the typed_value matches - directly reference it
      result.Reference(typed_value);
      return true;
    }
  }
  return false;
}

static bool CastFromVARIANT(Vector& variant_vec, Vector& result, idx_t count,
                            CastParameters& parameters) {
  if (TryFromShreddedCast(variant_vec, result)) {
    return true;
  }
  // fallback to conversion
  D_ASSERT(variant_vec.GetType().id() == LogicalTypeId::VARIANT);
  RecursiveUnifiedVectorFormat variant_format;
  Vector::RecursiveToUnifiedFormat(variant_vec, variant_format);
  optional_ptr<ClientContext> client;
  if (parameters.cast_data) {
    client = downCast<ToVariantCastData>(*parameters.cast_data).client;
  }
  FromVariantConversionData conversion_data(variant_format, client);

  std::reference_wrapper<const SelectionVector> sel(
    *ConstantVector::ZeroSelectionVector());
  SelectionVector zero_sel;
  if (count >= STANDARD_VECTOR_SIZE) {
    zero_sel.Initialize(count);
    for (idx_t i = 0; i < count; i++) {
      zero_sel[i] = 0;
    }
    sel = zero_sel;
  }

  auto success =
    CastVariant(conversion_data, result, sel, 0, count, optional_idx());
  if (variant_vec.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    result.SetVectorType(VectorType::CONSTANT_VECTOR);
  }
  if (!success) {
    return FinalizeErrorMessage(conversion_data, result, parameters);
  }
  return true;
}

namespace {

std::unique_ptr<FunctionLocalState> InitVariantToDomainCast(
  CastLocalStateParameters& parameters) {
  const auto& domain_cast =
    downCast<ToVariantCastData>(*parameters.cast_data).domain_cast;
  if (!domain_cast.HasInitLocalState()) {
    return nullptr;
  }
  CastLocalStateParameters domain{parameters, domain_cast.GetCastData()};
  return domain_cast.InitLocalState(domain);
}

bool VariantToDomainCast(Vector& source, Vector& result, idx_t count,
                         CastParameters& parameters) {
  const auto& data = downCast<ToVariantCastData>(*parameters.cast_data);
  Vector value{data.base_type, count};
  const bool converted = CastFromVARIANT(source, value, count, parameters);
  FlatVector::SetSize(value, count);
  CastParameters domain{parameters, data.domain_cast.GetCastData(),
                        parameters.local_state};
  return data.domain_cast.Cast(value, result, count, domain) && converted;
}

}  // namespace

BoundCastInfo DefaultCasts::VariantCastSwitch(BindCastInput& input,
                                              const LogicalType& source,
                                              const LogicalType& target) {
  auto cast_data = std::make_unique<ToVariantCastData>(input.context);
  D_ASSERT(source.id() == LogicalTypeId::VARIANT);
  if (target.IsNested() && target.ContainsDomain()) {
    cast_data->base_type = target.WithoutDomains();
    cast_data->domain_cast =
      input.GetCastFunction(cast_data->base_type, target);
    return {VariantToDomainCast, std::move(cast_data), InitVariantToDomainCast};
  }
  switch (target.id()) {
    case LogicalTypeId::BOOLEAN:
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::BIGINT:
    case LogicalTypeId::DATE:
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_SEC:
    case LogicalTypeId::TIMESTAMP_MS:
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::DOUBLE:
    case LogicalTypeId::FLOAT:
    case LogicalTypeId::BLOB:
    case LogicalTypeId::BIT:
    case LogicalTypeId::BIGNUM:
    case LogicalTypeId::INTERVAL:
    case LogicalTypeId::HUGEINT:
    case LogicalTypeId::DECIMAL:
    case LogicalTypeId::UTINYINT:
    case LogicalTypeId::USMALLINT:
    case LogicalTypeId::UINTEGER:
    case LogicalTypeId::UBIGINT:
    case LogicalTypeId::UHUGEINT:
    case LogicalTypeId::TIME:
    case LogicalTypeId::LIST:
    case LogicalTypeId::STRUCT:
    case LogicalTypeId::TUPLE:
    case LogicalTypeId::TIME_TZ:
    case LogicalTypeId::TIME_NS:
    case LogicalTypeId::TIMESTAMP_TZ:
    case LogicalTypeId::TIMESTAMP_TZ_NS:
    case LogicalTypeId::MAP:
    case LogicalTypeId::UNION:
    case LogicalTypeId::UUID:
    case LogicalTypeId::ARRAY:
      return BoundCastInfo(CastFromVARIANT, std::move(cast_data));
    case LogicalTypeId::GEOMETRY:
      return BoundCastInfo(CastFromVARIANT, std::move(cast_data));
    case LogicalTypeId::VARCHAR: {
      return BoundCastInfo(CastFromVARIANT, std::move(cast_data));
    }
    default:
      return TryVectorNullCast;
  }
}

}  // namespace duckdb
