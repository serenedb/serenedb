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
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/statistics/variant.hpp"
#include "iresearch/types/variant/type_axis.hpp"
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

struct ToVariantCastData : public BoundCastData {
 public:
  explicit ToVariantCastData(optional_ptr<ClientContext> client)
    : client(client) {}

  std::unique_ptr<BoundCastData> Copy() const override {
    return std::make_unique<ToVariantCastData>(client);
  }

 public:
  optional_ptr<ClientContext> client;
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

template<typename T, typename READ>
static bool CastVariantToPrimitive(FromVariantConversionData& conversion_data,
                                   Vector& result, const SelectionVector& sel,
                                   idx_t offset, idx_t count, optional_idx row,
                                   READ&& read) {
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
    if (!read(type_id, value_blob_data + byte_offset,
              result_data[i + offset])) {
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
  validity.SliceInPlace(result_validity, 0, offset, count);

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
  validity.SliceInPlace(result_validity, 0, offset, count);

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
  validity.SliceInPlace(result_validity, 0, offset, count);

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

  FlatVector::SetNulls(result, validity, count, offset);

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
  validity.SliceInPlace(result_validity, 0, offset, count);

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

  FlatVector::SetNulls(result, validity, count, offset);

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
        FlatVector::SetNulls(result, offset, offset + count);
        return false;
      }
      default: {
        error = absl::StrCat("Nested type: '", target_type.ToString(),
                             "' not handled, can't convert VARIANT");
        FlatVector::SetNulls(result, offset, offset + count);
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
    const auto convert = [&]<typename T>(auto&& read) IRS_FORCE_INLINE {
      return CastVariantToPrimitive<T>(conversion_data, result, sel, offset,
                                       count, row, read);
    };
    if (target_type.IsJSONType()) {
      return CastVariantToJSON(conversion_data, result, sel, offset, count,
                               row);
    }
    return irs::ResolveOr<FixedVariantTypes::Join<TextVariantTypes>>(
      VariantTypes::FromSQL(target_type.id()),
      [&]<typename T, VariantLogicalType TYPE_ID> IRS_FORCE_INLINE {
        return convert.template operator()<T>(
          [&](VariantLogicalType type_id, const_data_ptr_t value, T& target)
            IRS_FORCE_INLINE {
              if (type_id != TYPE_ID) {
                return false;
              }
              if constexpr (std::is_same_v<T, string_t>) {
                target = StringVector::CopyBlob(
                  result, VariantUtils::DecodeStringData(value));
              } else {
                target = Load<T>(value);
              }
              return true;
            });
      },
      [&] {
        switch (target_type.id()) {
          case LogicalTypeId::BOOLEAN:
            return convert.template operator()<bool>(
              [](VariantLogicalType type_id, const_data_ptr_t, bool& target)
                IRS_FORCE_INLINE {
                  target = type_id == VariantLogicalType::BOOL_TRUE;
                  return target || type_id == VariantLogicalType::BOOL_FALSE;
                });
          case LogicalTypeId::DECIMAL: {
            uint8_t width;
            uint8_t scale;
            target_type.GetDecimalProperties(width, scale);
            return irs::Resolve<DecimalTypes>(
              target_type.InternalType(), [&]<typename T> IRS_FORCE_INLINE {
                return convert.template operator()<T>(
                  [&](VariantLogicalType type_id, const_data_ptr_t value,
                      T& target) IRS_FORCE_INLINE {
                    if (type_id != VariantLogicalType::DECIMAL) {
                      return false;
                    }
                    const auto decimal = VariantUtils::DecodeDecimalData(value);
                    if (decimal.width != width || decimal.scale != scale) {
                      return false;
                    }
                    target = Load<T>(decimal.value_ptr);
                    return true;
                  });
              });
          }
          default:
            error = "Can't convert VARIANT";
            FlatVector::SetNulls(result, offset, offset + count);
            return false;
        }
      });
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

BoundCastInfo DefaultCasts::VariantCastSwitch(BindCastInput& input,
                                              const LogicalType& source,
                                              const LogicalType& target) {
  D_ASSERT(source.id() == LogicalTypeId::VARIANT);
  switch (target.id()) {
    case LogicalTypeId::TUPLE:
    case LogicalTypeId::MAP:
    case LogicalTypeId::UNION:
    case LogicalTypeId::ARRAY:
      break;
    default:
      if (!VariantTypes::Has(target.id())) {
        return TryVectorNullCast;
      }
  }
  return BoundCastInfo(CastFromVARIANT,
                       std::make_unique<ToVariantCastData>(input.context));
}

}  // namespace duckdb
