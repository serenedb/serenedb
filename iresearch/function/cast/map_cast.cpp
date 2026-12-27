////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/common/vector/constant_vector.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/common/vector/map_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/function/cast/bound_cast_data.hpp"
#include "iresearch/function/cast/cast_function_set.hpp"
#include "iresearch/function/cast/default_casts.hpp"
#include "iresearch/function/cast/vector_cast_helpers.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

std::unique_ptr<BoundCastData> MapBoundCastData::BindMapToMapCast(
  BindCastInput& input, const LogicalType& source, const LogicalType& target) {
  std::vector<BoundCastInfo> child_cast_info;
  auto source_key = MapType::KeyType(source);
  auto target_key = MapType::KeyType(target);
  auto source_val = MapType::ValueType(source);
  auto target_val = MapType::ValueType(target);
  auto key_cast = input.GetCastFunction(source_key, target_key);
  auto value_cast = input.GetCastFunction(source_val, target_val);
  return std::make_unique<MapBoundCastData>(std::move(key_cast),
                                            std::move(value_cast));
}

static bool MapToVarcharCast(Vector& source, Vector& result, idx_t count,
                             CastParameters& parameters) {
  auto constant = source.GetVectorType() == VectorType::CONSTANT_VECTOR;
  auto varchar_type =
    LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR);
  Vector varchar_map(varchar_type, count);
  FlatVector::SetSize(varchar_map, count);

  // since map's physical type is a list, the ListCast can be utilized
  ListCast::ListToListCast(source, varchar_map, count, parameters);

  varchar_map.Flatten();
  auto& validity = FlatVector::ValidityMutable(varchar_map);
  auto& key_str = MapVector::GetKeys(varchar_map);
  auto& val_str = MapVector::GetValues(varchar_map);

  key_str.Flatten();
  val_str.Flatten();

  auto list_data = FlatVector::GetData<list_entry_t>(varchar_map);
  auto key_data = FlatVector::GetData<string_t>(key_str);
  auto val_data = FlatVector::GetData<string_t>(val_str);
  auto& key_validity = FlatVector::Validity(key_str);
  auto& val_validity = FlatVector::Validity(val_str);
  auto& struct_validity =
    FlatVector::Validity(ListVector::GetChild(varchar_map));

  //! {key=value[, ]}
  static constexpr const idx_t SEP_LENGTH = 2;
  static constexpr const idx_t KEY_VALUE_SEP_LENGTH = 1;
  static constexpr const idx_t NULL_LENGTH = 4;
  static constexpr const idx_t INVALID_LENGTH = 7;

  const auto& child_texts =
    downCast<ListBoundCastData>(*parameters.cast_data).child_texts;
  const auto& key_text = child_texts[0];
  auto key_strlen_func = key_text.length;
  auto key_write_func = key_text.write;

  const auto& value_text = child_texts[1];
  auto value_strlen_func = value_text.length;
  auto value_write_func = value_text.write;

  std::unique_ptr<bool[]> key_needs_quotes;
  std::unique_ptr<bool[]> value_needs_quotes;
  idx_t needs_quotes_length = DConstants::INVALID_INDEX;
  auto result_data = FlatVector::Writer<string_t>(result, count);
  for (idx_t i = 0; i < count; i++) {
    if (!validity.RowIsValid(i)) {
      result_data.WriteNull();
      continue;
    }

    idx_t string_length = 2;  // {}
    auto list = list_data[i];

    if (!key_needs_quotes || list.length > needs_quotes_length) {
      key_needs_quotes = std::make_unique_for_overwrite<bool[]>(list.length);
      value_needs_quotes = std::make_unique_for_overwrite<bool[]>(list.length);
      needs_quotes_length = list.length;
    }
    for (idx_t list_idx = 0; list_idx < list.length; list_idx++) {
      if (list_idx > 0) {
        string_length += SEP_LENGTH;
      }

      auto idx = list.offset + list_idx;

      if (!struct_validity.RowIsValid(idx)) {
        string_length += NULL_LENGTH;
        continue;
      }
      if (!key_validity.RowIsValid(idx)) {
        // throw InternalException("Error in map: key validity invalid?!");
        string_length += INVALID_LENGTH;
        continue;
      }
      string_length +=
        key_strlen_func(key_data[idx], key_needs_quotes[list_idx]);
      string_length += KEY_VALUE_SEP_LENGTH;
      if (val_validity.RowIsValid(idx)) {
        string_length +=
          value_strlen_func(val_data[idx], value_needs_quotes[list_idx]);
      } else {
        string_length += NULL_LENGTH;
      }
    }
    auto& result_str = result_data.WriteEmptyString(string_length);
    auto dataptr = result_str.GetDataWriteable();
    idx_t offset = 0;

    dataptr[offset++] = '{';
    for (idx_t list_idx = 0; list_idx < list.length; list_idx++) {
      if (list_idx > 0) {
        memcpy(dataptr + offset, ", ", SEP_LENGTH);
        offset += SEP_LENGTH;
      }

      auto idx = list.offset + list_idx;
      if (!struct_validity.RowIsValid(idx)) {
        memcpy(dataptr + offset, "NULL", NULL_LENGTH);
        offset += NULL_LENGTH;
        continue;
      }
      if (!key_validity.RowIsValid(idx)) {
        // throw InternalException("Error in map: key validity invalid?!");
        memcpy(dataptr + offset, "invalid", INVALID_LENGTH);
        offset += INVALID_LENGTH;
        continue;
      }
      offset += key_write_func(dataptr + offset, key_data[idx],
                               key_needs_quotes[list_idx]);
      dataptr[offset++] = '=';
      if (val_validity.RowIsValid(idx)) {
        offset += value_write_func(dataptr + offset, val_data[idx],
                                   value_needs_quotes[list_idx]);
      } else {
        memcpy(dataptr + offset, "NULL", NULL_LENGTH);
        offset += NULL_LENGTH;
      }
    }
    dataptr[offset++] = '}';
    result_str.Finalize();
  }

  if (constant) {
    result.SetVectorType(VectorType::CONSTANT_VECTOR);
  }
  return true;
}

static bool MapToMapCast(Vector& source, Vector& result, idx_t count,
                         CastParameters& parameters) {
  bool all_valid = ListCast::ListToListCast(source, result, count, parameters);

  // CAST: throw exception if error occurred.
  if (!parameters.error_message) {
    if (!all_valid) {
      HandleCastError::AssignError("Failed to cast map entries", parameters);
      // throws exceptions
    }
    MapVector::MapConversionVerify(result, count);
    return true;
  }

  // TRY_CAST: error message, so we need to nullify the invalid map entries.
  // Return true if the map is invalid and we need to nullify the entry.
  auto nullify_invalid_map = [&](MapInvalidReason reason) {
    if (reason == MapInvalidReason::VALID) {
      return false;
    }
    auto error_message = reason == MapInvalidReason::DUPLICATE_KEY
                           ? "Map keys must be unique."
                           : "Map keys can not be NULL.";
    D_ASSERT(parameters.error_message);
    HandleCastError::AssignError(error_message, parameters);
    all_valid = false;
    return true;
  };

  // Special handle constant vector, which only needs to handle one map entry.
  if (result.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    if (nullify_invalid_map(MapVector::CheckMapValidity(result, count))) {
      ConstantVector::SetNull(result, count_t(count));
    }
    return all_valid;
  }

  MapValidityChecker checker(result, MapVector::GetKeys(result));
  auto& result_validity = FlatVector::ValidityMutable(result);
  for (idx_t idx = 0; idx < count; ++idx) {
    if (!result_validity.RowIsValid(idx)) {
      continue;
    }
    if (nullify_invalid_map(checker.CheckRow(idx))) {
      result_validity.SetInvalid(idx);
    }
  }
  return all_valid;
}

BoundCastInfo DefaultCasts::MapCastSwitch(BindCastInput& input,
                                          const LogicalType& source,
                                          const LogicalType& target) {
  switch (target.id()) {
    case LogicalTypeId::MAP:
      return BoundCastInfo(
        MapToMapCast,
        ListBoundCastData::BindListToListCast(input, source, target),
        ListBoundCastData::InitListLocalState);
    case LogicalTypeId::VARCHAR: {
      auto varchar_type =
        LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR);
      auto data =
        ListBoundCastData::BindListToListCast(input, source, varchar_type);
      auto& map_data = downCast<ListBoundCastData>(*data);
      map_data.child_texts = {
        VectorCastHelpers::BindChildText(input, MapType::KeyType(source)),
        VectorCastHelpers::BindChildText(input, MapType::ValueType(source))};
      if (auto entry_data = map_data.child_cast_info.GetCastData()) {
        NestedToVarcharCast::WrapChildCasts(
          input, StructType::GetChildTypes(ListType::GetChildType(source)),
          downCast<StructBoundCastData>(*entry_data));
      }
      return BoundCastInfo(MapToVarcharCast, std::move(data),
                           ListBoundCastData::InitListLocalState);
    }
    default:
      return TryVectorNullCast;
  }
}

}  // namespace duckdb
