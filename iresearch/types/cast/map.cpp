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

#include "iresearch/vector/map.hpp"

#include "iresearch/types/cast/bound_data.hpp"
#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/types/cast/vector_helpers.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/string.hpp"

namespace duckdb {

std::unique_ptr<BoundCastData> MapBoundCastData::BindMapToMapCast(
  BindCastInput& input, const LogicalType& source, const LogicalType& target) {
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
  auto& keys = MapVector::GetKeys(varchar_map);
  auto& values = MapVector::GetValues(varchar_map);
  keys.Flatten();
  values.Flatten();
  const auto& validity = FlatVector::Validity(varchar_map);
  const auto& entry_validity =
    FlatVector::Validity(ListVector::GetChild(varchar_map));
  const auto& key_validity = FlatVector::Validity(keys);
  const auto& value_validity = FlatVector::Validity(values);
  const auto* const lists = FlatVector::GetData<list_entry_t>(varchar_map);
  const auto* const key_texts = FlatVector::GetData<string_t>(keys);
  const auto* const value_texts = FlatVector::GetData<string_t>(values);
  const auto& child_texts =
    downCast<ChildCastData>(*parameters.cast_data).child_texts;
  const auto key_text = child_texts[0];
  const auto value_text = child_texts[1];

  NestedTextRows rows(result, count);
  for (idx_t row = 0; row < count; row++) {
    if (!validity.RowIsValid(row)) {
      rows.WriteNull();
      continue;
    }
    const auto list = lists[row];
    rows.Write(2 * list.length, [&](auto& text) IRS_FORCE_INLINE {
      text.Raw("{");
      for (idx_t i = 0; i < list.length; i++) {
        if (i > 0) {
          text.Raw(", ");
        }
        const auto idx = list.offset + i;
        if (!entry_validity.RowIsValid(idx)) {
          text.Raw("NULL");
        } else if (!key_validity.RowIsValid(idx)) {
          text.Raw("invalid");
        } else {
          text.Value(2 * i, key_text, true, key_texts[idx]);
          text.Raw("=");
          text.Value(2 * i + 1, value_text, value_validity.RowIsValid(idx),
                     value_texts[idx]);
        }
      }
      text.Raw("}");
    });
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
      HandleCastError::AssignError("Failed to cast map entries", parameters,
                                   ERRCODE_INVALID_PARAMETER_VALUE);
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
    const bool duplicate = reason == MapInvalidReason::DUPLICATE_KEY;
    D_ASSERT(parameters.error_message);
    HandleCastError::AssignError(
      duplicate ? "Map keys must be unique." : "Map keys can not be NULL.",
      parameters,
      duplicate ? ERRCODE_INVALID_PARAMETER_VALUE
                : ERRCODE_NULL_VALUE_NOT_ALLOWED);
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
      return BoundCastInfo(MapToMapCast,
                           ChildCastData::Bind(input, source, target),
                           ChildCastData::InitLocalState);
    case LogicalTypeId::VARCHAR: {
      auto varchar_type =
        LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR);
      auto data = ChildCastData::Bind(input, source, varchar_type);
      data->child_texts = {
        NestedToVarcharCast::BindChildText(input, MapType::KeyType(source)),
        NestedToVarcharCast::BindChildText(input, MapType::ValueType(source))};
      if (auto entry_data = data->child_cast_info.GetCastData()) {
        NestedToVarcharCast::WrapChildCasts(
          input, StructType::GetChildTypes(ListType::GetChildType(source)),
          downCast<StructBoundCastData>(*entry_data));
      }
      return BoundCastInfo(MapToVarcharCast, std::move(data),
                           ChildCastData::InitLocalState);
    }
    default:
      return TryVectorNullCast;
  }
}

}  // namespace duckdb
