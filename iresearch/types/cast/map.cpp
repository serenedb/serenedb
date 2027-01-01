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
  const auto& child_texts =
    downCast<ChildCastData>(*parameters.cast_data).child_texts;
  auto key = child_texts[0];
  auto value = child_texts[1];
  return NestedToVarcharCast::WriteRows(source, result, count, [&](idx_t rows) {
    if (key.is_string && !value.NeedsCast()) {
      NestedToVarcharCast::WriteMaps(source, key, value, result, rows);
      return;
    }
    Vector strings(LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR),
                   rows);
    // since map's physical type is a list, the ListCast can be utilized
    ListCast::ListToListCast(source, strings, rows, parameters);
    key.is_string = true;
    value.is_string = true;
    NestedToVarcharCast::WriteMaps(strings, key, value, result, rows);
  });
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
      const auto& key = MapType::KeyType(source);
      const auto& value = MapType::ValueType(source);
      if (auto entry_data = data->child_cast_info.GetCastData()) {
        auto& entry = downCast<StructBoundCastData>(*entry_data);
        data->child_texts = {NestedToVarcharCast::BindChildText(
                               input, key, entry.child_cast_info[0]),
                             NestedToVarcharCast::BindChildText(
                               input, value, entry.child_cast_info[1])};
        NestedToVarcharCast::WrapChildCasts(
          input, StructType::GetChildTypes(ListType::GetChildType(source)),
          entry);
      } else {
        const auto& as_is = data->child_cast_info;
        data->child_texts = {
          NestedToVarcharCast::BindChildText(input, key, as_is),
          NestedToVarcharCast::BindChildText(input, value, as_is)};
      }
      return BoundCastInfo(MapToVarcharCast, std::move(data),
                           ChildCastData::InitLocalState);
    }
    default:
      return TryVectorNullCast;
  }
}

}  // namespace duckdb
