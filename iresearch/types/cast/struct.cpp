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

#include "iresearch/vector/struct.hpp"

#include <absl/strings/str_cat.h>

#include <string>
#include <string_view>
#include <vector>

#include "iresearch/types/cast/bound_data.hpp"
#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/vector_helpers.hpp"
#include "iresearch/types/name/lookup.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/string.hpp"

namespace duckdb {

std::unique_ptr<BoundCastData> StructBoundCastData::BindStructToStructCast(
  BindCastInput& input, const LogicalType& source, const LogicalType& target) {
  std::vector<BoundCastInfo> child_cast_info;
  auto& source_children = StructType::GetChildTypes(source);
  auto& target_children = StructType::GetChildTypes(target);

  auto target_is_unnamed =
    target_children.empty() || StructType::IsUnnamed(target);
  auto source_is_unnamed =
    source_children.empty() || StructType::IsUnnamed(source);

  auto is_unnamed = target_is_unnamed || source_is_unnamed;
  if (is_unnamed && source_children.size() != target_children.size()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_CANNOT_COERCE),
      ERR_MSG("Type ", source.ToString(), " does not match with ",
              target.ToString(), ". Cannot cast STRUCTs of different size"),
      CURSOR_POS(input.query_location));
  }

  const auto matches = MatchFields(target, source);
  std::vector<idx_t> source_indexes;
  std::vector<idx_t> target_indexes;
  std::vector<bool> is_filled(target_children.size());

  for (idx_t i = 0; i < source_children.size(); i++) {
    if (!matches[i].IsValid()) {
      // Skip any children that have no target.
      continue;
    }
    const auto target_idx = matches[i].GetIndex();
    is_filled[target_idx] = true;
    source_indexes.push_back(i);
    target_indexes.push_back(target_idx);
    auto child_cast = input.GetCastFunction(source_children[i].second,
                                            target_children[target_idx].second);
    child_cast_info.push_back(std::move(child_cast));
  }

  if (!is_unnamed && source_indexes.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_CANNOT_COERCE),
      ERR_MSG("STRUCT to STRUCT cast must have at least one matching member, "
              "inputs are (",
              source.ToString(), ") and (", target.ToString(), ")"));
  }

  // The remaining target children have no match in the source struct.
  // Thus, they become NULL.
  std::vector<idx_t> target_null_indexes;
  for (idx_t i = 0; i < target_children.size(); i++) {
    if (!is_filled[i]) {
      target_null_indexes.push_back(i);
    }
  }

  return std::make_unique<StructBoundCastData>(
    std::move(child_cast_info), target, std::move(source_indexes),
    std::move(target_indexes), std::move(target_null_indexes));
}

std::unique_ptr<BoundCastData> StructBoundCastData::BindText(
  BindCastInput& input, const LogicalType& source) {
  const auto& children = StructType::GetChildTypes(source);
  std::vector<BoundCastInfo> casts;
  std::vector<NestedChildText> texts;
  std::vector<std::string> frame;
  casts.reserve(children.size());
  texts.reserve(children.size());
  frame.reserve(children.size() + 1);
  const bool named = source.id() != LogicalTypeId::TUPLE;
  std::string_view before = named ? "{" : "(";
  for (const auto& [name, type] : children) {
    casts.push_back(input.GetCastFunction(type, LogicalType::VARCHAR));
    texts.push_back(
      NestedToVarcharCast::BindChildText(input, type, casts.back()));
    frame.push_back(
      named ? absl::StrCat(
                before,
                NestedToVarcharCast::QuotedText(name.GetIdentifierName()), ": ")
            : std::string(before));
    before = ", ";
  }
  if (!children.empty()) {
    // a single-element tuple needs a trailing comma to round-trip: "(x,)"
    before = !named && children.size() == 1 ? "," : "";
  }
  frame.push_back(absl::StrCat(before, named ? "}" : ")"));
  auto data = std::make_unique<StructBoundCastData>(std::move(casts),
                                                    LogicalType::VARCHAR);
  data->child_texts = std::move(texts);
  data->text_frame = std::move(frame);
  NestedToVarcharCast::WrapChildCasts(input, children, *data);
  return data;
}

std::unique_ptr<FunctionLocalState>
StructBoundCastData::InitStructCastLocalState(
  CastLocalStateParameters& parameters) {
  return std::make_unique<StructCastLocalState>(
    parameters,
    downCast<StructBoundCastData>(*parameters.cast_data).child_cast_info);
}

bool StructBoundCastData::StructToStructCast(Vector& source, Vector& result,
                                             idx_t count,
                                             CastParameters& parameters) {
  auto& cast_data = downCast<StructBoundCastData>(*parameters.cast_data);
  auto& l_state = downCast<StructCastLocalState>(*parameters.local_state);

  auto& source_vectors = StructVector::GetEntries(source);
  auto& target_children = StructVector::GetEntries(result);

  bool all_converted = true;
  for (idx_t i = 0; i < cast_data.source_indexes.size(); i++) {
    auto source_idx = cast_data.source_indexes[i];
    auto target_idx = cast_data.target_indexes[i];

    auto& source_vector = source_vectors[source_idx];
    auto& target_vector = target_children[target_idx];

    auto& child_cast_info = cast_data.child_cast_info[i];
    CastParameters child_parameters(parameters, child_cast_info.GetCastData(),
                                    l_state.local_states[i]);
    auto success = child_cast_info.Cast(source_vector, target_vector, count,
                                        child_parameters);
    if (!success) {
      all_converted = false;
    }
  }

  if (!cast_data.target_null_indexes.empty()) {
    for (const auto target_idx : cast_data.target_null_indexes) {
      auto& target_vector = target_children[target_idx];

      ConstantVector::SetNull(target_vector, count_t(count));
    }
  }
  FlatVector::CopyValidity(result, source, count);
  FlatVector::SetSize(result, count);
  result.Verify();
  return all_converted;
}

static bool StructToVarcharCast(Vector& source, Vector& result, idx_t count,
                                CastParameters& parameters) {
  const auto& cast_data = downCast<StructBoundCastData>(*parameters.cast_data);
  auto& states =
    downCast<StructCastLocalState>(*parameters.local_state).local_states;
  auto& children = StructVector::GetEntries(source);
  return NestedToVarcharCast::WriteRows(source, result, count, [&](idx_t rows) {
    std::vector<Vector> strings;
    strings.reserve(children.size());
    std::vector<NestedField> fields;
    fields.reserve(children.size());
    for (idx_t i = 0; i < children.size(); i++) {
      auto& field = fields.emplace_back(&children[i], cast_data.child_texts[i]);
      if (!field.text.NeedsCast()) {
        continue;
      }
      const auto& child_cast = cast_data.child_cast_info[i];
      CastParameters child_parameters(parameters, child_cast.GetCastData(),
                                      states[i]);
      auto& texts = strings.emplace_back(LogicalType::VARCHAR, rows);
      child_cast.Cast(children[i], texts, rows, child_parameters);
      field.values = &texts;
      field.text.is_string = true;
    }
    NestedToVarcharCast::WriteStructs(source, fields, cast_data.text_frame,
                                      result, rows);
  });
}

std::unique_ptr<BoundCastData> StructToMapBoundCastData::BindStructToMapCast(
  BindCastInput& input, const LogicalType& source, const LogicalType& target) {
  if (StructType::IsUnnamed(source)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_CANNOT_COERCE),
      ERR_MSG("Type ", source.ToString(), " does not match with ",
              target.ToString(), ". Cannot cast unnamed STRUCTs to MAP"),
      CURSOR_POS(input.query_location));
  }
  // Get a cast function for the keys (struct has varchar keys, map has
  // single-type keys)
  auto key_cast =
    input.GetCastFunction(LogicalType::VARCHAR, MapType::KeyType(target));
  // Get cast function for the values (struct may have different value types per
  // key, map has single-type values)
  std::vector<BoundCastInfo> value_casts;
  auto target_value_type = MapType::ValueType(target);
  for (idx_t i = 0; i < StructType::GetChildCount(source); i++) {
    auto value_cast = input.GetCastFunction(StructType::GetChildType(source, i),
                                            target_value_type);
    value_casts.push_back(std::move(value_cast));
  }
  return std::make_unique<StructToMapBoundCastData>(std::move(key_cast),
                                                    std::move(value_casts));
}

std::unique_ptr<FunctionLocalState>
StructToMapBoundCastData::InitStructToMapCastLocalState(
  CastLocalStateParameters& parameters) {
  return std::make_unique<StructToMapCastLocalState>(
    parameters, downCast<StructToMapBoundCastData>(*parameters.cast_data));
}

static bool StructToMapCast(Vector& source, Vector& result, idx_t count,
                            CastParameters& parameters) {
  auto& cast_data = downCast<StructToMapBoundCastData>(*parameters.cast_data);
  auto& local_state =
    downCast<StructToMapCastLocalState>(*parameters.local_state);

  // Grab all struct columns
  auto& source_children = StructVector::GetEntries(source);
  idx_t field_count = source_children.size();
  idx_t total_count = count * field_count;

  if (!VectorOperations::HasNotNull(source)) {
    auto nulls = FlatVector::Writer<list_entry_t>(result, count);
    for (idx_t i = 0; i < count; i++) {
      nulls.WriteNull();
    }
    ListVector::SetListSize(result, 0);
    return true;
  }

  // Allocate result
  ListVector::Reserve(result, total_count);

  // Create key vector with VARCHAR keys
  Vector varchar_keys(LogicalType::VARCHAR, field_count);
  auto& field_types = StructType::GetChildTypes(source.GetType());
  auto key_data = FlatVector::Writer<string_t>(varchar_keys, field_count);
  for (idx_t field_idx = 0; field_idx < field_count; field_idx++) {
    auto& field_name = field_types[field_idx].first;
    key_data.WriteValue(field_name.GetIdentifierName());
  }

  // Cast keys to result type
  auto& map_keys = MapVector::GetKeys(result);
  CastParameters key_parameters(parameters, cast_data.key_cast.GetCastData(),
                                local_state.key_state);
  auto keys_converted = cast_data.key_cast.Cast(varchar_keys, map_keys,
                                                field_count, key_parameters);

  // Slice the map keys to create the dictionary
  SelectionVector slice_sel(total_count);
  for (idx_t r = 0; r < count; r++) {
    for (idx_t f = 0; f < field_count; f++) {
      slice_sel.set_index(r * field_count + f, f);
    }
  }
  map_keys.Slice(slice_sel, total_count);

  // Fill the values vector
  bool values_converted = true;
  auto& map_values = MapVector::GetValues(result);
  for (idx_t field_idx = 0; field_idx < field_count; field_idx++) {
    auto& source_field = source_children[field_idx];
    Vector temp_converted(MapType::ValueType(result.GetType()), count);
    CastParameters child_params(parameters,
                                cast_data.value_casts[field_idx].GetCastData(),
                                local_state.values.local_states[field_idx]);
    auto success = cast_data.value_casts[field_idx].Cast(
      source_field, temp_converted, count, child_params);
    if (!success) {
      values_converted = false;
    }

    // Interleave results
    for (idx_t row_idx = 0; row_idx < count; row_idx++) {
      auto target_idx = row_idx * field_count + field_idx;
      // Copy also does a validity check
      VectorOperations::Copy(temp_converted, map_values, row_idx + 1, row_idx,
                             target_idx);
    }
  }

  // Check for nulls in the source rows, and set the list data
  auto validity_entries = source.Validity();
  auto list_data = FlatVector::Writer<list_entry_t>(result, count);
  for (idx_t i = 0; i < count; i++) {
    if (!validity_entries.IsValid(i)) {  // is row null?
      list_data.WriteNull();
      continue;
    }
    list_data.WriteValue(list_entry_t(i * field_count, field_count));
  }
  // Set the size
  ListVector::SetListSize(result, total_count);

  return keys_converted && values_converted;
}

BoundCastInfo DefaultCasts::StructCastSwitch(BindCastInput& input,
                                             const LogicalType& source,
                                             const LogicalType& target) {
  switch (target.id()) {
    case LogicalTypeId::STRUCT:
    case LogicalTypeId::TUPLE:
      return BoundCastInfo(
        StructBoundCastData::StructToStructCast,
        StructBoundCastData::BindStructToStructCast(input, source, target),
        StructBoundCastData::InitStructCastLocalState);
    case LogicalTypeId::VARCHAR:
      return BoundCastInfo(StructToVarcharCast,
                           StructBoundCastData::BindText(input, source),
                           StructBoundCastData::InitStructCastLocalState);
    case LogicalTypeId::MAP: {
      return BoundCastInfo(
        StructToMapCast,
        StructToMapBoundCastData::BindStructToMapCast(input, source, target),
        StructToMapBoundCastData::InitStructToMapCastLocalState);
    }
    default:
      return TryVectorNullCast;
  }
}

}  // namespace duckdb
