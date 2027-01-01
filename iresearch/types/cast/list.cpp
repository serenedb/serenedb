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

#include "iresearch/vector/list.hpp"

#include <absl/strings/str_cat.h>

#include <optional>

#include "iresearch/types/cast/bound_data.hpp"
#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/types/cast/vector_helpers.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"

namespace duckdb {

std::unique_ptr<ChildCastData> ChildCastData::Bind(BindCastInput& input,
                                                   const LogicalType& source,
                                                   const LogicalType& target) {
  return std::make_unique<ChildCastData>(input.GetCastFunction(
    ListOrArrayChildType(source), ListOrArrayChildType(target)));
}

std::unique_ptr<ChildCastData> ChildCastData::BindText(
  BindCastInput& input, const LogicalType& source) {
  const auto& element = ListOrArrayChildType(source);
  auto data = std::make_unique<ChildCastData>(
    input.GetCastFunction(element, LogicalType::VARCHAR));
  data->child_texts = {
    NestedToVarcharCast::BindChildText(input, element, data->child_cast_info)};
  NestedToVarcharCast::WrapChildCast(input, element, data->child_cast_info);
  return data;
}

std::unique_ptr<FunctionLocalState> ChildCastData::InitLocalState(
  CastLocalStateParameters& parameters) {
  return downCast<ChildCastData>(*parameters.cast_data)
    .child_cast_info.InitChildState(parameters);
}

bool ListCast::ListToListCast(Vector& source, Vector& result, idx_t count,
                              CastParameters& parameters) {
  auto& cast_data = downCast<ChildCastData>(*parameters.cast_data);

  auto source_data = source.Values<list_entry_t>();
  auto& source_cc = ListVector::GetChildMutable(source);
  auto source_size = ListVector::GetListSize(source);
  CastParameters child_parameters(parameters,
                                  cast_data.child_cast_info.GetCastData(),
                                  parameters.local_state);

  // the entries can reference an arbitrary subset of the child vector (e.g.
  // after list_slice) - casting the whole child then does needless work and
  // reports errors for elements that are not part of any list a constant vector
  // repeats the same entry for every row, so only the first entry is inspected
  const auto is_constant =
    source.GetVectorType() == VectorType::CONSTANT_VECTOR;
  const idx_t entry_count = is_constant ? std::min<idx_t>(count, 1) : count;
  idx_t child_count = 0;
  bool covers_child = true;
  for (idx_t r = 0; r < entry_count; r++) {
    auto source_list = source_data[r];
    if (!source_list.IsValid()) {
      continue;
    }
    auto entry = source_list.GetValue();
    covers_child = covers_child && entry.offset == child_count;
    child_count += entry.length;
  }
  covers_child = covers_child && child_count == source_size;

  if (covers_child) {
    // the lists cover the child vector exactly and in order - cast it as-is and
    // keep the entries
    auto result_data = FlatVector::Writer<list_entry_t>(result, count);
    for (idx_t r = 0; r < count; r++) {
      auto source_list = source_data[r];
      if (!source_list.IsValid()) {
        result_data.WriteNull();
        continue;
      }
      result_data.WriteValue(source_list.GetValue());
    }
    ListVector::Reserve(result, source_size);
    auto& append_vector = ListVector::GetChildMutable(result);
    bool all_succeeded = cast_data.child_cast_info.Cast(
      source_cc, append_vector, source_size, child_parameters);
    ListVector::SetListSize(result, source_size);
    D_ASSERT(ListVector::GetListSize(result) == source_size);
    return all_succeeded;
  }

  // gather the referenced elements in list order, so only those are cast
  SelectionVector child_sel(child_count);
  idx_t child_offset = 0;
  for (idx_t r = 0; r < entry_count; r++) {
    auto source_list = source_data[r];
    if (!source_list.IsValid()) {
      continue;
    }
    auto entry = source_list.GetValue();
    for (idx_t i = 0; i < entry.length; i++) {
      child_sel.set_index(child_offset + i, entry.offset + i);
    }
    child_offset += entry.length;
  }

  auto result_data = FlatVector::Writer<list_entry_t>(result, count);
  child_offset = 0;
  for (idx_t r = 0; r < count; r++) {
    auto source_list = source_data[r];
    if (!source_list.IsValid()) {
      result_data.WriteNull();
      continue;
    }
    auto entry = source_list.GetValue();
    result_data.WriteValue(list_entry_t(child_offset, entry.length));
    if (!is_constant) {
      child_offset += entry.length;
    }
  }

  Vector source_slice(source_cc, child_sel, child_count);
  ListVector::Reserve(result, child_count);
  auto& append_vector = ListVector::GetChildMutable(result);
  bool all_succeeded = cast_data.child_cast_info.Cast(
    source_slice, append_vector, child_count, child_parameters);
  ListVector::SetListSize(result, child_count);
  return all_succeeded;
}

static bool ListToArrayCast(Vector& source, Vector& result, idx_t count,
                            CastParameters& parameters) {
  const auto array_size = ArrayType::GetSize(result.GetType());
  const bool is_constant =
    source.GetVectorType() == VectorType::CONSTANT_VECTOR;
  const idx_t rows = is_constant ? 1 : count;
  result.SetVectorType(is_constant ? VectorType::CONSTANT_VECTOR
                                   : VectorType::FLAT_VECTOR);

  const auto lists = source.Values<list_entry_t>();
  SelectionVector starts(rows);
  bool all_ok = true;
  bool in_order = true;
  idx_t array_count = 0;
  for (idx_t i = 0; i < rows; i++) {
    const auto list = lists[i];
    if (list.IsValid()) {
      const auto entry = list.GetValue();
      if (entry.length == array_size) {
        starts.set_index(array_count, entry.offset);
        in_order &=
          entry.offset == starts.get_index_unsafe(0) + array_count * array_size;
        array_count++;
        continue;
      }
      if (all_ok) {
        all_ok = false;
        HandleCastError::AssignError(
          absl::StrCat("Cannot cast list with length ", entry.length,
                       " to array with length ", array_size),
          parameters, ERRCODE_ARRAY_SUBSCRIPT_ERROR);
      }
    }
    if (is_constant) {
      ConstantVector::SetNull(result, count_t(count));
      return all_ok;
    }
    FlatVector::SetNull(result, i, true);
  }
  if (array_count == 0) {
    return all_ok;
  }

  // The arrays of a flat vector own their elements, since a caller may fill the
  // vector of the lists again. A cast of nested or equal types can refer to it.
  const auto& element_cast =
    downCast<ChildCastData>(*parameters.cast_data).child_cast_info;
  auto& source_child = ListVector::GetChildMutable(source);
  auto& result_child = ArrayVector::GetChildMutable(result);
  if (!in_order && element_cast.IsNopCast() &&
      ArrayVector::HasOnlyValues(source_child.Buffer()) &&
      ArrayVector::HasOnlyValues(result_child.Buffer())) {
    downCast<StandardVectorBuffer>(result_child.BufferMutable())
      .CopyLists(FlatVector::GetData(source_child), starts, array_count,
                 array_size);
    return all_ok;
  }
  const auto element_count = array_count * array_size;
  const auto first = starts.get_index_unsafe(0);
  auto elements = in_order ? Vector(source_child, first, first + element_count)
                           : Vector(source_child,
                                    ArrayVector::SelectElements(
                                      starts, 0, array_count, array_size, 1),
                                    element_count);
  const bool refers_to_source =
    element_cast.IsNopCast() ||
    element_cast.UsesFunction(DefaultCasts::ReinterpretCast) ||
    result_child.GetType().IsNested();
  if (is_constant || (array_count == rows && !refers_to_source)) {
    return ChildCastData::CastElements(element_cast, elements, result,
                                       element_count, parameters);
  }
  std::optional<Vector> converted;
  if (!element_cast.IsNopCast()) {
    converted.emplace(result_child.GetType(), element_count);
    CastParameters element_parameters(parameters, element_cast.GetCastData(),
                                      parameters.local_state);
    all_ok &= element_cast.Cast(elements, *converted, element_count,
                                element_parameters);
  }
  const auto& values = converted ? *converted : elements;
  const auto& validity = FlatVector::Validity(result);
  for (idx_t row = 0, copied = 0; copied < element_count; row++) {
    const auto begin = row;
    while (row < rows && validity.RowIsValid(row)) {
      row++;
    }
    const auto end = copied + (row - begin) * array_size;
    VectorOperations::Copy(values, result_child, end, copied,
                           begin * array_size);
    copied = end;
  }
  return all_ok;
}

BoundCastInfo DefaultCasts::ListCastSwitch(BindCastInput& input,
                                           const LogicalType& source,
                                           const LogicalType& target) {
  switch (target.id()) {
    case LogicalTypeId::LIST:
      return BoundCastInfo(ListCast::ListToListCast,
                           ChildCastData::Bind(input, source, target),
                           ChildCastData::InitLocalState);
    case LogicalTypeId::VARCHAR:
      return BoundCastInfo(ListCast::ToVarcharCast<ListCast::ListToListCast>,
                           ChildCastData::BindText(input, source),
                           ChildCastData::InitLocalState);
    case LogicalTypeId::ARRAY:
      return BoundCastInfo(ListToArrayCast,
                           ChildCastData::Bind(input, source, target),
                           ChildCastData::InitLocalState);
    default:
      return DefaultCasts::TryVectorNullCast;
  }
}

}  // namespace duckdb
