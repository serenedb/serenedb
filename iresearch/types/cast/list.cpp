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

#include <algorithm>

#include "iresearch/types/cast/bound_data.hpp"
#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/types/cast/vector_helpers.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/list_range.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/writer.hpp"

namespace duckdb {

std::unique_ptr<BoundCastData> ListBoundCastData::BindListToListCast(
  BindCastInput& input, const LogicalType& source, const LogicalType& target) {
  auto& source_child_type = ListType::GetChildType(source);
  auto& result_child_type = ListType::GetChildType(target);
  auto child_cast = input.GetCastFunction(source_child_type, result_child_type);
  return std::make_unique<ListBoundCastData>(std::move(child_cast));
}

static std::unique_ptr<BoundCastData> BindListToArrayCast(
  BindCastInput& input, const LogicalType& source, const LogicalType& target) {
  auto& source_child_type = ListType::GetChildType(source);
  auto& result_child_type = ArrayType::GetChildType(target);
  auto child_cast = input.GetCastFunction(source_child_type, result_child_type);
  return std::make_unique<ListBoundCastData>(std::move(child_cast));
}

std::unique_ptr<FunctionLocalState> ListBoundCastData::InitListLocalState(
  CastLocalStateParameters& parameters) {
  auto& cast_data = downCast<ListBoundCastData>(*parameters.cast_data);
  if (!cast_data.child_cast_info.HasInitLocalState()) {
    return nullptr;
  }
  CastLocalStateParameters child_parameters(
    parameters, cast_data.child_cast_info.GetCastData());
  return cast_data.child_cast_info.InitLocalState(child_parameters);
}

bool ListCast::ListToListCast(Vector& source, Vector& result, idx_t count,
                              CastParameters& parameters) {
  const bool constant = source.GetVectorType() == VectorType::CONSTANT_VECTOR;
  const auto lists = source.Values<list_entry_t>();
  auto output = FlatVector::Writer<list_entry_t>(result, count);
  ListChildRange range;
  for (idx_t i = 0; i < count; ++i) {
    const auto list = lists[i];
    if (!list.IsValid()) {
      output.WriteNull();
      continue;
    }
    const auto entry = list.GetValue();
    output.WriteValue({constant ? 0 : range.length, entry.length});
    if (!constant || !i) {
      range.Add(entry);
    }
  }

  const auto& cast =
    downCast<ListBoundCastData>(*parameters.cast_data).child_cast_info;
  CastParameters child_parameters(parameters, cast.GetCastData(),
                                  parameters.local_state);
  ListVector::Reserve(result, range.length);
  auto& elements = ListVector::GetChildMutable(source);
  auto& target = ListVector::GetChildMutable(result);
  const auto sel = range.Select(source, 0, count);
  const bool success = range.Apply(elements, sel, [&](Vector& input) {
    return cast.Cast(input, target, range.length, child_parameters);
  });
  ListVector::SetListSize(result, range.length);
  return success;
}

void ListCast::WriteText(const Vector& elements,
                         const NestedChildText& child_text, Vector& result,
                         idx_t count) {
  auto string_length_func = child_text.length;
  auto write_string_func = child_text.write;

  auto values = elements.Values<VectorListType<string_t>>();

  static constexpr idx_t SEP_LENGTH = 2;
  static constexpr idx_t NULL_LENGTH = 4;
  std::unique_ptr<bool[]> needs_quotes;
  idx_t needs_quotes_length = DConstants::INVALID_INDEX;

  auto result_data = FlatVector::Writer<string_t>(result, count);
  for (idx_t i = 0; i < count; i++) {
    auto list_entry = values[i];
    if (!list_entry.IsValid()) {
      result_data.WriteNull();
      continue;
    }
    auto list = list_entry.GetValue();
    // figure out how long the result needs to be
    if (!needs_quotes || list.length > needs_quotes_length) {
      needs_quotes = std::make_unique_for_overwrite<bool[]>(list.length);
      needs_quotes_length = list.length;
    }
    idx_t list_length = 2;  // "[" and "]"
    idx_t list_idx = 0;
    for (auto child_value : list_entry.GetChildValues()) {
      if (list_idx > 0) {
        list_length += SEP_LENGTH;  // ", "
      }
      // string length, or "NULL"
      if (child_value.IsValid()) {
        list_length +=
          string_length_func(child_value.GetValue(), needs_quotes[list_idx]);
      } else {
        list_length += NULL_LENGTH;
      }
      list_idx++;
    }
    auto& result_str = result_data.WriteEmptyString(list_length);
    auto dataptr = result_str.GetDataWriteable();
    idx_t offset = 0;
    dataptr[offset++] = '[';
    list_idx = 0;
    for (auto child_value : list_entry.GetChildValues()) {
      if (list_idx > 0) {
        memcpy(dataptr + offset, ", ", SEP_LENGTH);
        offset += SEP_LENGTH;
      }
      if (child_value.IsValid()) {
        offset += write_string_func(dataptr + offset, child_value.GetValue(),
                                    needs_quotes[list_idx]);
      } else {
        memcpy(dataptr + offset, "NULL", NULL_LENGTH);
        offset += NULL_LENGTH;
      }
      list_idx++;
    }
    dataptr[offset] = ']';
    result_str.Finalize();
  }
}

static bool ListToVarcharCast(Vector& source, Vector& result, idx_t count,
                              CastParameters& parameters) {
  // first cast the child vector to varchar[]
  Vector varchar_list(LogicalType::LIST(LogicalType::VARCHAR), count);
  FlatVector::SetSize(varchar_list, count);
  ListCast::ListToListCast(source, varchar_list, count, parameters);

  // now construct the actual varchar vector
  ListCast::WriteText(
    varchar_list,
    downCast<ListBoundCastData>(*parameters.cast_data).child_texts[0], result,
    count);
  return true;
}

namespace {

bool ListToArrayCast(Vector& source, Vector& result, idx_t count,
                     CastParameters& parameters) {
  const auto array_size = ArrayType::GetSize(result.GetType());
  const bool constant = source.GetVectorType() == VectorType::CONSTANT_VECTOR;
  const idx_t rows = constant ? std::min<idx_t>(count, 1) : count;
  result.SetVectorType(constant ? VectorType::CONSTANT_VECTOR
                                : VectorType::FLAT_VECTOR);
  const auto lists = source.Values<list_entry_t>();
  ListChildRange range;
  bool all_ok = true;
  for (idx_t i = 0; i < rows; ++i) {
    const auto list = lists[i];
    if (list.IsValid()) {
      const auto entry = list.GetValue();
      if (entry.length == array_size) {
        range.Add(entry);
        continue;
      }
      if (all_ok) {
        all_ok = false;
        HandleCastError::AssignError(
          absl::StrCat("Cannot cast list with length ", entry.length,
                       " to array with length ", array_size),
          parameters);
      }
    }
    if (constant) {
      ConstantVector::SetNull(result, count_t(count));
      return all_ok;
    }
    FlatVector::SetNull(result, i, true);
  }

  if (!range.length) {
    return all_ok;
  }
  auto& elements = ListVector::GetChildMutable(source);
  const auto& cast =
    downCast<ListBoundCastData>(*parameters.cast_data).child_cast_info;
  if (range.length == rows * array_size) {
    const auto sel = range.Select(source, 0, rows);
    if (sel.IsSet() && cast.IsNopCast()) {
      ArrayVector::GetChildMutable(result).Copy(elements, sel, 0, 0,
                                                range.length);
      return true;
    }
    return range.Apply(elements, sel, [&](Vector& input) {
      return ArrayBoundCastData::CastElements(cast, input, result, range.length,
                                              parameters);
    });
  }

  auto& target = ArrayVector::GetChildMutable(result);
  const auto& validity = FlatVector::Validity(result);
  if (cast.IsNopCast()) {
    for (idx_t i = 0; i < rows; ++i) {
      if (validity.RowIsValid(i)) {
        const auto offset = lists[i].GetValue().offset;
        VectorOperations::Copy(elements, target, offset + array_size, offset,
                               i * array_size);
      }
    }
    return all_ok;
  }
  DataChunk chunk;
  chunk.Initialize(Allocator::DefaultAllocator(),
                   {elements.GetType(), target.GetType()}, array_size);
  CastParameters child_parameters(parameters, cast.GetCastData(),
                                  parameters.local_state);
  for (idx_t i = 0; i < rows; ++i) {
    if (!validity.RowIsValid(i)) {
      continue;
    }
    const auto offset = lists[i].GetValue().offset;
    VectorOperations::Copy(elements, chunk.data[0], offset + array_size, offset,
                           0);
    FlatVector::SetSize(chunk.data[0], array_size);
    all_ok &=
      cast.Cast(chunk.data[0], chunk.data[1], array_size, child_parameters);
    VectorOperations::Copy(chunk.data[1], target, array_size, 0,
                           i * array_size);
    chunk.Reset();
  }
  return all_ok;
}

}  // namespace

BoundCastInfo DefaultCasts::ListCastSwitch(BindCastInput& input,
                                           const LogicalType& source,
                                           const LogicalType& target) {
  switch (target.id()) {
    case LogicalTypeId::LIST:
      return BoundCastInfo(
        ListCast::ListToListCast,
        ListBoundCastData::BindListToListCast(input, source, target),
        ListBoundCastData::InitListLocalState);
    case LogicalTypeId::VARCHAR: {
      auto data = ListBoundCastData::BindListToListCast(
        input, source, LogicalType::LIST(LogicalType::VARCHAR));
      auto& list_data = downCast<ListBoundCastData>(*data);
      auto& child_type = ListType::GetChildType(source);
      list_data.child_texts = {
        VectorCastHelpers::BindChildText(input, child_type)};
      NestedToVarcharCast::WrapChildCast(input, child_type,
                                         list_data.child_cast_info);
      return BoundCastInfo(ListToVarcharCast, std::move(data),
                           ListBoundCastData::InitListLocalState);
    }
    case LogicalTypeId::ARRAY:
      return BoundCastInfo(ListToArrayCast,
                           BindListToArrayCast(input, source, target),
                           ListBoundCastData::InitListLocalState);
    default:
      return DefaultCasts::TryVectorNullCast;
  }
}

/*

 */

}  // namespace duckdb
