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

static const LogicalType& ElementType(const LogicalType& type) {
  return type.id() == LogicalTypeId::ARRAY ? ArrayType::GetChildType(type)
                                           : ListType::GetChildType(type);
}

std::unique_ptr<ChildCastData> ChildCastData::Bind(BindCastInput& input,
                                                   const LogicalType& source,
                                                   const LogicalType& target) {
  return std::make_unique<ChildCastData>(
    input.GetCastFunction(ElementType(source), ElementType(target)));
}

std::unique_ptr<ChildCastData> ChildCastData::BindText(
  BindCastInput& input, const LogicalType& source) {
  auto data = Bind(input, source, LogicalType::LIST(LogicalType::VARCHAR));
  const auto& element = ElementType(source);
  data->child_texts = {NestedToVarcharCast::BindChildText(input, element)};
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

void ListCast::WriteText(const Vector& elements,
                         const NestedChildText& child_text, Vector& result,
                         idx_t count) {
  const auto lists = elements.Values<VectorListType<string_t>>();
  NestedTextRows rows(result, count);
  for (idx_t row = 0; row < count; row++) {
    const auto list = lists[row];
    if (!list.IsValid()) {
      rows.WriteNull();
      continue;
    }
    rows.Write(list.GetValue().length, [&](auto& text) IRS_FORCE_INLINE {
      text.Raw("[");
      idx_t idx = 0;
      for (const auto element : list.GetChildValues()) {
        if (idx > 0) {
          text.Raw(", ");
        }
        text.Value(idx++, child_text, element.IsValid(),
                   element.GetValueUnsafe());
      }
      text.Raw("]");
    });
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
    varchar_list, downCast<ChildCastData>(*parameters.cast_data).child_texts[0],
    result, count);
  return true;
}

static bool ListToArrayCast(Vector& source, Vector& result, idx_t count,
                            CastParameters& parameters) {
  auto& cast_data = downCast<ChildCastData>(*parameters.cast_data);
  auto array_size = ArrayType::GetSize(result.GetType());

  // only handle constant and flat vectors here for now
  if (source.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    result.SetVectorType(source.GetVectorType());
    if (ConstantVector::IsNull(source)) {
      ConstantVector::SetNull(result, count_t(count));
      return true;
    }

    auto ldata = ConstantVector::GetData<list_entry_t>(source)[0];
    if (!ConstantVector::IsNull(source) && ldata.length != array_size) {
      // Cant cast to array, list size mismatch
      auto msg = absl::StrCat("Cannot cast list with length ", ldata.length,
                              " to array with length ", array_size);
      HandleCastError::AssignError(msg, parameters,
                                   ERRCODE_ARRAY_SUBSCRIPT_ERROR);
      ConstantVector::SetNull(result, count_t(count));
      return false;
    }

    auto& source_cc = ListVector::GetChildMutable(source);

    if (ldata.offset == 0) {
      // Fast path: offset is zero, we can just cast `array_size` elements of
      // the child vectors directly Since the list was constant, there can only
      // be one sequence of data in the child vector
      return ChildCastData::CastElements(cast_data.child_cast_info, source_cc,
                                         result, array_size, parameters);
    }

    // Else, we need to copy the range we want to cast to a new vector and cast
    // that In theory we could slice the source child to create a dictionary,
    // but we would then have to flatten the result child which is going to
    // allocate a temp vector and perform a copy anyway. Since we just want to
    // copy a single contiguous range with a single offset, this is simpler.

    Vector payload_vector(source_cc.GetType(), array_size);
    VectorOperations::Copy(source_cc, payload_vector, ldata.offset + array_size,
                           ldata.offset, 0);
    return ChildCastData::CastElements(cast_data.child_cast_info,
                                       payload_vector, result, array_size,
                                       parameters);

  } else {
    source.Flatten();
    result.SetVectorType(VectorType::FLAT_VECTOR);

    auto child_type = ArrayType::GetChildType(result.GetType());
    auto& source_cc = ListVector::GetChildMutable(source);
    auto& result_cc = ArrayVector::GetChildMutable(result);
    auto ldata = FlatVector::GetData<list_entry_t>(source);

    auto child_count = array_size * count;
    SelectionVector child_sel(child_count);

    bool all_ok = true;

    for (idx_t i = 0; i < count; i++) {
      if (FlatVector::IsNull(source, i)) {
        FlatVector::SetNull(result, i, true);
        for (idx_t array_elem = 0; array_elem < array_size; array_elem++) {
          FlatVector::SetNull(result_cc, i * array_size + array_elem, true);
          child_sel.set_index(i * array_size + array_elem, 0);
        }
      } else if (ldata[i].length != array_size) {
        if (all_ok) {
          all_ok = false;
          auto msg =
            absl::StrCat("Cannot cast list with length ", ldata[i].length,
                         " to array with length ", array_size);
          HandleCastError::AssignError(msg, parameters,
                                       ERRCODE_ARRAY_SUBSCRIPT_ERROR);
        }
        FlatVector::SetNull(result, i, true);
        for (idx_t array_elem = 0; array_elem < array_size; array_elem++) {
          FlatVector::SetNull(result_cc, i * array_size + array_elem, true);
          child_sel.set_index(i * array_size + array_elem, 0);
        }
      } else {
        for (idx_t array_elem = 0; array_elem < array_size; array_elem++) {
          child_sel.set_index(i * array_size + array_elem,
                              ldata[i].offset + array_elem);
        }
      }
    }

    CastParameters child_parameters(parameters,
                                    cast_data.child_cast_info.GetCastData(),
                                    parameters.local_state);

    // Fast path: No lists are null
    // We can just cast the child vector directly
    // Note: Its worth doing a CheckAllValid here, the slow path is
    // significantly more expensive
    if (FlatVector::ValidityMutable(result).CheckAllValid(count)) {
      // Cast the entries the lists actually point at: the source child's size
      // is unrelated to array_size * count, so casting the first child_count
      // entries can both overrun the child and touch entries that no list
      // references.
      Vector source_slice(source_cc, child_sel, child_count);
      Vector payload_vector(result_cc.GetType(), child_count);

      all_ok &= cast_data.child_cast_info.Cast(source_slice, payload_vector,
                                               child_count, child_parameters);
      // The slice already put the entries in list order, so this is a straight
      // copy
      VectorOperations::Copy(payload_vector, result_cc, child_count, 0, 0);
      return all_ok;
    }

    // Slow path: Some lists are null, so we need to copy the data list by list
    // to the right place
    auto list_data = FlatVector::GetData<list_entry_t>(source);
    DataChunk cast_chunk;
    cast_chunk.Initialize(Allocator::DefaultAllocator(),
                          {source_cc.GetType(), result_cc.GetType()},
                          array_size);

    for (idx_t i = 0; i < count; i++) {
      if (FlatVector::IsNull(result, i)) {
        // We've already failed to cast this list above (e.g. length mismatch),
        // so theres nothing to do here.
        continue;
      } else {
        auto& list_cast_input = cast_chunk.data[0];
        auto& list_cast_output = cast_chunk.data[1];
        auto list_entry = list_data[i];

        VectorOperations::Copy(source_cc, list_cast_input,
                               list_entry.offset + array_size,
                               list_entry.offset, 0);

        all_ok &= cast_data.child_cast_info.Cast(
          list_cast_input, list_cast_output, array_size, child_parameters);
        VectorOperations::Copy(list_cast_output, result_cc, array_size, 0,
                               i * array_size);

        // Reset the cast_chunk
        cast_chunk.Reset();
      }
    }

    return all_ok;
  }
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
      return BoundCastInfo(ListToVarcharCast,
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
