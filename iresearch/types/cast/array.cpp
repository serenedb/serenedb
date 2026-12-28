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

#include "iresearch/vector/array.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/types/cast/bound_data.hpp"
#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/types/cast/vector_helpers.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/string.hpp"

namespace duckdb {

std::unique_ptr<BoundCastData> ArrayBoundCastData::BindArrayToArrayCast(
  BindCastInput& input, const LogicalType& source, const LogicalType& target) {
  auto& source_child_type = ArrayType::GetChildType(source);
  auto& result_child_type = ArrayType::GetChildType(target);
  auto child_cast = input.GetCastFunction(source_child_type, result_child_type);
  return std::make_unique<ArrayBoundCastData>(std::move(child_cast));
}

static std::unique_ptr<BoundCastData> BindArrayToListCast(
  BindCastInput& input, const LogicalType& source, const LogicalType& target) {
  D_ASSERT(source.id() == LogicalTypeId::ARRAY);
  D_ASSERT(target.id() == LogicalTypeId::LIST);

  auto& source_child_type = ArrayType::GetChildType(source);
  auto& result_child_type = ListType::GetChildType(target);
  auto child_cast = input.GetCastFunction(source_child_type, result_child_type);
  return std::make_unique<ArrayBoundCastData>(std::move(child_cast));
}

std::unique_ptr<FunctionLocalState> ArrayBoundCastData::InitArrayLocalState(
  CastLocalStateParameters& parameters) {
  auto& cast_data = downCast<ArrayBoundCastData>(*parameters.cast_data);
  if (!cast_data.child_cast_info.HasInitLocalState()) {
    return nullptr;
  }
  CastLocalStateParameters child_parameters(
    parameters, cast_data.child_cast_info.GetCastData());
  return cast_data.child_cast_info.InitLocalState(child_parameters);
}

bool ArrayBoundCastData::CastElements(const BoundCastInfo& element_cast,
                                      Vector& source, Vector& array,
                                      idx_t count, CastParameters& parameters) {
  auto& elements = ArrayVector::GetChildMutable(array);
  CastParameters element_parameters(parameters, element_cast.GetCastData(),
                                    parameters.local_state);
  const auto& validity = array.Buffer().GetValidityMask();
  const auto array_size = ArrayType::GetSize(array.GetType());
  const bool all_ok = VectorCastHelpers::CastPresentRows(
    element_cast, source, elements, count, element_parameters,
    [&](idx_t element) { return validity.RowIsValid(element / array_size); });
  elements.Flatten();
  return all_ok;
}

//------------------------------------------------------------------------------
// ARRAY -> ARRAY
//------------------------------------------------------------------------------
static bool ArrayToArrayCast(Vector& source, Vector& result, idx_t count,
                             CastParameters& parameters) {
  auto source_array_size = ArrayType::GetSize(source.GetType());
  auto target_array_size = ArrayType::GetSize(result.GetType());
  if (source_array_size != target_array_size) {
    // Cant cast between arrays of different sizes
    auto msg = absl::StrCat("Cannot cast array of size ", source_array_size,
                            " to array of size ", target_array_size);
    HandleCastError::AssignError(msg, parameters);
    // every row fails, so just return null
    ConstantVector::SetNull(result, count_t(count));
    return false;
  }

  auto& cast_data = downCast<ArrayBoundCastData>(*parameters.cast_data);
  if (source.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    result.SetVectorType(VectorType::CONSTANT_VECTOR);

    if (ConstantVector::IsNull(source)) {
      ConstantVector::SetNull(result, true);
      return true;
    }

    const bool all_ok = ArrayBoundCastData::CastElements(
      cast_data.child_cast_info, ArrayVector::GetChildMutable(source), result,
      source_array_size, parameters);
    FlatVector::SetSize(result, count_t(count));
    return all_ok;
  }
  source.Flatten();
  FlatVector::CopyValidity(result, source, count);
  return ArrayBoundCastData::CastElements(
    cast_data.child_cast_info, ArrayVector::GetChildMutable(source), result,
    count * source_array_size, parameters);
}

//------------------------------------------------------------------------------
// ARRAY -> LIST
//------------------------------------------------------------------------------
static bool ArrayToListCast(Vector& source, Vector& result, idx_t count,
                            CastParameters& parameters) {
  auto& cast_data = downCast<ArrayBoundCastData>(*parameters.cast_data);

  // FIXME: dont flatten
  source.Flatten();

  auto array_size = ArrayType::GetSize(source.GetType());
  auto child_count = count * array_size;

  ListVector::Reserve(result, child_count);

  auto& source_child = ArrayVector::GetChildMutable(source);
  auto& result_child = ListVector::GetChildMutable(result);

  CastParameters child_parameters(parameters,
                                  cast_data.child_cast_info.GetCastData(),
                                  parameters.local_state);
  const auto& validity = FlatVector::Validity(source);
  bool all_ok = VectorCastHelpers::CastPresentRows(
    cast_data.child_cast_info, source_child, result_child, child_count,
    child_parameters,
    [&](idx_t element) { return validity.RowIsValid(element / array_size); });
  // set the list size after the child cast, since the cast may have replaced
  // the child buffer
  ListVector::SetListSize(result, child_count);

  auto list_data = FlatVector::Writer<list_entry_t>(result, count);
  for (idx_t i = 0; i < count; i++) {
    if (FlatVector::IsNull(source, i)) {
      list_data.WriteNull();
      continue;
    }

    list_data.WriteValue(list_entry_t(i * array_size, array_size));
  }
  return all_ok;
}

//------------------------------------------------------------------------------
// ARRAY -> VARCHAR
//------------------------------------------------------------------------------
static bool ArrayToVarcharCast(Vector& source, Vector& result, idx_t count,
                               CastParameters& parameters) {
  Vector varchar_list(LogicalType::LIST(LogicalType::VARCHAR), count);
  ArrayToListCast(source, varchar_list, count, parameters);
  ListCast::WriteText(
    varchar_list,
    downCast<ArrayBoundCastData>(*parameters.cast_data).child_text, result,
    count);
  return true;
}

BoundCastInfo DefaultCasts::ArrayCastSwitch(BindCastInput& input,
                                            const LogicalType& source,
                                            const LogicalType& target) {
  switch (target.id()) {
    case LogicalTypeId::VARCHAR: {
      auto data = BindArrayToListCast(input, source,
                                      LogicalType::LIST(LogicalType::VARCHAR));
      auto& array_data = downCast<ArrayBoundCastData>(*data);
      auto& child_type = ArrayType::GetChildType(source);
      array_data.child_text =
        VectorCastHelpers::BindChildText(input, child_type);
      NestedToVarcharCast::WrapChildCast(input, child_type,
                                         array_data.child_cast_info);
      return BoundCastInfo(ArrayToVarcharCast, std::move(data),
                           ArrayBoundCastData::InitArrayLocalState);
    }
    case LogicalTypeId::ARRAY:
      return BoundCastInfo(
        ArrayToArrayCast,
        ArrayBoundCastData::BindArrayToArrayCast(input, source, target),
        ArrayBoundCastData::InitArrayLocalState);
    case LogicalTypeId::LIST:
      return BoundCastInfo(ArrayToListCast,
                           BindArrayToListCast(input, source, target),
                           ArrayBoundCastData::InitArrayLocalState);
    default:
      return DefaultCasts::TryVectorNullCast;
  };
}

}  // namespace duckdb
