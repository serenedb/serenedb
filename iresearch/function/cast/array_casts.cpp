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

#include <absl/strings/str_cat.h>

#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/vector/array_vector.hpp"
#include "iresearch/common/vector/constant_vector.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/function/cast/bound_cast_data.hpp"
#include "iresearch/function/cast/cast_function_set.hpp"
#include "iresearch/function/cast/default_casts.hpp"
#include "iresearch/function/cast/vector_cast_helpers.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

std::unique_ptr<BoundCastData> ArrayBoundCastData::BindArrayToArrayCast(
  BindCastInput& input, const LogicalType& source, const LogicalType& target) {
  std::vector<BoundCastInfo> child_cast_info;
  auto& source_child_type = ArrayType::GetChildType(source);
  auto& result_child_type = ArrayType::GetChildType(target);
  auto child_cast = input.GetCastFunction(source_child_type, result_child_type);
  return std::make_unique<ArrayBoundCastData>(std::move(child_cast));
}

static std::unique_ptr<BoundCastData> BindArrayToListCast(
  BindCastInput& input, const LogicalType& source, const LogicalType& target) {
  D_ASSERT(source.id() == LogicalTypeId::ARRAY);
  D_ASSERT(target.id() == LogicalTypeId::LIST);

  std::vector<BoundCastInfo> child_cast_info;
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

    auto& source_cc = ArrayVector::GetChildMutable(source);
    auto& result_cc = ArrayVector::GetChildMutable(result);

    // If the array vector is constant, the child vector must be flat (or
    // constant if array size is 1)
    D_ASSERT(source_cc.GetVectorType() == VectorType::FLAT_VECTOR ||
             source_array_size == 1);

    CastParameters child_parameters(parameters,
                                    cast_data.child_cast_info.GetCastData(),
                                    parameters.local_state);
    bool all_ok = cast_data.child_cast_info.Cast(
      source_cc, result_cc, source_array_size, child_parameters);
    FlatVector::SetSize(result, count_t(count));
    return all_ok;
  }
  source.Flatten();
  FlatVector::CopyValidity(result, source, count);
  auto& source_cc = ArrayVector::GetChildMutable(source);
  auto& result_cc = ArrayVector::GetChildMutable(result);

  CastParameters child_parameters(parameters,
                                  cast_data.child_cast_info.GetCastData(),
                                  parameters.local_state);
  bool all_ok = cast_data.child_cast_info.Cast(
    source_cc, result_cc, count * source_array_size, child_parameters);
  return all_ok;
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
  bool all_ok = cast_data.child_cast_info.Cast(source_child, result_child,
                                               child_count, child_parameters);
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
