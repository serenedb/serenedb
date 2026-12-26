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

#include <absl/strings/match.h>

#include "iresearch/common/exception/conversion_exception.hpp"
#include "iresearch/common/vector/constant_vector.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/map_vector.hpp"
#include "iresearch/common/vector/struct_vector.hpp"
#include "iresearch/common/vector/union_vector.hpp"
#include "iresearch/function/cast/bound_cast_data.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

bool StructToUnionCast::AllowImplicitCastFromStruct(const LogicalType& source,
                                                    const LogicalType& target) {
  if (source.id() != LogicalTypeId::STRUCT) {
    return false;
  }
  auto target_fields = StructType::GetChildTypes(target);
  auto fields = StructType::GetChildTypes(source);
  if (target_fields.size() != fields.size()) {
    // Struct should have the same amount of fields as the union
    return false;
  }
  for (idx_t i = 0; i < target_fields.size(); i++) {
    auto& target_field = target_fields[i].second;
    auto& target_field_name = target_fields[i].first;
    auto& field = fields[i].second;
    auto& field_name = fields[i].first;
    if (i == 0) {
      // For the tag field we don't accept a type substitute as varchar
      if (target_field != field) {
        return false;
      }
      continue;
    }
    if (!absl::EqualsIgnoreCase(target_field_name, field_name)) {
      return false;
    }
    if (target_field != field && field != LogicalType::VARCHAR) {
      // We allow the field to be VARCHAR, since unsupported types get cast to
      // VARCHAR by EXPORT DATABASE (format PARQUET) i.e UNION(a BIT) becomes
      // STRUCT(a VARCHAR)
      return false;
    }
  }
  return true;
}

// Physical Cast execution

bool StructToUnionCast::Cast(Vector& source, Vector& result, idx_t count,
                             CastParameters& parameters) {
  auto& cast_data = downCast<StructBoundCastData>(*parameters.cast_data);
  auto& lstate = downCast<StructCastLocalState>(*parameters.local_state);

  D_ASSERT(source.GetType().id() == LogicalTypeId::STRUCT);
  D_ASSERT(result.GetType().id() == LogicalTypeId::UNION);
  D_ASSERT(cast_data.target.id() == LogicalTypeId::UNION);

  auto& source_children = StructVector::GetEntries(source);
  auto& target_children = StructVector::GetEntries(result);

  bool all_converted = true;
  for (idx_t i = 0; i < source_children.size(); i++) {
    auto& result_child_vector = target_children[i];
    auto& source_child_vector = source_children[i];
    CastParameters child_parameters(parameters,
                                    cast_data.child_cast_info[i].GetCastData(),
                                    lstate.local_states[i]);
    if (!cast_data.child_cast_info[i].Cast(
          source_child_vector, result_child_vector, count, child_parameters)) {
      all_converted = false;
    }
    // we flatten the child because we use FlatVector::SetNull below and we may
    // get non-flat from source/cast
    result_child_vector.Flatten();
  }

  if (source.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    result.SetVectorType(VectorType::CONSTANT_VECTOR);
    ConstantVector::SetNull(result, ConstantVector::IsNull(source));

    // if the tag is NULL, the union should be NULL
    auto& tag_vec = target_children[0];
    ConstantVector::SetNull(result, ConstantVector::IsNull(tag_vec));
  } else {
    // if the tag is NULL, the union should be NULL
    auto& tag_vec = target_children[0];
    auto source_validity = source.Validity();
    auto tag_validity = tag_vec.Validity();

    for (idx_t i = 0; i < count; i++) {
      if (!source_validity.IsValid(i) || !tag_validity.IsValid(i)) {
        FlatVector::SetNull(result, i, true);
      }
    }
  }

  auto check_tags = UnionVector::CheckUnionValidity(result, count);
  switch (check_tags) {
    case UnionInvalidReason::TAG_OUT_OF_RANGE:
      throw ConversionException(
        "One or more of the tags do not point to a valid union member");
    case UnionInvalidReason::VALIDITY_OVERLAP:
      throw ConversionException(
        "One or more rows in the produced UNION have validity set for more "
        "than 1 member");
    case UnionInvalidReason::TAG_MISMATCH:
      throw ConversionException(
        "One or more rows in the produced UNION have tags that don't point to "
        "the valid member");
    case UnionInvalidReason::NULL_TAG:
      throw ConversionException(
        "One or more rows in the produced UNION have a NULL tag");
    case UnionInvalidReason::VALID:
      break;
    default:
      throw InternalException("Struct to union cast failed for unknown reason");
  }

  FlatVector::SetSize(result, count_t(count));
  result.Verify();
  return all_converted;
}

// Bind cast

std::unique_ptr<BoundCastData> StructToUnionCast::BindData(
  BindCastInput& input, const LogicalType& source, const LogicalType& target) {
  std::vector<BoundCastInfo> child_cast_info;
  D_ASSERT(source.id() == LogicalTypeId::STRUCT);
  D_ASSERT(target.id() == LogicalTypeId::UNION);

  auto result_child_count = StructType::GetChildCount(target);
  D_ASSERT(result_child_count == StructType::GetChildCount(source));

  for (idx_t i = 0; i < result_child_count; i++) {
    auto& source_child = StructType::GetChildType(source, i);
    auto& target_child = StructType::GetChildType(target, i);

    auto child_cast = input.GetCastFunction(source_child, target_child);
    child_cast_info.push_back(std::move(child_cast));
  }
  return std::make_unique<StructBoundCastData>(std::move(child_cast_info),
                                               target);
}

BoundCastInfo StructToUnionCast::Bind(BindCastInput& input,
                                      const LogicalType& source,
                                      const LogicalType& target) {
  auto cast_data = StructToUnionCast::BindData(input, source, target);
  return BoundCastInfo(&StructToUnionCast::Cast, std::move(cast_data),
                       StructBoundCastData::InitStructCastLocalState);
}

}  // namespace duckdb
