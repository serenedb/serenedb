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

#include <absl/strings/match.h>

#include <utility>

#include "iresearch/types/cast/bound_data.hpp"
#include "iresearch/types/cast/vector_helpers.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/struct.hpp"
#include "iresearch/vector/union.hpp"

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

static std::string InvalidUnionMessage(UnionInvalidReason reason) {
  switch (reason) {
    case UnionInvalidReason::TAG_OUT_OF_RANGE:
      return "One or more of the tags do not point to a valid union member";
    case UnionInvalidReason::VALIDITY_OVERLAP:
      return "One or more rows in the produced UNION have validity set for "
             "more than 1 member";
    case UnionInvalidReason::TAG_MISMATCH:
      return "One or more rows in the produced UNION have tags that don't "
             "point to the valid member";
    case UnionInvalidReason::NULL_TAG:
      return "One or more rows in the produced UNION have a NULL tag";
    default:
      throw InternalException("Struct to union cast failed for unknown reason");
  }
}

bool StructToUnionCast::Cast(Vector& source, Vector& result, idx_t count,
                             CastParameters& parameters) {
  auto& cast_data = downCast<StructBoundCastData>(*parameters.cast_data);
  auto& lstate = downCast<StructCastLocalState>(*parameters.local_state);

  D_ASSERT(source.GetType().id() == LogicalTypeId::STRUCT);
  D_ASSERT(result.GetType().id() == LogicalTypeId::UNION);
  D_ASSERT(cast_data.target.id() == LogicalTypeId::UNION);

  auto& source_children = StructVector::GetEntries(source);
  auto& target_children = StructVector::GetEntries(result);
  const auto source_tags = source_children[0].Values<union_tag_t>();
  bool all_converted = true;

  for (idx_t i = 0; i < source_children.size(); i++) {
    auto& result_child_vector = target_children[i];
    auto& source_child_vector = source_children[i];
    CastParameters child_parameters(parameters,
                                    cast_data.child_cast_info[i].GetCastData(),
                                    lstate.local_states[i]);
    const auto source_validity = source_child_vector.Validity();
    all_converted &= VectorCastHelpers::CastPresentRows(
      cast_data.child_cast_info[i], source_child_vector, result_child_vector,
      count, child_parameters, [&](idx_t row) {
        if (source_validity.IsValid(row)) {
          return true;
        }
        const auto tag = source_tags[row];
        return tag.IsValid() && tag.GetValue() + 1 == i;
      });
    // we flatten the child because we use FlatVector::SetNull below and we may
    // get non-flat from source/cast
    result_child_vector.Flatten();
  }

  const auto is_constant =
    source.GetVectorType() == VectorType::CONSTANT_VECTOR;
  const idx_t rows = is_constant ? 1 : count;
  if (is_constant) {
    result.SetVectorType(VectorType::CONSTANT_VECTOR);
    ConstantVector::SetNull(result, false);
  }

  bool owns_members = false;
  const auto set_null = [&](const idx_t row) {
    if (!std::exchange(owns_members, true)) {
      for (auto& member : target_children) {
        Vector owned{member.GetType(), count};
        VectorOperations::Copy(member, owned, count, 0, 0);
        FlatVector::SetSize(owned, count_t(count));
        member.Reference(owned);
      }
    }
    if (is_constant) {
      ConstantVector::SetNull(result, true);
    } else {
      FlatVector::SetNull(result, row, true);
    }
  };

  // if the tag is NULL, the union should be NULL
  const auto tags = Vector::Ref(target_children[0]);
  const auto source_validity = source.Validity();
  const auto tag_validity = tags.Validity();
  for (idx_t row = 0; row < rows; row++) {
    if (!source_validity.IsValid(row) || !tag_validity.IsValid(row)) {
      set_null(row);
    }
  }

  if (UnionVector::CheckUnionValidity(result, rows) !=
      UnionInvalidReason::VALID) {
    SelectionVector sel{1};
    for (idx_t row = 0; row < rows; row++) {
      sel.set_index(0, row);
      const auto reason = UnionVector::CheckUnionValidity(result, 1, sel);
      if (reason == UnionInvalidReason::VALID) {
        continue;
      }
      HandleCastError::AssignError(InvalidUnionMessage(reason), parameters);
      set_null(row);
      all_converted = false;
    }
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
