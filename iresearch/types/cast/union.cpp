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

#include "iresearch/vector/union.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <ranges>

#include "iresearch/types/cast/bound_data.hpp"
#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/types/cast/vector_helpers.hpp"
#include "iresearch/types/name/lookup.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"

namespace duckdb {

struct UnionMemberBoundCastData : public BoundCastData {
  // mapping from source member index to target member index
  // these are always the same size as the source member count
  // (since all source members must be present in the target)
  std::vector<union_tag_t> tag_map;
  std::vector<BoundCastInfo> member_casts;

  LogicalType type;

  bool is_member_to_member;

  UnionMemberBoundCastData(std::vector<union_tag_t> tag_map,
                           std::vector<BoundCastInfo> member_casts,
                           const LogicalType& type, bool is_member_to_member)
    : tag_map(std::move(tag_map)),
      member_casts(std::move(member_casts)),
      type(type.Copy()),
      is_member_to_member(is_member_to_member) {}

  UnionMemberBoundCastData(std::vector<union_tag_t> tag_map,
                           std::vector<BoundCastInfo> member_cast_infos,
                           const LogicalType& type)
    : tag_map(std::move(tag_map)),
      member_casts(std::move(member_cast_infos)),
      type(type.Copy()),
      is_member_to_member(true) {}

  // This is ugly to take a vector of BoundCastInfo, however otherwise the
  // compiler complains
  UnionMemberBoundCastData(union_tag_t member_idx,
                           BoundCastInfo member_cast_info,
                           const LogicalType& type)
    : tag_map(1, member_idx), type(type.Copy()), is_member_to_member(false) {
    member_casts = std::vector<BoundCastInfo>();
    member_casts.emplace_back(member_cast_info.Copy());
  }

 public:
  std::unique_ptr<BoundCastData> Copy() const override {
    std::vector<BoundCastInfo> member_casts_copy;
    for (auto& member_cast : member_casts) {
      member_casts_copy.push_back(member_cast.Copy());
    }
    return std::make_unique<UnionMemberBoundCastData>(
      tag_map, std::move(member_casts_copy), type, is_member_to_member);
  }
};

//--------------------------------------------------------------------------------------------------
// ??? -> UNION
//--------------------------------------------------------------------------------------------------
// if the source can be implicitly cast to a member of the target union, the
// cast is valid

static std::unique_ptr<BoundCastData> BindToUnionMemberCast(
  BindCastInput& input, const LogicalType& source, const LogicalType& target,
  std::string& error) {
  D_ASSERT(target.id() == LogicalTypeId::UNION);

  // Vector of names/candidates that are optimal for cost
  std::vector<std::string_view> names;
  std::vector<UnionMemberBoundCastData> candidates;

  int64_t best_cost = std::numeric_limits<int64_t>::max();

  for (idx_t member_idx = 0; member_idx < UnionType::GetMemberCount(target);
       member_idx++) {
    const auto& member_type = UnionType::GetMemberType(target, member_idx);
    const auto& member_name = UnionType::GetMemberName(target, member_idx);
    auto member_cast_cost =
      input.function_set.ImplicitCastCost(source, member_type);
    if (member_cast_cost >= 0 && member_cast_cost <= best_cost) {
      if (member_cast_cost != best_cost) {
        names.clear();
        candidates.clear();
        best_cost = member_cast_cost;
      }
      names.emplace_back(member_name.GetIdentifierName());
      candidates.emplace_back(
        member_idx, input.GetCastFunction(source, member_type), member_type);
    }
  };

  // no possible casts found!
  if (candidates.empty()) {
    const auto source_name = source.ToString();
    error = absl::StrCat(
      "Type ", source_name, " can't be cast as ", target.ToString(), ". ",
      source_name,
      " can't be implicitly cast to any of the union member types: ",
      absl::StrJoin(
        std::views::iota(idx_t(0), UnionType::GetMemberCount(target)), ", ",
        [&](std::string* out, idx_t member_idx) {
          absl::StrAppend(
            out, UnionType::GetMemberType(target, member_idx).ToString());
        }));
    return nullptr;
  }

  // check if the cast is ambiguous (2 or more casts have the same cost)
  if (candidates.size() > 1) {
    // collect all the ambiguous types
    error = absl::StrCat(
      "Type ", source.ToString(), " can't be cast as ", target.ToString(),
      ". The cast is ambiguous, multiple possible members in target: ",
      absl::StrJoin(std::views::iota(size_t(0), candidates.size()), ", ",
                    [&](std::string* out, size_t i) {
                      absl::StrAppend(out, "'", names[i], " (",
                                      candidates[i].type.ToString(), ")'");
                    }),
      ". Disambiguate the target type by using the 'union_value(<tag> := "
      "<arg>)' function to promote the "
      "source value to a single member union before casting.");
    return nullptr;
  }

  // otherwise, return the selected cast
  return std::make_unique<UnionMemberBoundCastData>(std::move(candidates[0]));
}

//--------------------------------------------------------------------------------------------------
// UNION -> UNION
//--------------------------------------------------------------------------------------------------
// if the source member tags is a subset of the target member tags, and all the
// source members can be implicitly cast to the corresponding target members,
// the cast is valid. If this fails and the source can be implicitly cast to a
// member of target, the cast is also valid.
//
// VALID:   UNION(A, B)   ->   UNION(A, B, C)
// VALID:   UNION(A, C)   ->   UNION(A, UNION(A, C)) will result in A -> A and C
// -> UNION(A, C) VALID:   UNION(A, C)   ->   UNION(UNION(A, C)) will result in
// C -> UNION(A, C) VALID:   UNION(A, B)   ->   UNION(A, C)    if B can be
// implicitly cast to C
//
// INVALID: UNION(A, B, C)  ->  UNION(A, B)
// INVALID:  UNION(A, B)   ->  UNION(A, C)    if B can't be implicitly cast to C
// INVALID:  UNION(A, B, D)   ->  UNION(A, B, C)

static std::unique_ptr<BoundCastData> BindUnionToUnionCast(
  BindCastInput& input, const LogicalType& source, const LogicalType& target,
  std::string& error) {
  D_ASSERT(source.id() == LogicalTypeId::UNION);
  D_ASSERT(target.id() == LogicalTypeId::UNION);

  auto source_member_count = UnionType::GetMemberCount(source);

  auto tag_map = std::vector<union_tag_t>(source_member_count);
  auto member_casts = std::vector<BoundCastInfo>();

  const auto matches = MatchFields(target, source);
  for (idx_t source_idx = 0; source_idx < source_member_count; source_idx++) {
    const auto match = matches[source_idx + 1];
    if (!match.IsValid()) {
      // Try casting source to a member of target, but if it fails
      // use our error message.
      auto member_cast = BindToUnionMemberCast(input, source, target, error);
      if (!member_cast) {
        // no matching member tag found in the target set
        error = absl::StrCat("Type ", source.ToString(), " can't be cast as ",
                             target.ToString(), ". The member ",
                             SQLQuotedIdentifier::ToString(
                               UnionType::GetMemberName(source, source_idx)),
                             " is not present in target union");
      }
      return member_cast;
    }
    const auto target_idx = match.GetIndex() - 1;
    tag_map[source_idx] = static_cast<union_tag_t>(target_idx);
    member_casts.push_back(
      input.GetCastFunction(UnionType::GetMemberType(source, source_idx),
                            UnionType::GetMemberType(target, target_idx)));
  }

  return std::make_unique<UnionMemberBoundCastData>(
    tag_map, std::move(member_casts), target);
}

static std::unique_ptr<FunctionLocalState> InitToUnionLocalState(
  CastLocalStateParameters& parameters) {
  auto& cast_data = downCast<UnionMemberBoundCastData>(*parameters.cast_data);

  if (cast_data.is_member_to_member) {
    auto result = std::make_unique<StructCastLocalState>();

    for (auto& entry : cast_data.member_casts) {
      std::unique_ptr<FunctionLocalState> child_state;
      if (entry.HasInitLocalState()) {
        CastLocalStateParameters child_params(parameters, entry.GetCastData());
        child_state = entry.InitLocalState(child_params);
      }
      result->local_states.push_back(std::move(child_state));
    }
    return std::move(result);
  } else {
    auto& member_cast_info = cast_data.member_casts[0];
    if (!member_cast_info.HasInitLocalState()) {
      return nullptr;
    }
    CastLocalStateParameters child_parameters(parameters,
                                              member_cast_info.GetCastData());
    return member_cast_info.InitLocalState(child_parameters);
  }
}

static bool ToUnionMemberCast(Vector& source, Vector& result, idx_t count,
                              CastParameters& parameters) {
  D_ASSERT(result.GetType().id() == LogicalTypeId::UNION);
  auto& cast_data = downCast<UnionMemberBoundCastData>(*parameters.cast_data);
  auto& selected_member_vector =
    UnionVector::GetMember(result, cast_data.tag_map[0]);
  auto& member_cast_info = cast_data.member_casts[0];

  CastParameters child_parameters(parameters, member_cast_info.GetCastData(),
                                  parameters.local_state);
  bool all_converted = member_cast_info.Cast(source, selected_member_vector,
                                             count, child_parameters);
  UnionVector::SetToMember(result, cast_data.tag_map[0], selected_member_vector,
                           count, true);
  if (!all_converted) {
    // rows that failed to cast (under TRY_CAST) are NULL in the member - make
    // the union NULL as well
    auto source_validity = source.Validity();
    auto member_validity = selected_member_vector.Validity();
    if (result.GetVectorType() == VectorType::CONSTANT_VECTOR) {
      if (source_validity.IsValid(0) && !member_validity.IsValid(0)) {
        ConstantVector::SetNull(result, count_t(count));
      }
    } else {
      for (idx_t member_idx = 0;
           member_idx < UnionType::GetMemberCount(result.GetType());
           member_idx++) {
        UnionVector::GetMember(result, member_idx).Flatten();
      }
      for (idx_t row_idx = 0; row_idx < count; row_idx++) {
        if (source_validity.IsValid(row_idx) &&
            !member_validity.IsValid(row_idx)) {
          FlatVector::SetNull(result, row_idx, true);
        }
      }
    }
  }

  result.Verify();

  return all_converted;
}

static bool UnionMemberToMemberCast(Vector& source, Vector& result, idx_t count,
                                    CastParameters& parameters) {
  auto& cast_data = downCast<UnionMemberBoundCastData>(*parameters.cast_data);
  auto& lstate = downCast<StructCastLocalState>(*parameters.local_state);

  auto source_member_count = UnionType::GetMemberCount(source.GetType());
  auto target_member_count = UnionType::GetMemberCount(result.GetType());

  auto target_member_is_mapped = std::vector<bool>(target_member_count);

  auto& source_tag_vector = UnionVector::GetTags(source);
  auto source_tag_entries = source_tag_vector.Values<union_tag_t>();

  // Perform the casts from source to target members
  bool all_converted = true;
  for (idx_t member_idx = 0; member_idx < source_member_count; member_idx++) {
    auto target_member_idx = cast_data.tag_map[member_idx];

    auto& source_member_vector = UnionVector::GetMember(source, member_idx);
    auto& target_member_vector =
      UnionVector::GetMember(result, target_member_idx);
    auto& member_cast = cast_data.member_casts[member_idx];

    CastParameters child_parameters(parameters, member_cast.GetCastData(),
                                    lstate.local_states[member_idx]);
    if (!VectorCastHelpers::CastPresentRows(
          member_cast, source_member_vector, target_member_vector, count,
          child_parameters, [&](idx_t row) {
            const auto tag = source_tag_entries[row];
            return tag.IsValid() && tag.GetValue() == member_idx;
          })) {
      all_converted = false;
    }

    target_member_is_mapped[target_member_idx] = true;
  }

  // Set the unmapped target members to constant NULL.
  // If we cast UNION(A, B) -> UNION(A, B, C) we need to invalidate C so that
  // the invariants of the result union hold. (only member columns "selected"
  // by the rowwise corresponding tag in the tag vector should be valid)
  for (idx_t target_member_idx = 0; target_member_idx < target_member_count;
       target_member_idx++) {
    if (!target_member_is_mapped[target_member_idx]) {
      auto& target_member_vector =
        UnionVector::GetMember(result, target_member_idx);
      ConstantVector::SetNull(target_member_vector, count_t(count));
    }
  }

  // Update the tags in the result vector
  auto& result_tag_vector = UnionVector::GetTags(result);

  if (source.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    // Constant vector case optimization
    // member casts can emit non-flat vectors (e.g. a shredded VARIANT) -
    // flatten before marking constant
    result.FlattenAndSetConstant();
    if (ConstantVector::IsNull(source)) {
      ConstantVector::SetNull(result, count_t(count));
    } else {
      // map the tag
      auto source_tag =
        ConstantVector::GetData<union_tag_t>(source_tag_vector)[0];
      auto mapped_tag = cast_data.tag_map[source_tag];
      ConstantVector::GetData<union_tag_t>(result_tag_vector)[0] =
        UnsafeNumericCast<union_tag_t>(mapped_tag);
      // the selected member failed to cast (under TRY_CAST) - the union becomes
      // NULL
      if (!all_converted &&
          UnionVector::GetMember(source, source_tag).Validity().IsValid(0) &&
          !UnionVector::GetMember(result, mapped_tag).Validity().IsValid(0)) {
        ConstantVector::SetNull(result, count_t(count));
      }
    }
  } else {
    // Otherwise, use the unified vector format to access the source vector.

    // Ensure that all the result members are flat vectors
    // This is not always the case, e.g. when a member is cast using the default
    // TryNullCast function the resulting member vector will be a constant null
    // vector.
    for (idx_t target_member_idx = 0; target_member_idx < target_member_count;
         target_member_idx++) {
      UnionVector::GetMember(result, target_member_idx).Flatten();
    }

    // We assume that a union tag vector validity matches the union vector
    // validity.
    std::vector<std::unique_ptr<VectorValidityIterator>> source_member_validity;
    if (!all_converted) {
      for (idx_t member_idx = 0; member_idx < source_member_count;
           member_idx++) {
        source_member_validity.push_back(
          std::make_unique<VectorValidityIterator>(
            UnionVector::GetMember(source, member_idx)));
      }
    }

    for (idx_t row_idx = 0; row_idx < count; row_idx++) {
      auto entry = source_tag_entries[row_idx];
      if (entry.IsValid()) {
        // map the tag
        auto target_tag = cast_data.tag_map[entry.GetValue()];
        FlatVector::GetDataMutable<union_tag_t>(result_tag_vector)[row_idx] =
          UnsafeNumericCast<union_tag_t>(target_tag);
        // the selected member failed to cast (under TRY_CAST) - the union
        // becomes NULL
        if (!all_converted &&
            source_member_validity[entry.GetValue()]->IsValid(row_idx) &&
            !FlatVector::Validity(UnionVector::GetMember(result, target_tag))
               .RowIsValid(row_idx)) {
          FlatVector::SetNull(result, row_idx, true);
        }
      } else {
        // Issue: The members of the result is not always flatvectors
        // In the case of TryNullCast, the result member is constant.
        FlatVector::SetNull(result, row_idx, true);
      }
    }
  }

  FlatVector::SetSize(result, count_t(count));
  result.Verify();

  return all_converted;
}

static bool ToUnionCast(Vector& source, Vector& result, idx_t count,
                        CastParameters& parameters) {
  D_ASSERT(result.GetType().id() == LogicalTypeId::UNION);
  auto& cast_data = downCast<UnionMemberBoundCastData>(*parameters.cast_data);

  if (cast_data.is_member_to_member) {
    return UnionMemberToMemberCast(source, result, count, parameters);
  }
  return ToUnionMemberCast(source, result, count, parameters);
}

struct ImpossibleUnionCastData : public BoundCastData {
  explicit ImpossibleUnionCastData(std::string error)
    : error(std::move(error)) {}

  std::string error;

  std::unique_ptr<BoundCastData> Copy() const override {
    return std::make_unique<ImpossibleUnionCastData>(error);
  }
};

static bool ImpossibleUnionCast(Vector& source, Vector& result, idx_t count,
                                CastParameters& parameters) {
  const bool success = !VectorOperations::HasNotNull(source);
  if (!success) {
    HandleCastError::AssignError(
      downCast<ImpossibleUnionCastData>(*parameters.cast_data).error,
      parameters);
  }
  ConstantVector::SetNull(result, count_t(count));
  return success;
}

static BoundCastInfo MakeToUnionCast(std::unique_ptr<BoundCastData> cast_data,
                                     std::string error) {
  if (!cast_data) {
    return BoundCastInfo(
      ImpossibleUnionCast,
      std::make_unique<ImpossibleUnionCastData>(std::move(error)));
  }
  return BoundCastInfo(ToUnionCast, std::move(cast_data),
                       InitToUnionLocalState);
}

BoundCastInfo DefaultCasts::ImplicitToUnionCast(BindCastInput& input,
                                                const LogicalType& source,
                                                const LogicalType& target) {
  D_ASSERT(target.id() == LogicalTypeId::UNION);
  if (StructToUnionCast::AllowImplicitCastFromStruct(source, target)) {
    return StructToUnionCast::Bind(input, source, target);
  }
  std::string error;
  auto cast_data = BindToUnionMemberCast(input, source, target, error);
  return MakeToUnionCast(std::move(cast_data), std::move(error));
}

static bool UnionToVarcharCast(Vector& source, Vector& result, idx_t count,
                               CastParameters& parameters) {
  if (count == 0) {
    FlatVector::SetSize(result, count_t(0));
    return true;
  }
  // first cast all union members to varchar
  auto& cast_data = downCast<UnionMemberBoundCastData>(*parameters.cast_data);
  Vector varchar_union(cast_data.type, count);

  ToUnionCast(source, varchar_union, count, parameters);

  // now construct the actual varchar vector
  // varchar_union.Flatten(count);
  auto& tag_vector = UnionVector::GetTags(varchar_union);
  auto tag_entries = tag_vector.Values<union_tag_t>();

  auto result_data = FlatVector::Writer<string_t>(result, count);
  for (idx_t i = 0; i < count; i++) {
    auto tag_entry = tag_entries[i];
    if (!tag_entry.IsValid()) {
      result_data.WriteNull();
      continue;
    }

    auto tag = tag_entry.GetValue();
    auto& member = UnionVector::GetMember(varchar_union, tag);
    auto member_entries = member.Values<string_t>();
    auto member_entry = member_entries[i];
    if (member_entry.IsValid()) {
      result_data.WriteValue(member_entry.GetValue());
    } else {
      result_data.WriteValue("NULL");
    }
  }
  result.Verify();
  return true;
}

BoundCastInfo DefaultCasts::UnionCastSwitch(BindCastInput& input,
                                            const LogicalType& source,
                                            const LogicalType& target) {
  D_ASSERT(source.id() == LogicalTypeId::UNION);
  std::string error;
  switch (target.id()) {
    case LogicalTypeId::VARCHAR: {
      // bind a cast in which we convert all members to VARCHAR first
      child_list_t<LogicalType> varchar_members;
      for (idx_t member_idx = 0; member_idx < UnionType::GetMemberCount(source);
           member_idx++) {
        varchar_members.emplace_back(std::make_pair(
          UnionType::GetMemberName(source, member_idx), LogicalType::VARCHAR));
      }
      auto varchar_type = LogicalType::UNION(std::move(varchar_members));
      return BoundCastInfo(
        UnionToVarcharCast,
        BindUnionToUnionCast(input, source, varchar_type, error),
        InitToUnionLocalState);
    }
    case LogicalTypeId::UNION: {
      auto cast_data = BindUnionToUnionCast(input, source, target, error);
      return MakeToUnionCast(std::move(cast_data), std::move(error));
    }
    default:
      return TryVectorNullCast;
  }
}

}  // namespace duckdb
