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

#include "iresearch/types/cast/combine_types.hpp"

#include "iresearch/types/name/lookup.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/optional_idx.hpp"

namespace duckdb {

static bool IsUserDefined(const LogicalType& type) {
  return type.IsNamed() &&
         (type.Oid() == 0 || !sdb::catalog::IsBuiltin(type.Oid()));
}

static bool HaveFields(const LogicalType& left, const LogicalType& right) {
  return StructType::IsStruct(left.id()) && StructType::IsStruct(right.id());
}

static bool HaveSameKind(const LogicalType& left, const LogicalType& right) {
  return left.id() == right.id() || HaveFields(left, right);
}

static bool IsBuiltin(const LogicalType& type) {
  return type.IsNamed() && !IsUserDefined(type);
}

static bool HasNoTypeYet(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::SQLNULL:
    case LogicalTypeId::UNKNOWN:
    case LogicalTypeId::STRING_LITERAL:
      return true;
    default:
      return false;
  }
}

static bool ReadsAsText(const LogicalType& type, const LogicalType& other) {
  return type.id() == LogicalTypeId::ENUM && !HasNoTypeYet(other);
}

static bool CombineNamedTypes(LogicalTypeResolver& logical_type_resolver,
                              const LogicalType& left, const LogicalType& right,
                              LogicalType& result) {
  const bool same_kind = HaveSameKind(left, right);
  const bool as_text =
    !same_kind && (ReadsAsText(left, right) || ReadsAsText(right, left));
  if (left == right || !(same_kind || as_text) ||
      !(IsUserDefined(left) || IsUserDefined(right))) {
    result = left.IsNamed() ? left : right;
    return true;
  }
  if (HaveFields(left, right) && (IsBuiltin(left) || IsBuiltin(right))) {
    return false;
  }
  const auto plain_left = left.WithoutName();
  const auto plain_right = right.WithoutName();
  if (!logical_type_resolver.Operation(plain_left, plain_right, result)) {
    return false;
  }
  if (as_text) {
    return true;
  }
  if (left.IsNamed() && plain_left == result) {
    result = left;
  } else if (right.IsNamed() && plain_right == result) {
    result = right;
  }
  return true;
}

static bool CombineStructTypes(LogicalTypeResolver& logical_type_resolver,
                               const LogicalType& left,
                               const LogicalType& right, LogicalType& result) {
  auto& left_children = StructType::GetChildTypes(left);
  auto& right_children = StructType::GetChildTypes(right);

  auto left_unnamed = StructType::IsUnnamed(left);
  auto right_unnamed = StructType::IsUnnamed(right);
  auto is_unnamed = left_unnamed || right_unnamed;
  child_list_t<LogicalType> child_types;

  // At least one side is unnamed, so we attempt positional casting.
  if (is_unnamed) {
    if (left_children.size() != right_children.size()) {
      // We can't cast, or create the super-set.
      return false;
    }

    for (idx_t i = 0; i < left_children.size(); i++) {
      LogicalType child_type;
      if (!logical_type_resolver.Operation(
            left_children[i].second, right_children[i].second, child_type)) {
        return false;
      }
      auto& child_name =
        left_unnamed ? right_children[i].first : left_children[i].first;
      child_types.emplace_back(child_name, std::move(child_type));
    }
    // both sides unnamed -> the result is an unnamed TUPLE, otherwise a named
    // STRUCT
    if (left_unnamed && right_unnamed) {
      result = LogicalType::TUPLE(std::move(child_types));
    } else {
      result = LogicalType::STRUCT(std::move(child_types));
    }
    return true;
  }

  // Create a super-set of the STRUCT fields.
  const auto matches = MatchFields(left, right);
  child_types = left_children;
  for (idx_t i = 0; i < right_children.size(); i++) {
    const auto& right_child = right_children[i];
    if (!matches[i].IsValid()) {
      child_types.push_back(right_child);
      continue;
    }

    // We need to recurse to ensure the children have a maximum logical type.
    LogicalType child_type;
    auto& left_child = child_types[matches[i].GetIndex()];
    if (!logical_type_resolver.Operation(left_child.second, right_child.second,
                                         child_type)) {
      return false;
    }
    left_child.second = std::move(child_type);
  }

  result = LogicalType::STRUCT(std::move(child_types));
  return true;
}

static LogicalType CombineDecimals(const LogicalType& left,
                                   const LogicalType& right) {
  // unify the width/scale so that the resulting decimal always fits
  // "width - scale" gives us the number of digits on the left side of the
  // decimal point "scale" gives us the number of digits allowed on the right of
  // the decimal point using the max of these of the two types gives us the new
  // decimal size
  auto extra_width_left =
    DecimalType::GetWidth(left) - DecimalType::GetScale(left);
  auto extra_width_right =
    DecimalType::GetWidth(right) - DecimalType::GetScale(right);
  auto extra_width = std::max<uint8_t>(NumericCast<uint8_t>(extra_width_left),
                                       NumericCast<uint8_t>(extra_width_right));
  auto scale = std::max<uint8_t>(DecimalType::GetScale(left),
                                 DecimalType::GetScale(right));
  auto width = NumericCast<uint8_t>(extra_width + scale);
  if (width > DecimalType::MaxWidth()) {
    // if the resulting decimal does not fit, we truncate the scale
    width = DecimalType::MaxWidth();
    scale = NumericCast<uint8_t>(width - extra_width);
  }
  return LogicalType::DECIMAL(width, scale);
}

static bool CombineEqualArray(LogicalTypeResolver& logical_type_resolver,
                              const LogicalType& left, const LogicalType& right,
                              LogicalType& result) {
  LogicalType new_child;
  if (!logical_type_resolver.Operation(ArrayType::GetChildType(left),
                                       ArrayType::GetChildType(right),
                                       new_child)) {
    return false;
  }
  auto new_size = std::max(ArrayType::GetSize(left), ArrayType::GetSize(right));
  result = LogicalType::ARRAY(new_child, new_size);
  return true;
}
static bool CombineEqualUnion(LogicalTypeResolver& logical_type_resolver,
                              const LogicalType& left, const LogicalType& right,
                              LogicalType& result) {
  if (left == right) {
    result = left;
    return true;
  }
  const auto left_count = UnionType::GetMemberCount(left);
  const auto right_count = UnionType::GetMemberCount(right);
  const auto matches = MatchFields(left, right);
  child_list_t<LogicalType> members;
  members.reserve(left_count + right_count);
  for (idx_t i = 0; i < left_count; i++) {
    members.emplace_back(UnionType::GetMemberName(left, i),
                         UnionType::GetMemberType(left, i));
  }
  for (idx_t i = 0; i < right_count; i++) {
    const auto& match = matches[i + 1];
    const auto& type = UnionType::GetMemberType(right, i);
    if (!match.IsValid()) {
      members.emplace_back(UnionType::GetMemberName(right, i), type);
      continue;
    }
    LogicalType common;
    auto& member = members[match.GetIndex() - 1].second;
    if (!logical_type_resolver.Operation(member, type, common)) {
      return false;
    }
    member = std::move(common);
  }
  if (members.size() > UnionType::MAX_UNION_MEMBERS) {
    return false;
  }
  result = LogicalType::UNION(std::move(members));
  return true;
}

static std::optional<bool> CombineEqualTypes(LogicalTypeResolver& resolver,
                                             const LogicalType& left,
                                             const LogicalType& right,
                                             LogicalType& result) {
  switch (left.id()) {
    case LogicalTypeId::STRING_LITERAL:
      result = LogicalType::VARCHAR;
      return true;
    case LogicalTypeId::INTEGER_LITERAL:
      // for two integer literals we unify the underlying types
      return resolver.Operation(IntegerLiteral::GetType(left),
                                IntegerLiteral::GetType(right), result);
    case LogicalTypeId::ENUM:
      // If both types are different ENUMs we do a string comparison.
      result = left == right ? left : LogicalType::VARCHAR;
      return true;
    case LogicalTypeId::VARCHAR:
      // varchar: use type that has collation (if any)
      result = StringType::GetCollation(right).empty() ? left : right;
      return true;
    case LogicalTypeId::DECIMAL:
      result = CombineDecimals(left, right);
      return true;
    case LogicalTypeId::LIST:
    case LogicalTypeId::MAP: {
      LogicalType child;
      if (!resolver.Operation(ListType::GetChildType(left),
                              ListType::GetChildType(right), child)) {
        return false;
      }
      result = left.id() == LogicalTypeId::LIST ? LogicalType::LIST(child)
                                                : LogicalType::MAP(child);
      return true;
    }
    case LogicalTypeId::ARRAY:
      return CombineEqualArray(resolver, left, right, result);
    case LogicalTypeId::UNION:
      return CombineEqualUnion(resolver, left, right, result);
    default:
      return std::nullopt;
  }
}

std::optional<bool> CombineDefaultTypes(LogicalTypeResolver& resolver,
                                        const LogicalType& left,
                                        const LogicalType& right,
                                        LogicalType& result) {
  if ((left.HasBase() || right.HasBase()) && left != right) {
    return resolver.Operation(left.Base(), right.Base(), result);
  }
  if (left.IsNamed() || right.IsNamed()) {
    return CombineNamedTypes(resolver, left, right, result);
  }
  if (left.id() == right.id() && !HaveFields(left, right)) {
    return CombineEqualTypes(resolver, left, right, result);
  }
  const auto either = [&](LogicalTypeId id) {
    return left.id() == id || right.id() == id;
  };
  if (either(LogicalTypeId::VARIANT)) {
    result = right.id() == LogicalTypeId::VARIANT ? right : left;
    return true;
  }
  // NULL/unknown (parameter) types always take the other type
  for (const auto id : {LogicalTypeId::SQLNULL, LogicalTypeId::UNKNOWN}) {
    if (either(id)) {
      result = LogicalType::NormalizeType(left.id() == id ? right : left);
      return true;
    }
  }
  if (either(LogicalTypeId::ENUM)) {
    // for enums, match the varchar rules
    return left.id() == LogicalTypeId::ENUM
             ? resolver.Operation(LogicalType::VARCHAR, right, result)
             : resolver.Operation(left, LogicalType::VARCHAR, result);
  }
  // STRUCT and TUPLE are structurally compatible - combine them positionally
  if (HaveFields(left, right)) {
    return CombineStructTypes(resolver, left, right, result);
  }
  // for everything but enums - string literals also take the other type
  if (either(LogicalTypeId::STRING_LITERAL)) {
    result = TypeVisitor::NullsAsText(LogicalType::NormalizeType(
      left.id() == LogicalTypeId::STRING_LITERAL ? right : left));
    return true;
  }
  if (either(LogicalTypeId::BIGNUM) &&
      (either(LogicalTypeId::FLOAT) || either(LogicalTypeId::DECIMAL))) {
    const auto& other = left.id() == LogicalTypeId::BIGNUM ? right : left;
    const bool keeps_digits =
      other.id() == LogicalTypeId::DECIMAL &&
      (resolver.is_equality || DecimalType::GetScale(other) == 0);
    result = keeps_digits ? LogicalType::BIGNUM : LogicalType::DOUBLE;
    return true;
  }
  return std::nullopt;
}

}  // namespace duckdb
