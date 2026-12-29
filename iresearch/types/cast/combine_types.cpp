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

static bool CombineBases(LogicalTypeResolver& logical_type_resolver,
                         const LogicalType& left, const LogicalType& right,
                         LogicalType& result) {
  return logical_type_resolver.Operation(left.Base(), right.Base(), result);
}

static bool MatchesBase(const LogicalType& left, const LogicalType& right) {
  return (left.HasBase() || right.HasBase()) && left != right;
}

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

static bool MatchesNamed(const LogicalType& left, const LogicalType& right) {
  return left.IsNamed() || right.IsNamed();
}

// ===========================================
// ================== EQUAL ==================
// ===========================================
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

static bool CombineEqualStringLiteral(
  LogicalTypeResolver& logical_type_resolver, const LogicalType& left,
  const LogicalType& right, LogicalType& result) {
  result = LogicalType::VARCHAR;
  return true;
}
static bool CombineEqualIntegerLiteral(
  LogicalTypeResolver& logical_type_resolver, const LogicalType& left,
  const LogicalType& right, LogicalType& result) {
  // for two integer literals we unify the underlying types
  return logical_type_resolver.Operation(
    IntegerLiteral::GetType(left), IntegerLiteral::GetType(right), result);
}
static bool CombineEqualEnum(LogicalTypeResolver& logical_type_resolver,
                             const LogicalType& left, const LogicalType& right,
                             LogicalType& result) {
  // If both types are different ENUMs we do a string comparison.
  result = left == right ? left : LogicalType::VARCHAR;
  return true;
}
static bool CombineEqualVarchar(LogicalTypeResolver& logical_type_resolver,
                                const LogicalType& left,
                                const LogicalType& right, LogicalType& result) {
  // varchar: use type that has collation (if any)
  if (StringType::GetCollation(right).empty()) {
    result = left;
  } else {
    result = right;
  }
  return true;
}
static bool CombineEqualDecimal(LogicalTypeResolver& logical_type_resolver,
                                const LogicalType& left,
                                const LogicalType& right, LogicalType& result) {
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
  result = LogicalType::DECIMAL(width, scale);
  return true;
}
static bool CombineEqualList(LogicalTypeResolver& logical_type_resolver,
                             const LogicalType& left, const LogicalType& right,
                             LogicalType& result) {
  // list: perform max recursively on child type
  LogicalType new_child;
  if (!logical_type_resolver.Operation(ListType::GetChildType(left),
                                       ListType::GetChildType(right),
                                       new_child)) {
    return false;
  }
  result = LogicalType::LIST(new_child);
  return true;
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
static bool CombineEqualMap(LogicalTypeResolver& logical_type_resolver,
                            const LogicalType& left, const LogicalType& right,
                            LogicalType& result) {
  // map: perform max recursively on child type
  LogicalType new_child;
  if (!logical_type_resolver.Operation(ListType::GetChildType(left),
                                       ListType::GetChildType(right),
                                       new_child)) {
    return false;
  }
  result = LogicalType::MAP(new_child);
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

static bool EqualMatchesStringLiteral(const LogicalType& left,
                                      const LogicalType& right) {
  if (left.id() != right.id()) {
    // rule only applies to equal types
    return false;
  }
  return left.id() == LogicalTypeId::STRING_LITERAL;
}

static bool EqualMatchesIntegerLiteral(const LogicalType& left,
                                       const LogicalType& right) {
  if (left.id() != right.id()) {
    // rule only applies to equal types
    return false;
  }
  return left.id() == LogicalTypeId::INTEGER_LITERAL;
}

static bool EqualMatchesEnum(const LogicalType& left,
                             const LogicalType& right) {
  if (left.id() != right.id()) {
    // rule only applies to equal types
    return false;
  }
  return left.id() == LogicalTypeId::ENUM;
}

static bool EqualMatchesVarchar(const LogicalType& left,
                                const LogicalType& right) {
  if (left.id() != right.id()) {
    // rule only applies to equal types
    return false;
  }
  return left.id() == LogicalTypeId::VARCHAR;
}

static bool EqualMatchesDecimal(const LogicalType& left,
                                const LogicalType& right) {
  if (left.id() != right.id()) {
    // rule only applies to equal types
    return false;
  }
  return left.id() == LogicalTypeId::DECIMAL;
}

static bool EqualMatchesList(const LogicalType& left,
                             const LogicalType& right) {
  if (left.id() != right.id()) {
    // rule only applies to equal types
    return false;
  }
  return left.id() == LogicalTypeId::LIST;
}

static bool EqualMatchesArray(const LogicalType& left,
                              const LogicalType& right) {
  if (left.id() != right.id()) {
    // rule only applies to equal types
    return false;
  }
  return left.id() == LogicalTypeId::ARRAY;
}

static bool EqualMatchesMap(const LogicalType& left, const LogicalType& right) {
  if (left.id() != right.id()) {
    // rule only applies to equal types
    return false;
  }
  return left.id() == LogicalTypeId::MAP;
}

static bool EqualMatchesStruct(const LogicalType& left,
                               const LogicalType& right) {
  if (left.id() != right.id()) {
    // rule only applies to equal types
    return false;
  }
  return StructType::IsStruct(left.id());
}

// STRUCT and TUPLE are structurally compatible - combine them positionally
static bool UnequalMatchesStruct(const LogicalType& left,
                                 const LogicalType& right) {
  if (left.id() == right.id()) {
    // rule only applies to unequal types
    return false;
  }
  return StructType::IsStruct(left.id()) && StructType::IsStruct(right.id());
}

static bool EqualMatchesUnion(const LogicalType& left,
                              const LogicalType& right) {
  if (left.id() != right.id()) {
    // rule only applies to equal types
    return false;
  }
  return left.id() == LogicalTypeId::UNION;
}

// ===========================================
// ================== UNEQUAL ================
// ===========================================

static bool CombineNullOrUnknown(LogicalTypeResolver&, const LogicalType& left,
                                 const LogicalType& right,
                                 LogicalType& result) {
  // NULL/unknown (parameter) types always take the other type
  if (left.id() == LogicalTypeId::SQLNULL ||
      right.id() == LogicalTypeId::SQLNULL) {
    result = LogicalType::NormalizeType(
      left.id() == LogicalTypeId::SQLNULL ? right : left);
  } else {
    result = LogicalType::NormalizeType(
      left.id() == LogicalTypeId::UNKNOWN ? right : left);
  }
  return true;
}

static bool CombineEnum(LogicalTypeResolver& logical_type_resolver,
                        const LogicalType& left, const LogicalType& right,
                        LogicalType& result) {
  // for enums, match the varchar rules
  if (left.id() == LogicalTypeId::ENUM) {
    return logical_type_resolver.Operation(LogicalType::VARCHAR, right, result);
  }
  return logical_type_resolver.Operation(left, LogicalType::VARCHAR, result);
}

static bool CombineVariant(LogicalTypeResolver&, const LogicalType& left,
                           const LogicalType& right, LogicalType& result) {
  result = right.id() == LogicalTypeId::VARIANT ? right : left;
  return true;
}

// for everything but enums - string literals also take the other type
static bool CombineStringLiteral(LogicalTypeResolver&, const LogicalType& left,
                                 const LogicalType& right,
                                 LogicalType& result) {
  result = TypeVisitor::NullsAsText(LogicalType::NormalizeType(
    left.id() == LogicalTypeId::STRING_LITERAL ? right : left));
  return true;
}

static bool UnequalMatchesVariant(const LogicalType& left,
                                  const LogicalType& right) {
  if (left.id() == right.id()) {
    // rule only applies to unequal types
    return false;
  }
  return left.id() == LogicalTypeId::VARIANT ||
         right.id() == LogicalTypeId::VARIANT;
}

static bool UnequalMatchesNullOrUnknown(const LogicalType& left,
                                        const LogicalType& right) {
  if (left.id() == right.id()) {
    // rule only applies to unequal types
    return false;
  }
  auto null_or_unknown = [](const LogicalType& type) {
    return type.id() == LogicalTypeId::SQLNULL ||
           type.id() == LogicalTypeId::UNKNOWN;
  };
  return null_or_unknown(left) || null_or_unknown(right);
}

static bool UnequalMatchesEnum(const LogicalType& left,
                               const LogicalType& right) {
  if (left.id() == right.id()) {
    // rule only applies to unequal types
    return false;
  }
  return left.id() == LogicalTypeId::ENUM || right.id() == LogicalTypeId::ENUM;
}

static bool UnequalMatchesStringLiteral(const LogicalType& left,
                                        const LogicalType& right) {
  if (left.id() == right.id()) {
    // rule only applies to unequal types
    return false;
  }
  return left.id() == LogicalTypeId::STRING_LITERAL ||
         right.id() == LogicalTypeId::STRING_LITERAL;
}

namespace {

bool UnequalMatchesBignumFloatOrDecimal(const LogicalType& left,
                                        const LogicalType& right) {
  const auto is_pair = [](const LogicalType& bignum, const LogicalType& other) {
    return bignum.id() == LogicalTypeId::BIGNUM &&
           (other.id() == LogicalTypeId::FLOAT ||
            other.id() == LogicalTypeId::DECIMAL);
  };
  return is_pair(left, right) || is_pair(right, left);
}

bool CombineBignumFloatOrDecimal(LogicalTypeResolver&, const LogicalType&,
                                 const LogicalType&, LogicalType& result) {
  result = LogicalType::DOUBLE;
  return true;
}

}  // namespace

// Rules are matched in order, so the first matching rule wins
const std::vector<CombineTypesRule>& DefaultCombineTypesRules() {
  static const std::vector<CombineTypesRule> rules = {
    {MatchesBase, CombineBases},
    {MatchesNamed, CombineNamedTypes},
    {UnequalMatchesVariant, CombineVariant},
    {UnequalMatchesNullOrUnknown, CombineNullOrUnknown},
    {UnequalMatchesEnum, CombineEnum},
    {UnequalMatchesStruct, CombineStructTypes},
    {UnequalMatchesStringLiteral, CombineStringLiteral},
    {UnequalMatchesBignumFloatOrDecimal, CombineBignumFloatOrDecimal},
    {EqualMatchesStringLiteral, CombineEqualStringLiteral},
    {EqualMatchesIntegerLiteral, CombineEqualIntegerLiteral},
    {EqualMatchesEnum, CombineEqualEnum},
    {EqualMatchesVarchar, CombineEqualVarchar},
    {EqualMatchesDecimal, CombineEqualDecimal},
    {EqualMatchesList, CombineEqualList},
    {EqualMatchesArray, CombineEqualArray},
    {EqualMatchesMap, CombineEqualMap},
    {EqualMatchesStruct, CombineStructTypes},
    {EqualMatchesUnion, CombineEqualUnion},
  };
  return rules;
}

}  // namespace duckdb
