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

#include "server/parser/expression/pattern.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/utils/system/stack_depth.hpp"

namespace duckdb {
namespace {

std::string Grouped(const ParsedExpression& part) {
  return absl::StrCat("(", part.ToString(), ")");
}

std::string FactorToString(const ParsedExpression& part) {
  switch (part.GetExpressionType()) {
    case ExpressionType::ALTERNATION:
      return Grouped(part);
    case ExpressionType::CONCATENATION:
      return downCast<ConcatenationExpression>(part).children.empty()
               ? part.ToString()
               : Grouped(part);
    default:
      return part.ToString();
  }
}

}  // namespace

std::unique_ptr<ParsedExpression> PatternExpression::Deserialize(
  Deserializer& deserializer) {
  auto type = deserializer.Get<ExpressionType>();
  switch (type) {
    case ExpressionType::CONCATENATION:
      return ConcatenationExpression::Deserialize(deserializer);
    case ExpressionType::QUANTIFIER:
      return QuantifiedExpression::Deserialize(deserializer);
    case ExpressionType::ALTERNATION:
      return AlternationExpression::Deserialize(deserializer);
    case ExpressionType::ANCHOR:
      return AnchorExpression::Deserialize(deserializer);
    default:
      deserializer.ThrowInvalid(absl::StrCat(
        "Unsupported pattern expression type ", ExpressionTypeToString(type)));
  }
}

//===--------------------------------------------------------------------===//
// Concatenation
//===--------------------------------------------------------------------===//
std::string ConcatenationExpression::ToString() const {
  StackDepth::Check();
  return children.empty()
           ? "()"
           : absl::StrJoin(children, " ",
                           [](std::string* out,
                              const std::unique_ptr<ParsedExpression>& child) {
                             out->append(FactorToString(*child));
                           });
}

bool ConcatenationExpression::Equals(const ParsedExpression& other_p) const {
  if (!ParsedExpression::Equals(other_p)) {
    return false;
  }
  auto& other = downCast<ConcatenationExpression>(other_p);
  return ParsedExpression::ListEquals(children, other.children);
}

std::unique_ptr<ParsedExpression> ConcatenationExpression::Copy() const {
  std::vector<std::unique_ptr<ParsedExpression>> new_children;
  new_children.reserve(children.size());
  for (auto& child : children) {
    new_children.push_back(child->Copy());
  }
  auto copy =
    std::make_unique<ConcatenationExpression>(std::move(new_children));
  copy->CopyBase(*this);
  return std::move(copy);
}

void ConcatenationExpression::Serialize(Serializer& serializer) const {
  ParsedExpression::Serialize(serializer);
  serializer
    .WritePropertyWithDefault<std::vector<std::unique_ptr<ParsedExpression>>>(
      200, "children", children);
}

std::unique_ptr<ParsedExpression> ConcatenationExpression::Deserialize(
  Deserializer& deserializer) {
  auto children =
    deserializer
      .ReadRequiredProperty<std::vector<std::unique_ptr<ParsedExpression>>>(
        200, "children");
  return std::make_unique<ConcatenationExpression>(std::move(children));
}

//===--------------------------------------------------------------------===//
// Quantifier
//===--------------------------------------------------------------------===//
QuantifiedExpression::QuantifiedExpression(
  std::unique_ptr<ParsedExpression> child_p, optional_idx min_count_p,
  optional_idx max_count_p, bool excluded_p, bool reluctant_p)
  : PatternExpression(ExpressionType::QUANTIFIER),
    excluded(excluded_p),
    reluctant(reluctant_p),
    child(std::move(child_p)),
    min_count(min_count_p),
    max_count(max_count_p) {
  if (min_count.IsValid() && max_count.IsValid() &&
      min_count.GetIndex() > max_count.GetIndex()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("Min count cannot be larger than max count"));
  }
}

std::string QuantifiedExpression::QuantifierString(optional_idx min_count,
                                                   optional_idx max_count,
                                                   bool reluctant) {
  const char* suffix = reluctant ? "?" : "";
  if (!min_count.IsValid() && !max_count.IsValid()) {
    // nothing to be reluctant about: the part matches exactly once either way
    return "";
  }
  if (min_count == max_count) {
    return min_count.GetIndex() == 1 && !reluctant
             ? std::string()
             : absl::StrCat("{", min_count.GetIndex(), "}", suffix);
  }
  if (min_count.IsValid() && min_count.GetIndex() == 0 &&
      !max_count.IsValid()) {
    return absl::StrCat("*", suffix);
  }
  if (min_count.IsValid() && min_count.GetIndex() == 1 &&
      !max_count.IsValid()) {
    return absl::StrCat("+", suffix);
  }
  if (min_count.IsValid() && min_count.GetIndex() == 0 && max_count.IsValid() &&
      max_count.GetIndex() == 1) {
    return absl::StrCat("?", suffix);
  }
  return absl::StrCat(
    "{", min_count.IsValid() ? absl::StrCat(min_count.GetIndex()) : "", ",",
    max_count.IsValid() ? absl::StrCat(max_count.GetIndex()) : "", "}", suffix);
}

std::string QuantifiedExpression::ToString() const {
  StackDepth::Check();
  const bool is_factor =
    child->GetExpressionType() == ExpressionType::QUANTIFIER &&
    !downCast<QuantifiedExpression>(*child).excluded;
  return absl::StrCat(excluded ? absl::StrCat("{- ", child->ToString(), " -}")
                      : is_factor ? Grouped(*child)
                                  : FactorToString(*child),
                      QuantifierString(min_count, max_count, reluctant));
}

bool QuantifiedExpression::Equals(const ParsedExpression& other_p) const {
  if (!ParsedExpression::Equals(other_p)) {
    return false;
  }
  auto& other = downCast<QuantifiedExpression>(other_p);
  if (min_count != other.min_count || max_count != other.max_count ||
      excluded != other.excluded || reluctant != other.reluctant) {
    return false;
  }
  return ParsedExpression::Equals(child, other.child);
}

std::unique_ptr<ParsedExpression> QuantifiedExpression::Copy() const {
  auto copy = std::make_unique<QuantifiedExpression>(
    child->Copy(), min_count, max_count, excluded, reluctant);
  copy->CopyBase(*this);
  return std::move(copy);
}

void QuantifiedExpression::Serialize(Serializer& serializer) const {
  ParsedExpression::Serialize(serializer);
  serializer.WritePropertyWithDefault<std::unique_ptr<ParsedExpression>>(
    200, "child", child);
  serializer.WritePropertyWithDefault<optional_idx>(201, "min_count", min_count,
                                                    optional_idx());
  serializer.WritePropertyWithDefault<optional_idx>(202, "max_count", max_count,
                                                    optional_idx());
  serializer.WritePropertyWithDefault<bool>(203, "excluded", excluded, false);
  serializer.WritePropertyWithDefault<bool>(204, "reluctant", reluctant, false);
}

std::unique_ptr<ParsedExpression> QuantifiedExpression::Deserialize(
  Deserializer& deserializer) {
  auto child =
    deserializer.ReadRequiredProperty<std::unique_ptr<ParsedExpression>>(
      200, "child");
  auto min_count = deserializer.ReadPropertyWithExplicitDefault<optional_idx>(
    201, "min_count", optional_idx());
  auto max_count = deserializer.ReadPropertyWithExplicitDefault<optional_idx>(
    202, "max_count", optional_idx());
  auto excluded =
    deserializer.ReadPropertyWithExplicitDefault<bool>(203, "excluded", false);
  auto reluctant =
    deserializer.ReadPropertyWithExplicitDefault<bool>(204, "reluctant", false);
  return std::make_unique<QuantifiedExpression>(std::move(child), min_count,
                                                max_count, excluded, reluctant);
}

//===--------------------------------------------------------------------===//
// Alternation
//===--------------------------------------------------------------------===//
std::string AlternationExpression::ToString() const {
  StackDepth::Check();
  const bool is_group =
    child_right->GetExpressionType() == ExpressionType::ALTERNATION;
  return absl::StrCat(
    child_left->ToString(), " | ",
    is_group ? Grouped(*child_right) : child_right->ToString());
}

bool AlternationExpression::Equals(const ParsedExpression& other_p) const {
  if (!ParsedExpression::Equals(other_p)) {
    return false;
  }
  auto& other = downCast<AlternationExpression>(other_p);
  return ParsedExpression::Equals(child_left, other.child_left) &&
         ParsedExpression::Equals(child_right, other.child_right);
}

std::unique_ptr<ParsedExpression> AlternationExpression::Copy() const {
  auto copy = std::make_unique<AlternationExpression>(child_left->Copy(),
                                                      child_right->Copy());
  copy->CopyBase(*this);
  return std::move(copy);
}

void AlternationExpression::Serialize(Serializer& serializer) const {
  ParsedExpression::Serialize(serializer);
  serializer.WritePropertyWithDefault<std::unique_ptr<ParsedExpression>>(
    200, "child_left", child_left);
  serializer.WritePropertyWithDefault<std::unique_ptr<ParsedExpression>>(
    201, "child_right", child_right);
}

std::unique_ptr<ParsedExpression> AlternationExpression::Deserialize(
  Deserializer& deserializer) {
  auto child_left =
    deserializer.ReadRequiredProperty<std::unique_ptr<ParsedExpression>>(
      200, "child_left");
  auto child_right =
    deserializer.ReadRequiredProperty<std::unique_ptr<ParsedExpression>>(
      201, "child_right");
  return std::make_unique<AlternationExpression>(std::move(child_left),
                                                 std::move(child_right));
}

//===--------------------------------------------------------------------===//
// Anchor
//===--------------------------------------------------------------------===//

bool AnchorExpression::Equals(const ParsedExpression& other_p) const {
  if (!ParsedExpression::Equals(other_p)) {
    return false;
  }
  return at_end == downCast<AnchorExpression>(other_p).at_end;
}

std::unique_ptr<ParsedExpression> AnchorExpression::Copy() const {
  auto copy = std::make_unique<AnchorExpression>(at_end);
  copy->CopyBase(*this);
  return std::move(copy);
}

void AnchorExpression::Serialize(Serializer& serializer) const {
  ParsedExpression::Serialize(serializer);
  serializer.WritePropertyWithDefault<bool>(200, "at_end", at_end, false);
}

std::unique_ptr<ParsedExpression> AnchorExpression::Deserialize(
  Deserializer& deserializer) {
  auto at_end =
    deserializer.ReadPropertyWithExplicitDefault<bool>(200, "at_end", false);
  return std::make_unique<AnchorExpression>(at_end);
}

}  // namespace duckdb
