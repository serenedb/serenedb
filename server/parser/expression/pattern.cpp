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

}  // namespace duckdb
