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

#pragma once

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <vector>

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/parser/parsed_expression.hpp"

namespace duckdb {

//! Represents a built-in operator expression
class OperatorExpression : public ParsedExpression {
 public:
  static constexpr const ExpressionClass TYPE = ExpressionClass::OPERATOR;

 public:
  explicit OperatorExpression(ExpressionType type)
    : ParsedExpression(type, ExpressionClass::OPERATOR) {}
  OperatorExpression(ExpressionType type,
                     std::unique_ptr<ParsedExpression> left,
                     std::unique_ptr<ParsedExpression> right = nullptr);
  OperatorExpression(ExpressionType type,
                     std::vector<std::unique_ptr<ParsedExpression>> children)
    : ParsedExpression(type, ExpressionClass::OPERATOR),
      children(std::move(children)) {}

  //! The placeholder for an omitted slice bound (arr[:n], arr[n:]): an empty
  //! list constructor
  static std::unique_ptr<ParsedExpression> EmptySliceBound();
  //! Whether the rendered slice bound is the placeholder (parsed: list_value(),
  //! bound and folded: [])
  static bool IsEmptySliceBound(std::string_view rendered_bound) {
    return rendered_bound == "list_value()" || rendered_bound == "[]";
  }

 public:
  const std::vector<std::unique_ptr<ParsedExpression>>& GetChildren() const {
    return children;
  }
  std::vector<std::unique_ptr<ParsedExpression>>& GetChildrenMutable() {
    return children;
  }
  std::string ToString() const override;

  bool Equals(const ParsedExpression& other) const override;
  absl::HashState HashTo(absl::HashState state) const override;

  std::unique_ptr<ParsedExpression> Copy() const override;

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<ParsedExpression> Deserialize(
    Deserializer& deserializer);

 private:
  void VerifyChildCount(const Deserializer& deserializer) const;

 public:
  template<typename T>
  static std::string ToString(const T& entry) {
    auto& children = entry.GetChildren();
    const auto op = ExpressionTypeToOperator(entry.GetExpressionType());
    if (!op.empty()) {
      // use the operator string to represent the operator
      D_ASSERT(children.size() == 2);
      return absl::StrCat(children[0]->ToString(), " ", op, " ",
                          children[1]->ToString());
    }
    switch (entry.GetExpressionType()) {
      case ExpressionType::COMPARE_IN:
      case ExpressionType::COMPARE_NOT_IN:
        return absl::StrCat(
          "(", children[0]->ToString(),
          entry.GetExpressionType() == ExpressionType::COMPARE_IN ? " IN ("
                                                                  : " NOT IN (",
          absl::StrJoin(children.begin() + 1, children.end(), ", ",
                        ToStringFormatter()),
          "))");
      case ExpressionType::ARROW:
        return absl::StrCat("(", children[0]->ToString(), " -> ",
                            children[1]->ToString(), ")");
      case ExpressionType::OPERATOR_UNPACK:
        return absl::StrCat("UNPACK(", children[0]->ToString(), ")");
      case ExpressionType::OPERATOR_TRY:
        return absl::StrCat("TRY(", children[0]->ToString(), ")");
      case ExpressionType::OPERATOR_NOT:
        return absl::StrCat(
          "(", ExpressionTypeToString(entry.GetExpressionType()), " ",
          absl::StrJoin(children, ", ", ToStringFormatter()), ")");
      case ExpressionType::GROUPING_FUNCTION:
      case ExpressionType::OPERATOR_COALESCE:
        return absl::StrCat(
          ExpressionTypeToString(entry.GetExpressionType()), "(",
          absl::StrJoin(children, ", ", ToStringFormatter()), ")");
      case ExpressionType::OPERATOR_IS_NULL:
        return absl::StrCat("(", children[0]->ToString(), " IS NULL)");
      case ExpressionType::OPERATOR_IS_NOT_NULL:
        return absl::StrCat("(", children[0]->ToString(), " IS NOT NULL)");
      case ExpressionType::ARRAY_EXTRACT:
        return absl::StrCat(SubscriptedToString(*children[0]), "[",
                            children[1]->ToString(), "]");
      case ExpressionType::ARRAY_SLICE: {
        const bool has_step = children.size() == 4;
        const auto begin = children[1]->ToString();
        std::string_view begin_text = begin;
        if (IsEmptySliceBound(begin)) {
          begin_text = "";
        }
        const auto end = children[2]->ToString();
        std::string_view end_text = end;
        if (IsEmptySliceBound(end)) {
          end_text = has_step ? "-" : "";
        }
        return absl::StrCat(SubscriptedToString(*children[0]), "[", begin_text,
                            ":", end_text, has_step ? ":" : "",
                            has_step ? children[3]->ToString() : "", "]");
      }
      case ExpressionType::ARRAY_CONSTRUCTOR:
        return absl::StrCat(
          "(ARRAY[", absl::StrJoin(children, ", ", ToStringFormatter()), "])");
      default:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Unrecognized operator type"));
    }
  }

 private:
  static std::string SubscriptedToString(const BaseExpression& value) {
    const auto text = value.ToString();
    const bool is_open =
      value.GetExpressionClass() == ExpressionClass::COLLATE ||
      text.starts_with('-');
    return is_open ? absl::StrCat("(", text, ")") : text;
  }

  std::vector<std::unique_ptr<ParsedExpression>> children;
};

}  // namespace duckdb
