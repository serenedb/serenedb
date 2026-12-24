////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/database_connector/sql_writer.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/escaping.h>
#include <absl/strings/str_cat.h>

#include <iresearch/common/enums/expression_type.hpp>
#include <iresearch/function/scalar/struct_utils.hpp>
#include <iresearch/parser/expression/case_expression.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/parser/expression/comparison_expression.hpp>
#include <iresearch/parser/expression/conjunction_expression.hpp>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/expression/function_expression.hpp>
#include <iresearch/parser/expression/operator_expression.hpp>
#include <iresearch/planner/expression/bound_comparison_expression.hpp>
#include <iresearch/planner/expression/bound_conjunction_expression.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression/bound_function_expression.hpp>
#include <iresearch/planner/expression/bound_operator_expression.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <memory>
#include <vector>

namespace sdb::remote {
namespace {

std::string_view ComparisonOperator(duckdb::ExpressionType type) noexcept {
  switch (type) {
    case duckdb::ExpressionType::COMPARE_EQUAL:
      return " = ";
    case duckdb::ExpressionType::COMPARE_NOTEQUAL:
      return " != ";
    case duckdb::ExpressionType::COMPARE_LESSTHAN:
      return " < ";
    case duckdb::ExpressionType::COMPARE_GREATERTHAN:
      return " > ";
    case duckdb::ExpressionType::COMPARE_LESSTHANOREQUALTO:
      return " <= ";
    case duckdb::ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      return " >= ";
    case duckdb::ExpressionType::COMPARE_DISTINCT_FROM:
      return " IS DISTINCT FROM ";
    case duckdb::ExpressionType::COMPARE_NOT_DISTINCT_FROM:
      return " IS NOT DISTINCT FROM ";
    default:
      return {};
  }
}

bool IsNullComparison(duckdb::ExpressionType type) noexcept {
  return type == duckdb::ExpressionType::COMPARE_DISTINCT_FROM ||
         type == duckdb::ExpressionType::COMPARE_NOT_DISTINCT_FROM;
}

bool HasLiteral(const duckdb::LogicalType& type) noexcept {
  switch (type.id()) {
    case duckdb::LogicalTypeId::STRUCT:
    case duckdb::LogicalTypeId::LIST:
    case duckdb::LogicalTypeId::ARRAY:
    case duckdb::LogicalTypeId::MAP:
    case duckdb::LogicalTypeId::UNION:
    case duckdb::LogicalTypeId::VARIANT:
    case duckdb::LogicalTypeId::GEOMETRY:
    case duckdb::LogicalTypeId::ENUM:
      return false;
    default:
      return true;
  }
}

std::string SubjectOf(const SqlDialect& dialect, std::string_view column,
                      const duckdb::Expression& expression) {
  switch (expression.GetExpressionClass()) {
    case duckdb::ExpressionClass::BOUND_REF:
    case duckdb::ExpressionClass::BOUND_COLUMN_REF:
      return std::string{column};
    case duckdb::ExpressionClass::BOUND_FUNCTION: {
      const auto& function =
        expression.Cast<duckdb::BoundFunctionExpression>();
      duckdb::idx_t field = 0;
      if (!duckdb::TryGetStructExtractChildIndex(function, field) ||
          function.GetChildren().empty()) {
        return {};
      }
      const auto& parent = *function.GetChildren().front();
      const auto& type = parent.GetReturnType();
      if (type.id() != duckdb::LogicalTypeId::STRUCT ||
          duckdb::StructType::IsUnnamed(type)) {
        return {};
      }
      const auto subject = SubjectOf(dialect, column, parent);
      std::string out;
      if (!subject.empty()) {
        dialect.AppendField(out, subject,
                            duckdb::StructType::GetChildName(type, field));
      }
      return out;
    }
    default:
      return {};
  }
}

void AppendCollated(const SqlDialect& dialect, std::string& out,
                    std::string_view constant) {
  absl::StrAppend(&out, constant, " COLLATE ");
  dialect.AppendName(out, dialect.TextCollation());
}

bool AppendComparison(const SqlDialect& dialect, std::string& out,
                      std::string_view subject, duckdb::ExpressionType type,
                      const duckdb::Value& value) {
  const auto comparison = ComparisonOperator(type);
  if (comparison.empty() ||
      (IsNullComparison(type) && !dialect.ComparesNulls())) {
    return false;
  }
  if (value.type().id() != duckdb::LogicalTypeId::VARCHAR ||
      dialect.TextCollation().empty()) {
    absl::StrAppend(&out, subject, comparison);
    dialect.AppendConstant(out, value);
    return true;
  }
  std::string constant;
  dialect.AppendConstant(constant, value);
  const bool equal = type == duckdb::ExpressionType::COMPARE_EQUAL;
  if (equal) {
    absl::StrAppend(&out, "(", subject, comparison, constant, " AND ");
  }
  absl::StrAppend(&out, subject, comparison);
  AppendCollated(dialect, out, constant);
  absl::StrAppend(&out, equal ? ")" : "");
  return true;
}

bool AppendIn(const SqlDialect& dialect, std::string& out,
              std::string_view subject,
              std::span<const std::unique_ptr<duckdb::Expression>> values) {
  const bool collated =
    !dialect.TextCollation().empty() &&
    values.front()->GetReturnType().id() == duckdb::LogicalTypeId::VARCHAR;
  std::string collated_list;
  absl::StrAppend(&out, collated ? "(" : "", subject, " IN (");
  std::string_view separator;
  for (const auto& entry : values) {
    if (entry->GetExpressionClass() !=
        duckdb::ExpressionClass::BOUND_CONSTANT) {
      return false;
    }
    const auto& value =
      entry->Cast<duckdb::BoundConstantExpression>().GetValue();
    if (!HasLiteral(value.type())) {
      return false;
    }
    absl::StrAppend(&out, separator);
    if (collated) {
      std::string constant;
      dialect.AppendConstant(constant, value);
      absl::StrAppend(&out, constant);
      absl::StrAppend(&collated_list, separator);
      AppendCollated(dialect, collated_list, constant);
    } else {
      dialect.AppendConstant(out, value);
    }
    separator = ", ";
  }
  absl::StrAppend(&out, ")");
  if (collated) {
    absl::StrAppend(&out, " AND ", subject, " IN (", collated_list, "))");
  }
  return true;
}

bool AppendAll(const SqlDialect& dialect, std::string& out,
               std::string_view column,
               const duckdb::BoundConjunctionExpression& filter) {
  const bool every =
    filter.GetExpressionType() == duckdb::ExpressionType::CONJUNCTION_AND;
  const auto begin = out.size();
  for (const auto& child : filter.GetChildren()) {
    const auto mark = out.size();
    absl::StrAppend(&out, mark == begin ? "(" : every ? " AND " : " OR ");
    if (!AppendFilter(dialect, out, column, *child)) {
      out.resize(mark);
      if (!every || !duckdb::ExpressionFilter::IsRootOptionalExpression(
                      *child)) {
        return false;
      }
    }
  }
  if (out.size() == begin) {
    return false;
  }
  absl::StrAppend(&out, ")");
  return true;
}

bool AppendList(
  const SqlDialect& dialect, std::string& out,
  std::span<const std::unique_ptr<duckdb::ParsedExpression>> expressions,
  std::string_view separator) {
  std::string_view before;
  for (const auto& expression : expressions) {
    absl::StrAppend(&out, before);
    if (!AppendExpression(dialect, out, *expression)) {
      return false;
    }
    before = separator;
  }
  return true;
}

bool AppendOperator(const SqlDialect& dialect, std::string& out,
                    const duckdb::OperatorExpression& expression) {
  const std::span children{expression.GetChildren()};
  const auto in_list = [&](std::string_view word) {
    absl::StrAppend(&out, "(");
    if (!AppendExpression(dialect, out, *children.front())) {
      return false;
    }
    absl::StrAppend(&out, word);
    if (!AppendList(dialect, out, children.subspan(1), ", ")) {
      return false;
    }
    absl::StrAppend(&out, "))");
    return true;
  };
  const auto around = [&](std::string_view before, std::string_view after) {
    absl::StrAppend(&out, before);
    if (!AppendList(dialect, out, children, ", ")) {
      return false;
    }
    absl::StrAppend(&out, after);
    return true;
  };
  switch (expression.GetExpressionType()) {
    case duckdb::ExpressionType::OPERATOR_NOT:
      return around("(NOT ", ")");
    case duckdb::ExpressionType::OPERATOR_IS_NULL:
      return around("(", " IS NULL)");
    case duckdb::ExpressionType::OPERATOR_IS_NOT_NULL:
      return around("(", " IS NOT NULL)");
    case duckdb::ExpressionType::OPERATOR_COALESCE:
      return around("COALESCE(", ")");
    case duckdb::ExpressionType::COMPARE_IN:
      return in_list(" IN (");
    case duckdb::ExpressionType::COMPARE_NOT_IN:
      return in_list(" NOT IN (");
    default:
      return false;
  }
}

bool AppendFunction(const SqlDialect& dialect, std::string& out,
                    const duckdb::FunctionExpression& expression) {
  const auto& arguments = expression.GetArguments();
  const std::string_view name = expression.FunctionName();
  if (!expression.IsOperator() || arguments.size() != 2 ||
      (name != "+" && name != "-" && name != "*" && name != "||")) {
    return false;
  }
  absl::StrAppend(&out, "(");
  if (!AppendExpression(dialect, out, arguments[0].GetExpression())) {
    return false;
  }
  absl::StrAppend(&out, " ", name, " ");
  if (!AppendExpression(dialect, out, arguments[1].GetExpression())) {
    return false;
  }
  absl::StrAppend(&out, ")");
  return true;
}

bool AppendCase(const SqlDialect& dialect, std::string& out,
                const duckdb::CaseExpression& expression) {
  absl::StrAppend(&out, "CASE");
  if (const auto& operand = expression.Operand()) {
    absl::StrAppend(&out, " ");
    if (!AppendExpression(dialect, out, *operand)) {
      return false;
    }
  }
  for (const auto& check : expression.CaseChecks()) {
    absl::StrAppend(&out, " WHEN ");
    if (!AppendExpression(dialect, out, *check.when_expr)) {
      return false;
    }
    absl::StrAppend(&out, " THEN ");
    if (!AppendExpression(dialect, out, *check.then_expr)) {
      return false;
    }
  }
  absl::StrAppend(&out, " ELSE ");
  if (!AppendExpression(dialect, out, expression.Else())) {
    return false;
  }
  absl::StrAppend(&out, " END");
  return true;
}

bool AppendLiteral(const SqlDialect& dialect, std::string& out,
                   const duckdb::Literal& literal) {
  switch (literal.kind) {
    case duckdb::LiteralKind::NULL_LITERAL:
    case duckdb::LiteralKind::BOOLEAN:
    case duckdb::LiteralKind::INTEGER:
    case duckdb::LiteralKind::NUMERIC:
      absl::StrAppend(&out, literal.ToString());
      return true;
    case duckdb::LiteralKind::STRING:
      dialect.AppendText(out, literal.text);
      return true;
    default:
      return false;
  }
}

}  // namespace

void AppendQuoted(std::string& out, std::string_view text, char quote,
                  Escape escape) {
  out.reserve(out.size() + text.size() + 2);
  out.push_back(quote);
  for (const char c : text) {
    if (c == quote) {
      out.push_back(escape == Escape::Double ? quote : '\\');
    } else if (c == '\\' && escape == Escape::Backslash) {
      out.push_back('\\');
    }
    out.push_back(c);
  }
  out.push_back(quote);
}

void AppendHex(std::string& out, std::string_view bytes) {
  absl::StrAppend(&out, absl::BytesToHexString(bytes));
}

void AppendPath(const SqlDialect& dialect, std::string& out,
                std::span<const std::string> path) {
  std::string_view separator;
  for (const auto& name : path) {
    absl::StrAppend(&out, separator);
    dialect.AppendName(out, name);
    separator = ".";
  }
}

bool AppendFilter(const SqlDialect& dialect, std::string& out,
                  std::string_view column, const duckdb::Expression& filter) {
  if (duckdb::BoundComparisonExpression::IsComparison(filter)) {
    const auto& comparison = filter.Cast<duckdb::BoundFunctionExpression>();
    const auto& left = duckdb::BoundComparisonExpression::Left(comparison);
    const auto& right = duckdb::BoundComparisonExpression::Right(comparison);
    const bool flipped =
      left.GetExpressionClass() == duckdb::ExpressionClass::BOUND_CONSTANT;
    const auto& constant = flipped ? left : right;
    if (constant.GetExpressionClass() !=
        duckdb::ExpressionClass::BOUND_CONSTANT) {
      return false;
    }
    const auto subject = SubjectOf(dialect, column, flipped ? right : left);
    const auto& value =
      constant.Cast<duckdb::BoundConstantExpression>().GetValue();
    const auto type = comparison.GetExpressionType();
    return !subject.empty() && HasLiteral(value.type()) &&
           AppendComparison(
             dialect, out, subject,
             flipped ? duckdb::FlipComparisonExpression(type) : type, value);
  }
  if (const auto child =
        duckdb::ExpressionFilter::GetOptionalFilterChild(filter)) {
    return AppendFilter(dialect, out, column, *child);
  }
  switch (filter.GetExpressionClass()) {
    case duckdb::ExpressionClass::BOUND_CONJUNCTION:
      return AppendAll(dialect, out, column,
                       filter.Cast<duckdb::BoundConjunctionExpression>());
    case duckdb::ExpressionClass::BOUND_OPERATOR: {
      const std::span children{
        filter.Cast<duckdb::BoundOperatorExpression>().GetChildren()};
      if (children.empty()) {
        return false;
      }
      const auto subject = SubjectOf(dialect, column, *children.front());
      if (subject.empty()) {
        return false;
      }
      switch (filter.GetExpressionType()) {
        case duckdb::ExpressionType::OPERATOR_IS_NULL:
          absl::StrAppend(&out, subject, " IS NULL");
          return true;
        case duckdb::ExpressionType::OPERATOR_IS_NOT_NULL:
          absl::StrAppend(&out, subject, " IS NOT NULL");
          return true;
        case duckdb::ExpressionType::COMPARE_IN:
          return children.size() > 1 &&
                 AppendIn(dialect, out, subject, children.subspan(1));
        default:
          return false;
      }
    }
    default:
      return false;
  }
}

bool AppendExpression(const SqlDialect& dialect, std::string& out,
                      const duckdb::ParsedExpression& expression) {
  switch (expression.GetExpressionClass()) {
    case duckdb::ExpressionClass::CONSTANT:
      return AppendLiteral(
        dialect, out,
        expression.Cast<duckdb::ConstantExpression>().GetLiteral());
    case duckdb::ExpressionClass::COLUMN_REF: {
      const auto& names =
        expression.Cast<duckdb::ColumnRefExpression>().ColumnNames();
      if (names.size() != 2) {
        return false;
      }
      dialect.AppendName(out, names[0]);
      absl::StrAppend(&out, ".");
      dialect.AppendName(out, names[1]);
      return true;
    }
    case duckdb::ExpressionClass::COMPARISON: {
      const auto& comparison = expression.Cast<duckdb::ComparisonExpression>();
      const auto type = comparison.GetExpressionType();
      const auto name = ComparisonOperator(type);
      if (name.empty() || (IsNullComparison(type) && !dialect.ComparesNulls())) {
        return false;
      }
      absl::StrAppend(&out, "(");
      if (!AppendExpression(dialect, out, comparison.Left())) {
        return false;
      }
      absl::StrAppend(&out, name);
      if (!AppendExpression(dialect, out, comparison.Right())) {
        return false;
      }
      absl::StrAppend(&out, ")");
      return true;
    }
    case duckdb::ExpressionClass::CONJUNCTION: {
      const auto& conjunction =
        expression.Cast<duckdb::ConjunctionExpression>();
      absl::StrAppend(&out, "(");
      if (!AppendList(dialect, out, conjunction.GetChildren(),
                      conjunction.GetExpressionType() ==
                          duckdb::ExpressionType::CONJUNCTION_AND
                        ? " AND "
                        : " OR ")) {
        return false;
      }
      absl::StrAppend(&out, ")");
      return true;
    }
    case duckdb::ExpressionClass::OPERATOR:
      return AppendOperator(dialect, out,
                            expression.Cast<duckdb::OperatorExpression>());
    case duckdb::ExpressionClass::FUNCTION:
      return AppendFunction(dialect, out,
                            expression.Cast<duckdb::FunctionExpression>());
    case duckdb::ExpressionClass::CASE:
      return AppendCase(dialect, out,
                        expression.Cast<duckdb::CaseExpression>());
    case duckdb::ExpressionClass::DEFAULT:
      absl::StrAppend(&out, "DEFAULT");
      return true;
    default:
      return false;
  }
}

}  // namespace sdb::remote
