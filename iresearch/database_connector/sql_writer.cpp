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
#include <iresearch/parser/statement/update_statement.hpp>
#include <iresearch/planner/expression/bound_comparison_expression.hpp>
#include <iresearch/planner/expression/bound_conjunction_expression.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression/bound_function_expression.hpp>
#include <iresearch/planner/expression/bound_operator_expression.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <memory>
#include <utility>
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
    return dialect.AppendConstant(out, value);
  }
  std::string constant;
  if (!dialect.AppendConstant(constant, value)) {
    return false;
  }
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
    std::string constant;
    if (!HasLiteral(value.type()) || !dialect.AppendConstant(constant, value)) {
      return false;
    }
    absl::StrAppend(&out, separator, constant);
    if (collated) {
      absl::StrAppend(&collated_list, separator);
      AppendCollated(dialect, collated_list, constant);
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

class ConflictWriter {
 public:
  ConflictWriter(const SqlDialect& dialect, std::string& out,
                 std::string_view table) noexcept
    : _dialect{dialect}, _out{out}, _table{table} {}

  bool Append(const duckdb::ParsedExpression& expression) {
    switch (expression.GetExpressionClass()) {
      case duckdb::ExpressionClass::CONSTANT:
        return Literal(
          expression.Cast<duckdb::ConstantExpression>().GetLiteral());
      case duckdb::ExpressionClass::COLUMN_REF:
        return Column(
          expression.Cast<duckdb::ColumnRefExpression>().ColumnNames());
      case duckdb::ExpressionClass::COMPARISON: {
        const auto& comparison =
          expression.Cast<duckdb::ComparisonExpression>();
        const auto type = comparison.GetExpressionType();
        const auto name = ComparisonOperator(type);
        return !name.empty() &&
               (!IsNullComparison(type) || _dialect.ComparesNulls()) &&
               Text("(") && Append(comparison.Left()) && Text(name) &&
               Append(comparison.Right()) && Text(")");
      }
      case duckdb::ExpressionClass::CONJUNCTION: {
        const auto& conjunction =
          expression.Cast<duckdb::ConjunctionExpression>();
        return Text("(") &&
               List(conjunction.GetChildren(),
                    conjunction.GetExpressionType() ==
                        duckdb::ExpressionType::CONJUNCTION_AND
                      ? " AND "
                      : " OR ") &&
               Text(")");
      }
      case duckdb::ExpressionClass::OPERATOR:
        return Operator(expression.Cast<duckdb::OperatorExpression>());
      case duckdb::ExpressionClass::FUNCTION:
        return Function(expression.Cast<duckdb::FunctionExpression>());
      case duckdb::ExpressionClass::CASE:
        return Case(expression.Cast<duckdb::CaseExpression>());
      case duckdb::ExpressionClass::DEFAULT:
        return Text("DEFAULT");
      default:
        return false;
    }
  }

 private:
  using Expressions =
    std::span<const std::unique_ptr<duckdb::ParsedExpression>>;

  bool Text(std::string_view text) {
    absl::StrAppend(&_out, text);
    return true;
  }

  bool Column(const std::vector<duckdb::Identifier>& names) {
    const bool excluded = names.size() == 2 && names.front() == "excluded";
    if (names.size() > 2 ||
        (names.size() == 2 && !excluded && names.front() != _table)) {
      return false;
    }
    _dialect.AppendName(_out, excluded ? "excluded" : _table);
    absl::StrAppend(&_out, ".");
    _dialect.AppendName(_out, names.back());
    return true;
  }

  bool Literal(const duckdb::Literal& literal) {
    switch (literal.kind) {
      case duckdb::LiteralKind::NULL_LITERAL:
      case duckdb::LiteralKind::BOOLEAN:
      case duckdb::LiteralKind::INTEGER:
      case duckdb::LiteralKind::NUMERIC:
        return Text(literal.ToString());
      case duckdb::LiteralKind::STRING:
        _dialect.AppendText(_out, literal.text);
        return true;
      default:
        return false;
    }
  }

  bool List(Expressions expressions, std::string_view separator) {
    std::string_view before;
    return absl::c_all_of(expressions, [&](const auto& expression) {
      return Text(std::exchange(before, separator)) && Append(*expression);
    });
  }

  bool Operator(const duckdb::OperatorExpression& expression) {
    const Expressions children{expression.GetChildren()};
    const auto around = [&](std::string_view before, std::string_view after) {
      return Text(before) && List(children, ", ") && Text(after);
    };
    const auto in_list = [&](std::string_view word) {
      return Text("(") && Append(*children.front()) && Text(word) &&
             List(children.subspan(1), ", ") && Text("))");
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

  bool Function(const duckdb::FunctionExpression& expression) {
    const auto& arguments = expression.GetArguments();
    const std::string_view name = expression.FunctionName();
    return expression.IsOperator() && arguments.size() == 2 &&
           (name == "+" || name == "-" || name == "*" || name == "||") &&
           Text("(") && Append(arguments[0].GetExpression()) && Text(" ") &&
           Text(name) && Text(" ") && Append(arguments[1].GetExpression()) &&
           Text(")");
  }

  bool Case(const duckdb::CaseExpression& expression) {
    const auto& operand = expression.Operand();
    return Text("CASE") && (!operand || (Text(" ") && Append(*operand))) &&
           absl::c_all_of(expression.CaseChecks(),
                          [&](const auto& check) {
                            return Text(" WHEN ") && Append(*check.when_expr) &&
                                   Text(" THEN ") && Append(*check.then_expr);
                          }) &&
           Text(" ELSE ") && Append(expression.Else()) && Text(" END");
  }

  const SqlDialect& _dialect;
  std::string& _out;
  const std::string_view _table;
};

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

bool AppendOnConflict(const SqlDialect& dialect, std::string& out,
                      std::string_view table,
                      const duckdb::OnConflictInfo& conflict) {
  ConflictWriter writer{dialect, out, table};
  absl::StrAppend(&out, " ON CONFLICT");
  if (!conflict.indexed_columns.empty()) {
    std::string_view separator = " (";
    for (const auto& column : conflict.indexed_columns) {
      absl::StrAppend(&out, std::exchange(separator, ", "));
      dialect.AppendName(out, column);
    }
    absl::StrAppend(&out, ")");
  }
  if (conflict.condition) {
    absl::StrAppend(&out, " WHERE ");
    if (!writer.Append(*conflict.condition)) {
      return false;
    }
  }
  if (conflict.action_type == duckdb::OnConflictAction::NOTHING) {
    absl::StrAppend(&out, " DO NOTHING");
    return true;
  }
  if (conflict.action_type != duckdb::OnConflictAction::UPDATE) {
    return false;
  }
  const auto& update = *conflict.set_info;
  std::string_view separator = " DO UPDATE SET ";
  for (size_t i = 0; i != update.columns.size(); ++i) {
    absl::StrAppend(&out, std::exchange(separator, ", "));
    dialect.AppendName(out, update.columns[i]);
    absl::StrAppend(&out, " = ");
    if (!writer.Append(*update.expressions[i])) {
      return false;
    }
  }
  if (update.condition) {
    absl::StrAppend(&out, " WHERE ");
    return writer.Append(*update.condition);
  }
  return true;
}

}  // namespace sdb::remote
