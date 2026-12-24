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

#include "iresearch/postgres/postgres_dialect.hpp"

#include <absl/strings/str_cat.h>

#include <cmath>
#include <iresearch/database_connector/sql_writer.hpp>
#include <iresearch/pg/types/tid.hpp>
#include <iresearch/planner/expression/bound_comparison_expression.hpp>
#include <iresearch/planner/expression/bound_conjunction_expression.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression/bound_function_expression.hpp>
#include <iresearch/planner/expression/bound_operator_expression.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/postgres/postgres_types.hpp>
#include <optional>
#include <span>

namespace sdb::remote {
namespace {

constexpr int64_t kMaxRowId = (int64_t{1} << 48) - 1;

void AppendRowId(std::string& out, int64_t row_id) {
  char text[irs::pg::kTidBufferSize];
  absl::StrAppend(&out, "'",
                  std::string_view{text, irs::pg::WriteTid(row_id, text)},
                  "'::tid");
}

std::optional<int64_t> RowIdOf(const duckdb::Expression& expression) {
  if (expression.GetExpressionClass() !=
      duckdb::ExpressionClass::BOUND_CONSTANT) {
    return std::nullopt;
  }
  const auto& value =
    expression.Cast<duckdb::BoundConstantExpression>().GetValue();
  if (value.IsNull() || !value.type().IsIntegral()) {
    return std::nullopt;
  }
  if (value.type().InternalType() == duckdb::PhysicalType::INT64) {
    return value.GetValueUnsafe<int64_t>();
  }
  const auto row_id = value.DefaultTryCastAs(duckdb::LogicalType::BIGINT);
  return row_id ? std::optional{row_id->GetValue<int64_t>()} : std::nullopt;
}

bool AppendRowIdComparison(std::string& out, duckdb::ExpressionType type,
                           int64_t row_id) {
  using enum duckdb::ExpressionType;
  const auto comparison = [&] -> std::string_view {
    switch (type) {
      case COMPARE_EQUAL:
        return " = ";
      case COMPARE_NOTEQUAL:
        return " <> ";
      case COMPARE_LESSTHAN:
        return " < ";
      case COMPARE_LESSTHANOREQUALTO:
        return " <= ";
      case COMPARE_GREATERTHAN:
        return " > ";
      case COMPARE_GREATERTHANOREQUALTO:
        return " >= ";
      default:
        return {};
    }
  }();
  if (comparison.empty()) {
    return false;
  }
  if (row_id >= 0 && row_id <= kMaxRowId) {
    absl::StrAppend(&out, "ctid", comparison);
    AppendRowId(out, row_id);
    return true;
  }
  const bool less = type == COMPARE_LESSTHAN ||
                    type == COMPARE_LESSTHANOREQUALTO;
  const bool every = type == COMPARE_NOTEQUAL ||
                     (type != COMPARE_EQUAL && less == (row_id > 0));
  absl::StrAppend(&out, every ? "true" : "false");
  return true;
}

}  // namespace

void PostgresDialect::AppendName(std::string& out,
                                 std::string_view name) const {
  AppendQuoted(out, name, '"', Escape::Double);
}

void PostgresDialect::AppendText(std::string& out,
                                 std::string_view text) const {
  AppendQuoted(out, text, '\'', Escape::Double);
}

bool PostgresDialect::AppendConstant(std::string& out,
                                     const duckdb::Value& value) const {
  if (value.IsNull()) {
    absl::StrAppend(&out, "NULL");
    return true;
  }
  switch (value.type().id()) {
    case duckdb::LogicalTypeId::DOUBLE:
      if (const auto number = duckdb::DoubleValue::Get(value);
          !std::isfinite(number) || (number == 0 && std::signbit(number))) {
        absl::StrAppend(&out,
                        std::isnan(number)  ? "'nan'"
                        : number == 0       ? "'-0'"
                        : number < 0        ? "'-inf'"
                                            : "'inf'",
                        "::DOUBLE PRECISION");
        return true;
      }
      break;
    case duckdb::LogicalTypeId::FLOAT:
      absl::StrAppend(&out, "'", value.ToString(), "'::REAL");
      return true;
    case duckdb::LogicalTypeId::BLOB:
      absl::StrAppend(&out, "'\\x");
      AppendHex(out, duckdb::StringValue::Get(value));
      absl::StrAppend(&out, "'::BYTEA");
      return true;
    case duckdb::LogicalTypeId::VARCHAR:
      AppendText(out, duckdb::StringValue::Get(value));
      return true;
    default:
      break;
  }
  if (value.type().IsNumeric() ||
      value.type().id() == duckdb::LogicalTypeId::BOOLEAN) {
    absl::StrAppend(&out, value.ToSQLString());
  } else {
    AppendText(out, duckdb::StringValue::Get(
                      value.DefaultCastAs(duckdb::LogicalType::VARCHAR)));
  }
  return true;
}

void PostgresDialect::AppendField(std::string& out, std::string_view parent,
                                  std::string_view name) const {
  absl::StrAppend(&out, "(", parent, ").");
  AppendName(out, name);
}

void PostgresDialect::AppendType(std::string& out,
                                 const duckdb::LogicalType& type) const {
  absl::StrAppend(&out, PostgresTypeName(type));
}

bool PostgresDialect::AppendOrder(std::string& out, std::string_view column,
                                  const duckdb::LogicalType& type,
                                  std::string_view remote_type,
                                  duckdb::OrderType order,
                                  duckdb::OrderByNullType nulls) const {
  const bool text = type.id() == duckdb::LogicalTypeId::VARCHAR;
  if (text && remote_type != "text" && remote_type != "name" &&
      !remote_type.starts_with("character")) {
    return false;
  }
  absl::StrAppend(
    &out, column, text ? " COLLATE \"C\"" : "",
    order == duckdb::OrderType::DESCENDING ? " DESC" : " ASC",
    nulls == duckdb::OrderByNullType::NULLS_FIRST ? " NULLS FIRST"
                                                  : " NULLS LAST");
  return true;
}

bool PostgresDialect::AppendRowIdFilter(
  std::string& out, const duckdb::Expression& filter) const {
  if (duckdb::BoundComparisonExpression::IsComparison(filter)) {
    const auto& comparison = filter.Cast<duckdb::BoundFunctionExpression>();
    const auto& left = duckdb::BoundComparisonExpression::Left(comparison);
    const auto& right = duckdb::BoundComparisonExpression::Right(comparison);
    const auto type = comparison.GetExpressionType();
    if (const auto row_id = RowIdOf(right)) {
      return AppendRowIdComparison(out, type, *row_id);
    }
    const auto row_id = RowIdOf(left);
    return row_id &&
           AppendRowIdComparison(out, duckdb::FlipComparisonExpression(type),
                                 *row_id);
  }
  if (const auto child =
        duckdb::ExpressionFilter::GetOptionalFilterChild(filter)) {
    return AppendRowIdFilter(out, *child);
  }
  switch (filter.GetExpressionType()) {
    case duckdb::ExpressionType::CONJUNCTION_AND:
    case duckdb::ExpressionType::CONJUNCTION_OR: {
      const bool every =
        filter.GetExpressionType() == duckdb::ExpressionType::CONJUNCTION_AND;
      std::string_view separator = "(";
      for (const auto& child :
           filter.Cast<duckdb::BoundConjunctionExpression>().GetChildren()) {
        absl::StrAppend(&out, separator);
        if (!AppendRowIdFilter(out, *child)) {
          return false;
        }
        separator = every ? " AND " : " OR ";
      }
      absl::StrAppend(&out, ")");
      return true;
    }
    case duckdb::ExpressionType::COMPARE_IN: {
      const std::span children{
        filter.Cast<duckdb::BoundOperatorExpression>().GetChildren()};
      std::string_view separator = "ctid IN (";
      for (const auto& child : children.subspan(1)) {
        const auto row_id = RowIdOf(*child);
        if (!row_id) {
          return false;
        }
        if (*row_id >= 0 && *row_id <= kMaxRowId) {
          absl::StrAppend(&out, separator);
          AppendRowId(out, *row_id);
          separator = ", ";
        }
      }
      absl::StrAppend(&out, separator == ", " ? ")" : "false");
      return true;
    }
    default:
      return false;
  }
}

std::string QuotedName(std::string_view name) {
  std::string out;
  AppendQuoted(out, name, '"', Escape::Double);
  return out;
}

std::string QuotedText(std::string_view text) {
  std::string out;
  AppendQuoted(out, text, '\'', Escape::Double);
  return out;
}

}  // namespace sdb::remote
