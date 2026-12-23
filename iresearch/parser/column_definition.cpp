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

#include "iresearch/parser/column_definition.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/logical_type_info.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/utils/assert.hpp"

namespace duckdb {
namespace {

void CollectColumns(const ParsedExpression& expression,
                    std::vector<std::string>& names) {
  if (expression.GetExpressionType() == ExpressionType::LAMBDA) {
    throw NotImplementedException(
      "Lambda functions are currently not supported in generated columns.");
  }
  if (expression.GetExpressionType() == ExpressionType::COLUMN_REF) {
    names.emplace_back(expression.Cast<ColumnRefExpression>().GetColumnName());
  }
  ParsedExpressionIterator::EnumerateChildren(
    expression,
    [&](const ParsedExpression& child) { CollectColumns(child, names); });
}

}  // namespace

const ParsedExpression& ColumnDefinition::DefaultValue() const {
  SDB_ASSERT(HasDefaultValue());
  return *_expression;
}

ParsedExpression& ColumnDefinition::DefaultValueMutable() {
  SDB_ASSERT(HasDefaultValue());
  return *_expression;
}

void ColumnDefinition::SetDefaultValue(
  std::unique_ptr<ParsedExpression> default_value) {
  SDB_ASSERT(!Generated());
  _expression = std::move(default_value);
}

const ParsedExpression& ColumnDefinition::GeneratedExpression() const {
  SDB_ASSERT(Generated());
  return *_expression;
}

ParsedExpression& ColumnDefinition::GeneratedExpressionMutable() {
  SDB_ASSERT(Generated());
  return *_expression;
}

void ColumnDefinition::ChangeGeneratedExpressionType(const LogicalType& type) {
  SDB_ASSERT(Generated());
  SDB_ASSERT(_type.id() == LogicalTypeId::ANY);
  _expression = std::make_unique<CastExpression>(type, std::move(_expression));
}

void ColumnDefinition::GetListOfDependencies(
  std::vector<std::string>& dependencies) const {
  CollectColumns(GeneratedExpression(), dependencies);
}

ColumnDefinition ColumnDefinition::Copy() const {
  ColumnDefinition copy{_name, _type,
                        _expression ? _expression->Copy() : nullptr, _category};
  copy._compression_level = _compression_level;
  copy._compression_type = _compression_type;
  copy._logical = _logical;
  copy._physical = _physical;
  return copy;
}

std::string ColumnDefinition::ToSQLString() const {
  const auto collation = [&] -> std::string_view {
    const auto& info = _type.GetTypeInfo();
    return info.type == LogicalTypeInfoType::STRING_TYPE_INFO
             ? std::string_view{info.Cast<StringTypeInfo>().collation}
             : std::string_view{};
  }();
  const bool typed = _type.id() != LogicalTypeId::ANY;
  auto sql = absl::StrCat(SQLIdentifier::ToString(_name), " ",
                          typed ? _type.ToString() : std::string{});
  if (!collation.empty()) {
    absl::StrAppend(&sql, " COLLATE ", SQLIdentifier::ToString(collation));
  }
  if (Generated()) {
    const auto& expression =
      typed ? _expression->Cast<CastExpression>().Child() : *_expression;
    absl::StrAppend(
      &sql, " GENERATED ALWAYS AS(", expression.ToString(), ")",
      _category == TableColumnType::GENERATED_STORED ? " STORED" : "");
  } else if (_expression) {
    absl::StrAppend(&sql, " DEFAULT(", _expression->ToString(), ")");
  }
  if (_compression_type != duckdb::CompressionType::COMPRESSION_AUTO) {
    absl::StrAppend(&sql, " USING COMPRESSION ",
                    CompressionTypeToString(_compression_type));
    if (_compression_level != 0) {
      absl::StrAppend(&sql, "(compression_level = ", _compression_level, ")");
    }
  }
  return sql;
}

}  // namespace duckdb
