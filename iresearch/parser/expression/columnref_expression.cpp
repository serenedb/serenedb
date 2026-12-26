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

#include "iresearch/parser/expression/columnref_expression.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <span>

#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/parser/keyword_reference.hpp"
#include "iresearch/utils/assert.hpp"

namespace duckdb {

ColumnRefExpression::ColumnRefExpression()
  : ParsedExpression{ExpressionType::COLUMN_REF, ExpressionClass::COLUMN_REF} {}

ColumnRefExpression::ColumnRefExpression(Identifier column_name,
                                         const QualifiedName& table)
  : ColumnRefExpression{table.Parts()} {
  column_names.push_back(std::move(column_name));
}

ColumnRefExpression::ColumnRefExpression(Identifier column_name)
  : ColumnRefExpression{} {
  SDB_ASSERT(!column_name.empty());
  column_names.push_back(std::move(column_name));
}

ColumnRefExpression::ColumnRefExpression(std::vector<Identifier> names)
  : ParsedExpression{ExpressionType::COLUMN_REF, ExpressionClass::COLUMN_REF},
    column_names{std::move(names)} {
  SDB_ASSERT(absl::c_none_of(column_names,
                             [](const auto& name) { return name.empty(); }));
}

std::unique_ptr<ColumnRefExpression> ColumnRefExpression::Resolved(
  Identifier column_name, const QualifiedName& table) {
  auto result =
    std::make_unique<ColumnRefExpression>(std::move(column_name), table);
  result->resolved = true;
  return result;
}

std::unique_ptr<ColumnRefExpression> ColumnRefExpression::MacroArgument(
  Identifier column_name) {
  auto result = std::make_unique<ColumnRefExpression>(std::move(column_name));
  result->macro_argument = true;
  return result;
}

std::unique_ptr<ColumnRefExpression> ColumnRefExpression::MacroArgument(
  Identifier column_name, Identifier table_name) {
  auto result = std::make_unique<ColumnRefExpression>(
    std::move(column_name), QualifiedName{std::move(table_name)});
  result->macro_argument = true;
  return result;
}

void ColumnRefExpression::DropParts(size_t count) {
  SDB_ASSERT(count < column_names.size());
  column_names.erase(column_names.begin(),
                     column_names.begin() + static_cast<ptrdiff_t>(count));
}

bool ColumnRefExpression::IsQualified() const {
  return column_names.size() > 1;
}

const Identifier& ColumnRefExpression::GetColumnName() const {
  SDB_ASSERT(!column_names.empty());
  return column_names.back();
}

Identifier ColumnRefExpression::GetName() const {
  return !alias.empty() ? alias : column_names.back();
}

std::string ColumnRefExpression::ToString() const {
  if (IsKeyword(*this)) {
    return column_names.back().GetIdentifierName();
  }
  const auto join = [](std::span<const Identifier> names) {
    return absl::StrJoin(names, ".", SQLIdentifierFormatter{});
  };
  const std::span names{column_names};
  return fields == 0 ? join(names)
                     : absl::StrCat("(", join(names.first(ColumnPart() + 1)),
                                    ").", join(names.last(fields)));
}

}  // namespace duckdb
