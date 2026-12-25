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

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <memory>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/keyword_reference.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/column_qualifier.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/planner/table_binding.hpp"
#include "iresearch/utils/assert.hpp"

namespace duckdb {
namespace {

std::unique_ptr<ParsedExpression> RepeatedColumn(
  const ColumnRefExpression& written) {
  const std::string_view name = written.GetColumnName().GetIdentifierName();
  const auto colon = name.rfind(':');
  if (colon == std::string_view::npos || colon + 1 == name.size() ||
      name.starts_with(kRepeatedColumn) ||
      !absl::c_all_of(name.substr(colon + 1), absl::ascii_isdigit)) {
    return nullptr;
  }
  auto result = written.Copy();
  result->Cast<ColumnRefExpression>().ColumnNamesMutable().back() =
    Identifier{absl::StrCat(kRepeatedColumn, name)};
  return result;
}

const Identifier& ShownName(const ColumnRefExpression& column) {
  const auto& name = column.GetColumnName();
  return name.StartsWith(kHiddenColumn) || name.StartsWith(kRepeatedColumn)
           ? column.GetAlias()
           : name;
}

}  // namespace

void ExpressionBinder::QualifyColumnNames(
  Binder& binder, std::unique_ptr<ParsedExpression>& expr,
  optional_ptr<ColumnAliasBinder> alias_binder) {
  ColumnQualifier qualifier{binder, nullptr, alias_binder};
  qualifier.report_errors = false;
  std::vector<identifier_set_t> lambda_params;
  qualifier.QualifyColumnNames(expr, lambda_params);
}

std::unique_ptr<ColumnQualifier> ExpressionBinder::CreateColumnQualifier() {
  return std::make_unique<ColumnQualifier>(binder, lambda_bindings);
}

bool ExpressionBinder::MatchesGroup(ParsedExpression& expr) { return false; }

bool ExpressionBinder::ClaimsAlias(ColumnRefExpression& colref) {
  return false;
}

BindResult ExpressionBinder::BindExpression(LambdaRefExpression& lambda_ref,
                                            idx_t depth) {
  SDB_ASSERT(lambda_bindings &&
             lambda_ref.LambdaIndex() < lambda_bindings->size());
  return (*lambda_bindings)[lambda_ref.LambdaIndex()].Bind(lambda_ref, depth);
}

std::unique_ptr<ParsedExpression> ExpressionBinder::QualifyColumnName(
  ColumnRefExpression& col_ref, ErrorData& error) {
  ColumnQualifier qualifier{binder, lambda_bindings};
  return qualifier.QualifyColumnName(col_ref, error);
}

BindResult ExpressionBinder::BindExpression(
  ColumnRefExpression& written, idx_t depth, bool root_expression,
  std::unique_ptr<ParsedExpression>& expr_ptr) {
  if (written.MacroParameter().IsValid()) {
    return Bind(expr_ptr, depth, root_expression);
  }

  ErrorData error;
  auto qualified = QualifyColumnName(written, error);
  if (!qualified) {
    if (IsPotentialAlias(written) &&
        !binder.KnowsFurtherOut(written)) {
      BindResult alias;
      if (TryResolveAliasReference(written, depth, root_expression, alias,
                                   expr_ptr)) {
        return alias;
      }
    }
    auto repeated = RepeatedColumn(written);
    auto keyword = KeywordFunction(written);
    auto result =
      BindInEnclosingScope(written, depth, expr_ptr, std::move(error));
    if (result.HasError() && repeated) {
      if (auto found = BindExpression(repeated, depth); !found.HasError()) {
        return found;
      }
    }
    if (result.HasError() && keyword) {
      return BindExpression(keyword, depth);
    }
    return result;
  }

  qualified->SetQueryLocation(written.GetQueryLocation());
  if (qualified->GetExpressionType() != ExpressionType::COLUMN_REF) {
    auto alias = qualified->GetAlias();
    auto result = BindExpression(qualified, depth);
    if (!result.HasError()) {
      result.expression->SetAlias(std::move(alias));
      return result;
    }
    return BindInEnclosingScope(written, depth, expr_ptr,
                                std::move(result.error));
  }

  auto& column = qualified->Cast<ColumnRefExpression>();
  SDB_ASSERT(column.IsQualified());
  const auto& names = column.ColumnNames();
  const bool is_parameter =
    binder.macro_binding &&
    names[names.size() - 2] == binder.macro_binding->GetAlias();
  auto result = is_parameter ? binder.macro_binding->Bind(column, depth)
                             : binder.bind_context.BindColumn(column, depth);
  if (result.HasError()) {
    result.error.AddQueryLocation(written);
    return result;
  }
  if (!is_parameter) {
    bound_columns.emplace_back(ShownName(column), column.GetQueryLocation());
  }
  return result;
}

}  // namespace duckdb
