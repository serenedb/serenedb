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

#include "server/planner/expression_binder/row.hpp"

#include <absl/strings/str_cat.h>

#include <vector>

#include "iresearch/types/column_index.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/binder/statement/ddl.hpp"
#include "server/planner/body_error.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/table_binding.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {
namespace {

std::unique_ptr<Expression> BindWith(Binder& binder,
                                     const sdb::catalog::Object& relation,
                                     const ParsedExpression& expression,
                                     const LogicalType& type,
                                     RowBinder::Clause clause) {
  std::vector<ColumnIndex> read;
  auto value = expression.Copy();
  binder.AddRows(relation, read).PointToColumns(value);
  RowBinder row{binder, binder.context, clause};
  if (type.id() != LogicalTypeId::ANY) {
    row.target_type = type;
  }
  return InBody(relation, [&] { return row.BindOverRow(value); });
}

}  // namespace

void RowBinder::ThrowSystemColumn(std::string_view column, Clause clause) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
    ERR_MSG("cannot use system column \"", column, "\" in ", clause.one));
}

BindResult RowBinder::BindExpression(
  std::unique_ptr<ParsedExpression>& expression, idx_t depth,
  bool root_expression) {
  switch (expression->GetExpressionClass()) {
    case ExpressionClass::WINDOW:
      return BIND_ERROR(
        ERR_CODE(ERRCODE_WINDOWING_ERROR),
        ERR_MSG("window functions are not allowed in ", _clause.all),
        CURSOR_POS(*expression));
    case ExpressionClass::SUBQUERY:
      return BIND_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("cannot use subquery in ", _clause.one),
                        CURSOR_POS(*expression));
    default:
      return ExpressionBinder::BindExpression(expression, depth,
                                              root_expression);
  }
}

std::unique_ptr<Expression> RowBinder::BindOverRow(
  std::unique_ptr<ParsedExpression>& expression) {
  auto result = Bind(expression);
  const auto& tables = binder.bind_context.GetBindingsList();
  if (tables.empty()) {
    return result;
  }
  const auto& table = *tables.front();
  const auto position = [&](const BoundColumnRefExpression& column) {
    const auto& binding = column.Binding();
    SDB_ASSERT(binding.table_index == table.GetIndex());
    const auto index = binding.column_index.GetIndex();
    if (table.GetBindingType() != BindingType::TABLE) {
      return index;
    }
    const auto& relation = downCast<TableBinding>(table);
    const auto place = relation.bound_column_ids[index].GetPrimaryIndex();
    if (place >= VIRTUAL_COLUMN_START) {
      ThrowSystemColumn(column.GetName(), _clause);
    }
    return static_cast<idx_t>(relation.columns[place].in_row);
  };
  ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
    result, [&](BoundColumnRefExpression& column,
                std::unique_ptr<Expression>& reference) {
      reference = std::make_unique<BoundReferenceExpression>(
        column.GetAlias(), column.GetReturnType(), position(column));
    });
  return result;
}

std::unique_ptr<Expression> RowBinder::BindOfRow(
  ClientContext& context, const sdb::catalog::RunScope* scope,
  const sdb::catalog::Object& relation, const ParsedExpression& expression,
  const LogicalType& type, Clause clause) {
  const auto binder = BinderToRun(context, scope);
  if (clause.stored) {
    binder->Enter(RunsIn(*binder, binder->View().PlaceOf(relation)));
  }
  return BindWith(*binder, relation, expression, type, clause);
}

std::unique_ptr<Expression> RowBinder::BindUnchecked(
  ClientContext& context, const sdb::catalog::Object& relation,
  const ParsedExpression& expression, const LogicalType& type, Clause clause) {
  const auto binder = Binder::CreateBinder(context);
  if (const auto other =
        sdb::ConnectionContext::Get(context).OtherCatalogHolding(
          relation.header.oid)) {
    binder->EnterCatalog(other);
  }
  binder->Enter(RunsIn(*binder, binder->View().PlaceOf(relation)));
  binder->Scope().unchecked = true;
  return BindWith(*binder, relation, expression, type, clause);
}

}  // namespace duckdb
