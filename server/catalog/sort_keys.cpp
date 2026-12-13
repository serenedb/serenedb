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

#include "catalog/sort_keys.h"

#include <iresearch/common/enums/order_type.hpp>
#include <iresearch/common/types.hpp>
#include <iresearch/main/config.hpp>
#include <iresearch/main/settings.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/planner/expression_binder.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>

#include "connector/column_id.h"

namespace sdb::catalog {

std::vector<SortKey> ResolveSortKeys(
  duckdb::ClientContext& context, const duckdb::ColumnList& columns,
  std::span<const duckdb::OrderByNode> orders) {
  const auto& config = duckdb::DBConfig::GetConfig(context);
  std::vector<SortKey> keys;
  keys.reserve(orders.size());
  for (const auto& order : orders) {
    const auto& expr = *order.expression;
    if (expr.GetExpressionClass() != duckdb::ExpressionClass::COLUMN_REF ||
        expr.Cast<duckdb::ColumnRefExpression>().IsQualified()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("SORTED BY takes column names, not \"", expr.ToString(), "\""));
    }
    const auto& name = expr.Cast<duckdb::ColumnRefExpression>().GetColumnName();
    if (!columns.ColumnExists(name)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
        ERR_MSG("column \"", name.GetIdentifierName(), "\" does not exist"));
    }
    const auto& column = columns.GetColumn(name);
    if (column.Generated()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("SORTED BY cannot use generated column \"",
                              name.GetIdentifierName(), "\""));
    }
    duckdb::unique_ptr<duckdb::Expression> probe =
      duckdb::make_uniq<duckdb::BoundReferenceExpression>(column.Type(),
                                                          duckdb::storage_t{0});
    if (duckdb::ExpressionBinder::PushCollation(context, probe,
                                                column.Type())) {
      if (column.Type().id() == duckdb::LogicalTypeId::VARCHAR) {
        std::string collation{
          duckdb::StringType::GetCollation(column.Type())};
        if (collation.empty()) {
          collation =
            duckdb::Settings::Get<duckdb::DefaultCollationSetting>(context);
        }
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("SORTED BY cannot use column \"", name.GetIdentifierName(),
                  "\" with collation \"", collation, "\""));
      }
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("SORTED BY cannot use column \"", name.GetIdentifierName(),
                "\" of type ", column.Type().ToString()));
    }
    const auto direction = config.ResolveOrder(context, order.type);
    keys.emplace_back(column.Logical(), direction,
                      config.ResolveNullOrder(context, direction,
                                              order.null_order));
  }
  return keys;
}

std::vector<SortKey> StoredSortKeys(
  const duckdb::ColumnList& columns,
  std::span<const duckdb::OrderByNode> orders) {
  std::vector<SortKey> keys;
  keys.reserve(orders.size());
  for (const auto& order : orders) {
    SDB_ASSERT(order.type != duckdb::OrderType::ORDER_DEFAULT &&
               order.null_order != duckdb::OrderByNullType::ORDER_DEFAULT);
    const auto& name =
      order.expression->Cast<duckdb::ColumnRefExpression>().GetColumnName();
    keys.emplace_back(columns.GetColumn(name).Logical(), order.type,
                      order.null_order);
  }
  return keys;
}

duckdb::vector<duckdb::OrderByNode> SortOrdersOf(
  std::span<const SortKey> keys, const duckdb::ColumnList& columns) {
  duckdb::vector<duckdb::OrderByNode> orders;
  orders.reserve(keys.size());
  for (const auto& key : keys) {
    orders.emplace_back(key.order, key.null_order,
                        duckdb::make_uniq<duckdb::ColumnRefExpression>(
                          columns.GetColumn(key.column).Name()));
  }
  return orders;
}

std::vector<irs::SortKey> SortSpecOf(std::span<const SortKey> keys,
                                     const duckdb::ColumnList& columns) {
  std::vector<irs::SortKey> spec;
  spec.reserve(keys.size());
  for (const auto& key : keys) {
    spec.emplace_back(static_cast<irs::field_id>(connector::TableColumnId(
                        columns.GetColumn(key.column))),
                      key.order, key.null_order);
  }
  return spec;
}

}  // namespace sdb::catalog
