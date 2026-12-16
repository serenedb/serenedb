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

#include "pg/catalog/utils/property_graph.h"

#include <absl/algorithm/container.h>

#include <iresearch/catalog/catalog.hpp>
#include <iresearch/catalog/catalog_entry/table_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/view_catalog_entry.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/parser/parsed_expression_iterator.hpp>
#include <iresearch/utils/assert.hpp>

#include "pg/catalog/utils/columns.h"

namespace sdb::pg {

duckdb::optional_ptr<duckdb::CatalogEntry> ElementTable(
  duckdb::ClientContext& context, const duckdb::PropertyGraphElement& element) {
  return duckdb::Catalog::GetEntry(
    duckdb::NoCheck, context,
    duckdb::EntryLookupInfo(duckdb::CatalogType::TABLE_ENTRY, element.table),
    duckdb::OnEntryNotFound::RETURN_NULL);
}

std::vector<int16_t> ElementAttnums(
  duckdb::ClientContext& context, duckdb::CatalogEntry& table,
  std::span<const duckdb::Identifier> columns) {
  std::vector<int16_t> attnums;
  attnums.reserve(columns.size());
  for (const auto& column : columns) {
    if (table.type == duckdb::CatalogType::VIEW_ENTRY) {
      attnums.push_back(
        ViewAttnum(context, table.Cast<duckdb::ViewCatalogEntry>(), column));
    } else {
      attnums.push_back(
        Attnum(table.Cast<duckdb::TableCatalogEntry>().GetColumns().GetColumn(
          column)));
    }
  }
  return attnums;
}

std::vector<int16_t> ExpressionColumns(
  duckdb::ClientContext& context, duckdb::CatalogEntry& table,
  const duckdb::ParsedExpression& expression) {
  if (table.type == duckdb::CatalogType::TABLE_ENTRY) {
    return ExpressionAttnums(table.Cast<duckdb::TableCatalogEntry>(),
                             expression);
  }
  std::vector<duckdb::Identifier> columns;
  duckdb::ParsedExpressionIterator::VisitExpression<
    duckdb::ColumnRefExpression>(
    expression, [&](const duckdb::ColumnRefExpression& column) {
      if (!absl::c_linear_search(columns, column.GetColumnName())) {
        columns.push_back(column.GetColumnName());
      }
    });
  return ElementAttnums(context, table, columns);
}

const duckdb::PropertyGraphElement& FindGraphElement(
  const duckdb::PropertyGraphCatalogEntry& graph,
  const duckdb::Identifier& alias) {
  const auto& elements = graph.Elements();
  const auto found = absl::c_find_if(
    elements, [&](const auto& element) { return element.alias == alias; });
  SDB_ASSERT(found != elements.end());
  return *found;
}

duckdb::idx_t GraphNameOid(std::span<const duckdb::PropertyGraphName> names,
                           const duckdb::Identifier& name) {
  const auto found = absl::c_find_if(
    names, [&](const auto& candidate) { return candidate.name == name; });
  SDB_ASSERT(found != names.end());
  return found->oid;
}

}  // namespace sdb::pg
