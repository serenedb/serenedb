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

#pragma once

#include <iresearch/catalog/catalog_entry/property_graph_catalog_entry.hpp>
#include <iresearch/main/client_context.hpp>
#include <span>
#include <vector>

namespace sdb::pg {

duckdb::optional_ptr<duckdb::CatalogEntry> ElementTable(
  duckdb::ClientContext& context, const duckdb::PropertyGraphElement& element);

std::vector<int16_t> ElementAttnums(
  duckdb::ClientContext& context, duckdb::CatalogEntry& table,
  std::span<const duckdb::Identifier> columns);

std::vector<int16_t> ExpressionColumns(
  duckdb::ClientContext& context, duckdb::CatalogEntry& table,
  const duckdb::ParsedExpression& expression);

const duckdb::PropertyGraphElement* FindGraphElement(
  const duckdb::PropertyGraphCatalogEntry& graph,
  const duckdb::Identifier& alias);

duckdb::idx_t GraphNameOid(std::span<const duckdb::PropertyGraphName> names,
                           const duckdb::Identifier& name);

}  // namespace sdb::pg
