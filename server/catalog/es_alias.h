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

#include <iresearch/catalog/catalog_entry.hpp>
#include <iresearch/catalog/catalog_transaction.hpp>
#include <iresearch/common/identifier.hpp>
#include <iresearch/parser/statement/select_statement.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace sdb::catalog {

// An Elasticsearch alias is a view over the tables of its indices:
//   SELECT "_id" AS id, "_source" AS source, '' AS is_write_index,
//          '' AS filter FROM es.v1
// with one UNION ALL branch for each index. The columns have other names than
// the table's, so a statement written for an index fails on an alias instead
// of reading through it.
struct EsAliasMember {
  duckdb::Identifier schema;
  duckdb::Identifier table;
  std::optional<bool> is_write_index;
  std::string filter;  // an Elasticsearch query, empty = none
};

using EsAliasMembers = std::vector<EsAliasMember>;

std::optional<EsAliasMembers> ReadEsAlias(const duckdb::CatalogEntry& entry);

std::unique_ptr<duckdb::SelectStatement> EsAliasQuery(
  std::span<const EsAliasMember> members);

// The indices that stay in the alias when the tables are dropped.
EsAliasMembers WithoutTables(const duckdb::CatalogEntry& alias,
                             std::span<duckdb::CatalogEntry* const> tables);

void DropFromEsAlias(duckdb::CatalogTransaction transaction,
                     duckdb::CatalogEntry& alias,
                     std::span<duckdb::CatalogEntry* const> tables);

}  // namespace sdb::catalog
