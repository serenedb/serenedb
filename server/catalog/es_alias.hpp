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

#include <absl/functional/function_ref.h>

#include <iresearch/parser/query_node.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "catalog/definition.hpp"
#include "catalog/object.hpp"
#include "catalog/oid.hpp"
#include "catalog/view.hpp"

namespace sdb::catalog {

// An Elasticsearch alias is a view over the tables of its indices:
//   SELECT "_id" AS id, "_source" AS source, '' AS is_write_index,
//          '' AS filter FROM es.v1
// with one UNION ALL branch for each index. The columns have other names than
// the table's, so a statement written for an index fails on an alias instead
// of reading through it.
struct EsAliasMember {
  Oid table = 0;
  std::optional<bool> is_write_index;
  std::string filter;  // an Elasticsearch query, empty = none

  bool operator==(const EsAliasMember&) const = default;
};

using EsAliasMembers = std::vector<EsAliasMember>;

std::optional<EsAliasMembers> ReadEsAlias(const Object& relation);

std::shared_ptr<const duckdb::QueryNode> EsAliasQuery(
  const CatalogView& view, std::span<const EsAliasMember> members);

// The view without the indices that `drops` names, which can't be all of them.
std::shared_ptr<const ViewDefinition> WithoutTables(
  const Object& alias, absl::FunctionRef<bool(Oid)> drops);

}  // namespace sdb::catalog
