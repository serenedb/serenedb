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

#include "catalog/es_alias.h"

#include <absl/algorithm/container.h>

#include <array>
#include <iresearch/catalog/catalog_entry/schema_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/view_catalog_entry.hpp>
#include <iresearch/common/types.hpp>
#include <iresearch/parser/expression/cast_expression.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/parsed_data/create_view_info.hpp>
#include <iresearch/parser/query_node/select_node.hpp>
#include <iresearch/parser/query_node/set_operation_node.hpp>
#include <iresearch/parser/tableref/basetableref.hpp>
#include <iresearch/utils/assert.hpp>
#include <string_view>
#include <utility>

#include "catalog/schema.h"

namespace sdb::catalog {
namespace {

constexpr std::array<std::string_view, 3> kColumns{"id", "source",
                                                   "is_write_index"};

std::unique_ptr<duckdb::ParsedExpression> TextColumn(std::string_view name,
                                                     std::string_view alias) {
  auto column = std::make_unique<duckdb::CastExpression>(
    duckdb::LogicalType::VARCHAR,
    std::make_unique<duckdb::ColumnRefExpression>(duckdb::Identifier{name}));
  column->SetAlias(duckdb::Identifier{alias});
  return column;
}

std::unique_ptr<duckdb::QueryNode> Branch(const EsAliasMember& member) {
  auto flag =
    duckdb::ConstantExpression::String(!member.is_write_index   ? ""
                                       : *member.is_write_index ? "true"
                                                                : "false");
  flag->SetAlias(duckdb::Identifier{kColumns[2]});
  auto table = std::make_unique<duckdb::BaseTableRef>();
  table->SetQualifiedName(duckdb::Identifier{}, member.schema, member.table);
  auto node = std::make_unique<duckdb::SelectNode>();
  node->select_list.emplace_back(TextColumn("_id", kColumns[0]));
  node->select_list.emplace_back(TextColumn("_source", kColumns[1]));
  node->select_list.emplace_back(std::move(flag));
  node->from_table = std::move(table);
  return node;
}

bool ReadBranches(const duckdb::QueryNode& node, EsAliasMembers& members) {
  if (node.type == duckdb::QueryNodeType::SET_OPERATION_NODE) {
    const auto& set = node.Cast<duckdb::SetOperationNode>();
    return set.setop_type == duckdb::SetOperationType::UNION && set.setop_all &&
           absl::c_all_of(set.children, [&](const auto& child) {
             return ReadBranches(*child, members);
           });
  }
  if (node.type != duckdb::QueryNodeType::SELECT_NODE) {
    return false;
  }
  const auto& select = node.Cast<duckdb::SelectNode>();
  if (!absl::c_equal(select.select_list, kColumns,
                     [](const auto& column, std::string_view name) {
                       return column->GetAlias() == duckdb::Identifier{name};
                     }) ||
      select.where_clause || !select.from_table ||
      select.from_table->type != duckdb::TableReferenceType::BASE_TABLE) {
    return false;
  }
  const auto* flag = select.select_list[2].get();
  while (flag->GetExpressionClass() == duckdb::ExpressionClass::CAST) {
    flag = &flag->Cast<duckdb::CastExpression>().Child();
  }
  if (flag->GetExpressionClass() != duckdb::ExpressionClass::CONSTANT) {
    return false;
  }
  const auto& text = flag->Cast<duckdb::ConstantExpression>().GetLiteral().text;
  const auto& name =
    select.from_table->Cast<duckdb::BaseTableRef>().GetQualifiedName();
  members.push_back({.schema = name.Schema(),
                     .table = name.Name(),
                     .is_write_index = text.empty()
                                         ? std::nullopt
                                         : std::optional{text == "true"}});
  return true;
}

}  // namespace

std::optional<EsAliasMembers> ReadEsAlias(const duckdb::CatalogEntry& entry) {
  if (entry.type != duckdb::CatalogType::VIEW_ENTRY || entry.internal) {
    return std::nullopt;
  }
  const auto& view = entry.Cast<duckdb::ViewCatalogEntry>();
  EsAliasMembers members;
  if (!view.query || !ReadBranches(*view.query->node, members)) {
    return std::nullopt;
  }
  return members;
}

std::unique_ptr<duckdb::SelectStatement> EsAliasQuery(
  std::span<const EsAliasMember> members) {
  SDB_ASSERT(!members.empty());
  std::vector<std::unique_ptr<duckdb::QueryNode>> branches;
  branches.reserve(members.size());
  for (const auto& member : members) {
    branches.emplace_back(Branch(member));
  }
  auto query = std::make_unique<duckdb::SelectStatement>();
  query->node =
    branches.size() == 1
      ? std::move(branches.front())
      : std::make_unique<duckdb::SetOperationNode>(
          duckdb::SetOperationType::UNION, std::move(branches), true);
  return query;
}

EsAliasMembers WithoutTables(const duckdb::CatalogEntry& alias,
                             std::span<duckdb::CatalogEntry* const> tables) {
  auto members = ReadEsAlias(alias);
  SDB_ASSERT(members);
  std::erase_if(*members, [&](const EsAliasMember& member) {
    return absl::c_any_of(tables, [&](const duckdb::CatalogEntry* table) {
      return member.table == table->name &&
             member.schema == table->ParentSchemaName();
    });
  });
  return std::move(*members);
}

void DropFromEsAlias(duckdb::CatalogTransaction transaction,
                     duckdb::CatalogEntry& alias,
                     std::span<duckdb::CatalogEntry* const> tables) {
  auto info = alias.GetInfo();
  info->Cast<duckdb::CreateViewInfo>().query =
    EsAliasQuery(WithoutTables(alias, tables));
  duckdb::LogicalDependencyList kept;
  for (const auto& dependency : info->dependencies.Set()) {
    if (absl::c_none_of(tables, [&](const duckdb::CatalogEntry* table) {
          return dependency.oid == table->oid;
        })) {
      kept.AddDependency(dependency);
    }
  }
  info->dependencies = std::move(kept);
  alias.ParentSchema(transaction)
    .Cast<Schema>()
    .Alter(transaction, *info->GetAlterInfo());
}

}  // namespace sdb::catalog
