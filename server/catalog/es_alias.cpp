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

#include "catalog/es_alias.hpp"

#include <absl/algorithm/container.h>

#include <array>
#include <iresearch/common/types.hpp>
#include <iresearch/parser/expression/cast_expression.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/qualified_name.hpp>
#include <iresearch/parser/query_node/select_node.hpp>
#include <iresearch/parser/query_node/set_operation_node.hpp>
#include <iresearch/parser/tableref/basetableref.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <string_view>
#include <utility>

namespace sdb::catalog {
namespace {

using irs::utils::downCast;

constexpr std::array<std::string_view, 4> kColumns{"id", "source",
                                                   "is_write_index", "filter"};

std::unique_ptr<duckdb::ParsedExpression> TextColumn(std::string_view name,
                                                     std::string_view alias) {
  auto column = std::make_unique<duckdb::CastExpression>(
    duckdb::LogicalType::VARCHAR,
    std::make_unique<duckdb::ColumnRefExpression>(duckdb::Identifier{name}));
  column->SetAlias(duckdb::Identifier{alias});
  return column;
}

std::unique_ptr<duckdb::ParsedExpression> TextConstant(std::string_view text,
                                                       std::string_view alias) {
  auto constant = duckdb::ConstantExpression::String(std::string{text});
  constant->SetAlias(duckdb::Identifier{alias});
  return constant;
}

const std::string& ConstantText(const duckdb::ParsedExpression& column) {
  static const std::string kNone;
  const auto* value = &column;
  while (value->GetExpressionClass() == duckdb::ExpressionClass::CAST) {
    value = &downCast<duckdb::CastExpression>(*value).Child();
  }
  return value->GetExpressionClass() == duckdb::ExpressionClass::CONSTANT
           ? downCast<duckdb::ConstantExpression>(*value).GetLiteral().text
           : kNone;
}

std::unique_ptr<duckdb::QueryNode> Branch(const CatalogView& view,
                                          const EsAliasMember& member) {
  const auto& table = view.Get(member.table).header;
  duckdb::QualifiedName name{duckdb::Identifier{table.name}};
  name.schema = duckdb::Identifier{view.Get(table.parent).header.name};
  auto node = std::make_unique<duckdb::SelectNode>();
  node->select_list.emplace_back(TextColumn("_id", kColumns[0]));
  node->select_list.emplace_back(TextColumn("_source", kColumns[1]));
  node->select_list.emplace_back(TextConstant(!member.is_write_index ? ""
                                              : *member.is_write_index
                                                ? "true"
                                                : "false",
                                              kColumns[2]));
  node->select_list.emplace_back(TextConstant(member.filter, kColumns[3]));
  node->from_table = std::make_unique<duckdb::BaseTableRef>(std::move(name));
  return node;
}

std::optional<EsAliasMember> ReadBranch(const duckdb::QueryNode& node) {
  if (node.type != duckdb::QueryNodeType::SELECT_NODE) {
    return std::nullopt;
  }
  const auto& select = downCast<duckdb::SelectNode>(node);
  if (!absl::c_equal(select.select_list, kColumns,
                     [](const auto& column, std::string_view name) {
                       return column->GetAlias() == duckdb::Identifier{name};
                     }) ||
      select.where_clause || !select.from_table ||
      select.from_table->type != duckdb::TableReferenceType::BASE_TABLE) {
    return std::nullopt;
  }
  const auto table =
    downCast<duckdb::BaseTableRef>(*select.from_table).reference.oid;
  if (table == 0) {
    return std::nullopt;
  }
  const auto& flag = ConstantText(*select.select_list[2]);
  return EsAliasMember{
    .table = table,
    .is_write_index =
      flag.empty() ? std::nullopt : std::optional{flag == "true"},
    .filter = ConstantText(*select.select_list[3]),
  };
}

const duckdb::SetOperationNode* AsUnion(const duckdb::QueryNode& node) {
  if (node.type != duckdb::QueryNodeType::SET_OPERATION_NODE) {
    return nullptr;
  }
  const auto& set = downCast<duckdb::SetOperationNode>(node);
  return set.setop_type == duckdb::SetOperationType::UNION && set.setop_all
           ? &set
           : nullptr;
}

}  // namespace

std::optional<EsAliasMembers> ReadEsAlias(const Object& relation) {
  const auto* view = relation.If<ViewDefinition>();
  if (!view || IsBuiltin(relation.header.oid) ||
      !absl::c_equal(view->columns, kColumns,
                     [](const ViewColumn& column, std::string_view name) {
                       return column.name == name;
                     })) {
    return std::nullopt;
  }
  const auto& query = *view->query.Get();
  EsAliasMembers members;
  const auto read = [&](const duckdb::QueryNode& node) {
    auto member = ReadBranch(node);
    if (member) {
      members.push_back(*std::move(member));
    }
    return member.has_value();
  };
  const auto* set = AsUnion(query);
  if (set ? !absl::c_all_of(set->children,
                            [&](const auto& child) { return read(*child); })
          : !read(query)) {
    return std::nullopt;
  }
  return members;
}

std::shared_ptr<const duckdb::QueryNode> EsAliasQuery(
  const CatalogView& view, std::span<const EsAliasMember> members) {
  SDB_ASSERT(!members.empty());
  std::vector<std::unique_ptr<duckdb::QueryNode>> branches;
  branches.reserve(members.size());
  for (const auto& member : members) {
    branches.emplace_back(Branch(view, member));
  }
  if (branches.size() == 1) {
    return std::move(branches.front());
  }
  return std::make_shared<duckdb::SetOperationNode>(
    duckdb::SetOperationType::UNION, std::move(branches), true);
}

std::shared_ptr<const ViewDefinition> WithoutTables(
  const Object& alias, absl::FunctionRef<bool(Oid)> drops) {
  auto definition =
    std::make_shared<ViewDefinition>(alias.As<ViewDefinition>());
  auto query = definition->query.Get()->Copy();
  SDB_ASSERT(AsUnion(*query));
  auto& branches = downCast<duckdb::SetOperationNode>(*query).children;
  std::erase_if(branches, [&](const auto& branch) {
    return drops(ReadBranch(*branch)->table);
  });
  SDB_ASSERT(!branches.empty());
  definition->query = ViewQuery::Tree{
    branches.size() == 1 ? std::move(branches.front()) : std::move(query)};
  return definition;
}

}  // namespace sdb::catalog
