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

#include <iresearch/common/types.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/expression/function_expression.hpp>
#include <iresearch/parser/query_node/select_node.hpp>
#include <iresearch/parser/tableref/basetableref.hpp>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "catalog/definition.h"
#include "catalog/object.h"
#include "catalog/oid.h"
#include "catalog/operation.h"
#include "catalog/search_path.h"
#include "catalog/version.h"

namespace sdb::catalog::test {

constexpr Oid Stored(uint32_t number) noexcept {
  return kFirstStoredOid + number;
}

constexpr Oid OfSession(uint32_t number) noexcept {
  return kFirstSessionOid + number;
}

template<typename D>
Object MakeObject(Oid oid, Oid parent, std::string name, D definition = {},
                  Oid owner = kBootstrapRole) {
  return {
    .header =
      {
        .oid = oid,
        .parent = parent,
        .owner = owner,
        .kind = D::kKind,
        .name = std::move(name),
      },
    .definition = std::make_shared<const D>(std::move(definition)),
  };
}

template<typename D>
ObjectPtr Make(Oid oid, Oid parent, std::string name, D definition = {},
               Oid owner = kBootstrapRole) {
  return std::make_shared<const Object>(MakeObject<D>(
    oid, parent, std::move(name), std::move(definition), owner));
}

inline Column MakeColumn(Oid oid, std::string name,
                         duckdb::LogicalType type = duckdb::LogicalType::INTEGER) {
  return {
    .oid = oid,
    .storage = oid,
    .name = std::move(name),
    .type = std::move(type),
  };
}

inline std::unique_ptr<duckdb::ColumnRefExpression> ColumnRef(
  std::vector<duckdb::Identifier> names, Oid column = 0, uint32_t part = 0) {
  auto reference =
    std::make_unique<duckdb::ColumnRefExpression>(std::move(names));
  reference->column = column;
  reference->column_part = part;
  return reference;
}

inline std::unique_ptr<duckdb::FunctionExpression> Call(
  std::string name, Oid function,
  std::vector<std::unique_ptr<duckdb::ParsedExpression>> arguments) {
  auto call = std::make_unique<duckdb::FunctionExpression>(
    duckdb::QualifiedName{duckdb::Identifier{std::move(name)}},
    std::move(arguments));
  call->reference.oid = function;
  return call;
}

inline std::unique_ptr<duckdb::BaseTableRef> TableOf(
  const Object& relation, std::string schema,
  std::vector<duckdb::SeenColumn> columns) {
  auto table = std::make_unique<duckdb::BaseTableRef>(duckdb::QualifiedName{
    duckdb::Identifier{schema}, duckdb::Identifier{relation.header.name}});
  table->reference.oid = relation.header.oid;
  table->seen.schema = std::move(schema);
  table->seen.name = relation.header.name;
  table->seen.columns = std::move(columns);
  return table;
}

inline std::shared_ptr<const duckdb::QueryNode> Select(
  std::vector<std::unique_ptr<duckdb::ParsedExpression>> outputs,
  std::unique_ptr<duckdb::TableRef> from,
  std::unique_ptr<duckdb::ParsedExpression> where = nullptr) {
  auto select = std::make_unique<duckdb::SelectNode>();
  select->select_list = std::move(outputs);
  select->from_table = std::move(from);
  select->where_clause = std::move(where);
  return select;
}

template<typename... Nodes>
std::vector<std::unique_ptr<duckdb::ParsedExpression>> Listed(Nodes... nodes) {
  std::vector<std::unique_ptr<duckdb::ParsedExpression>> list;
  (list.push_back(std::move(nodes)), ...);
  return list;
}

inline VersionPtr VersionOf(std::vector<ObjectPtr> objects) {
  Operations operations;
  operations.reserve(objects.size());
  for (auto& object : objects) {
    operations.emplace_back(Put{std::move(object)});
  }
  return CatalogVersion{}.With(operations);
}

inline SearchPathPtr Path(std::string_view text) {
  return std::make_shared<const SearchPath>(ParseSearchPath(text));
}

}  // namespace sdb::catalog::test
