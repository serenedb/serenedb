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

#include <algorithm>
#include <array>
#include <deque>
#include <memory>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "server/catalog/definition/print.hpp"
#include "server/catalog/kind.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/relation.hpp"
#include "server/catalog/rights/role_graph.hpp"
#include "server/catalog/view.hpp"
#include "server/function/table/listing_function.hpp"
#include "server/planner/column_binding.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/remote/source.hpp"

namespace duckdb {

struct CatalogListingBindData final : TableFunctionData {
  static std::unique_ptr<FunctionData> Bind(ClientContext&,
                                            TableFunctionBindInput&) {
    return std::make_unique<CatalogListingBindData>();
  }
  static void PushFilters(ClientContext& context, LogicalGet& get,
                          FunctionData* bind_data,
                          std::vector<std::unique_ptr<Expression>>& filters);

  std::unique_ptr<FunctionData> Copy() const final;
  bool Equals(const FunctionData& other) const final;

  bool Reads(ClientContext& context, std::string_view database) const;
  bool Names(ClientContext& context, std::string_view database) const;

  std::vector<std::unique_ptr<Expression>> database_filters;
  ColumnBinding database_column;
};

struct ListedSchema {
  std::string_view database;
  std::string name;
  sdb::catalog::Oid database_oid = 0;
  sdb::catalog::Oid oid = 0;
  const sdb::catalog::CatalogView* view = nullptr;
  const sdb::catalog::Object* server = nullptr;
  bool temporary = false;
};

struct ListedCatalog {
  const sdb::catalog::RoleAccess* role = nullptr;
  std::deque<sdb::catalog::CatalogView> directories;
  std::vector<ListedSchema> schemas;
};

struct ListedObject {
  const ListedSchema* schema = nullptr;
  const sdb::catalog::Object* object = nullptr;
  std::shared_ptr<const sdb::catalog::RemoteObject> remote;
};

template<typename Row>
class CatalogRows : public ListedRows<Row> {
 public:
  CatalogRows(ListedCatalog catalog, std::vector<Row> rows)
    : ListedRows<Row>{std::move(rows)}, _catalog{std::move(catalog)} {}

 private:
  ListedCatalog _catalog;
};

ListedCatalog ListCatalog(ClientContext& context,
                          const TableFunctionInitInput& input);
std::vector<ListedObject> ListObjects(
  ClientContext& context, const ListedCatalog& catalog,
  sdb::catalog::NameSet set, std::span<const sdb::catalog::Kind> kinds,
  std::span<const sdb::catalog::RemoteKind> remote_kinds = {});

template<sdb::catalog::NameSet kSet, auto kKinds,
         auto kRemoteKinds = std::array<sdb::catalog::RemoteKind, 0>{}>
CatalogRows<ListedObject> ListCatalogObjects(ClientContext& context,
                                             TableFunctionInitInput& input) {
  auto listed = ListCatalog(context, input);
  auto rows = ListObjects(context, listed, kSet, kKinds, kRemoteKinds);
  return {std::move(listed), std::move(rows)};
}

sdb::catalog::Relation RelationOf(const ListedObject& row);
sdb::catalog::Printer PrinterOf(const ListedSchema& schema,
                                const sdb::catalog::Object& object);
std::optional<std::string> CreateText(const ListedObject& row);
const std::string* CommentOfPart(const sdb::catalog::Object& object,
                                 sdb::catalog::Oid part);

namespace listed {

inline std::optional<sdb::catalog::Oid> KnownOid(sdb::catalog::Oid oid) {
  return oid ? std::optional{oid} : std::nullopt;
}

inline constexpr auto kDatabaseName = [](const auto& row) {
  const auto name = row.schema->database;
  return name.empty() ? std::nullopt : std::optional{name};
};
inline constexpr auto kDatabaseOid = [](const auto& row) {
  return KnownOid(row.schema->database_oid);
};
inline constexpr auto kSchemaName = [](const auto& row) -> const auto& {
  return row.schema->name;
};
inline constexpr auto kSchemaOid = [](const auto& row) {
  return KnownOid(row.schema->oid);
};
inline constexpr auto kName = [](const auto& row) -> const auto& {
  return row.object ? row.object->header.name : row.remote->path.back();
};
inline constexpr auto kOid = [](const auto& row) {
  return row.object ? KnownOid(row.object->header.oid) : std::nullopt;
};
inline constexpr auto kComment = [](const auto& row) {
  return NonEmptyText(row.object ? row.object->header.comment
                                 : row.remote->comment);
};
inline constexpr auto kInternal = [](const auto& row) {
  return row.object && sdb::catalog::IsBuiltin(row.object->header.oid);
};
inline constexpr auto kTemporary = [](const auto& row) {
  return row.schema->temporary;
};
inline constexpr auto kSql = [](const auto& row) { return CreateText(row); };

}  // namespace listed

auto ListedParameters(const FunctionSignature& signature, auto get) {
  return signature.GetParameters() |
         std::views::filter([](const FunctionParameter& parameter) {
           return !parameter.IsVariadic();
         }) |
         std::views::transform(get);
}

inline std::optional<std::string> ListedVariadicType(
  const FunctionSignature& signature) {
  auto variadic = signature.GetArgs();
  if (!variadic) {
    variadic = signature.GetKwargs();
  }
  return variadic ? std::optional{variadic->GetType().ToString()}
                  : std::nullopt;
}

template<const auto& kColumns, auto List>
TableFunction CatalogListing(Identifier name) {
  auto function = ListingFunction<kColumns, List, CatalogListingBindData::Bind>(
    std::move(name));
  function.pushdown_complex_filter = CatalogListingBindData::PushFilters;
  function.required_capability = RoleCapability::Superuser;
  return function;
}

}  // namespace duckdb
