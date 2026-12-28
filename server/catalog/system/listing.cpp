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

#include "server/catalog/system/listing.hpp"

#include <absl/algorithm/container.h>
#include <absl/functional/function_ref.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/lookup.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/search_path.hpp"
#include "server/catalog/session.hpp"
#include "server/catalog/transaction.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/operator/get.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {
namespace {

namespace catalog = sdb::catalog;

bool ReplaceDatabase(std::unique_ptr<Expression>& expression,
                     const ColumnBinding& column, const Value& name) {
  if (expression->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
    if (downCast<BoundColumnRefExpression>(*expression).Binding() != column) {
      return false;
    }
    expression = std::make_unique<BoundConstantExpression>(name);
    return true;
  }
  bool only_database = true;
  ExpressionIterator::EnumerateChildren(
    *expression, [&](std::unique_ptr<Expression>& child) {
      only_database = ReplaceDatabase(child, column, name) && only_database;
    });
  return only_database;
}

bool IsDatabaseFilter(const Expression& filter, const ColumnBinding& column) {
  auto replaced = filter.Copy();
  return ReplaceDatabase(replaced, column, Value{LogicalType::VARCHAR}) &&
         replaced->IsScalar() && replaced->IsFoldable();
}

void TryToList(ClientContext& context, absl::FunctionRef<std::string()> what,
               absl::FunctionRef<void()> list) {
  try {
    list();
  } catch (const InterruptException&) {
    throw;
  } catch (const std::exception& e) {
    context.WarnUser(absl::StrCat("catalog listing skipped ", what(), ": ",
                                  ErrorData{e}.Message()));
  }
}

std::string Quoted(const ListedSchema& schema) {
  return absl::StrCat(SQLQuotedIdentifier::ToString(schema.database), ".",
                      SQLQuotedIdentifier::ToString(schema.name));
}

void AddSchemas(const catalog::CatalogView& view, const catalog::Object* place,
                ListedCatalog& listed) {
  catalog::Observer observer{view, *listed.role};
  const auto oid = place ? place->header.oid : 0;
  view.ForEachIn(
    oid, catalog::NameSet::Schemas,
    [&](std::string_view name, const catalog::ObjectPtr& schema) {
      if (observer.Sees(*schema)) {
        listed.schemas.push_back({
          .database = place ? place->header.name : std::string_view{},
          .name = std::string{name},
          .database_oid = oid,
          .oid = schema->header.oid,
          .view = &view,
          .temporary = catalog::IsSession(oid),
        });
      }
    });
}

void AddServer(ClientContext& context, const catalog::Object& server,
               ListedCatalog& listed) {
  if (!catalog::SourceKindOf(server).make) {
    const auto& directory = sdb::ConnectionContext::Get(context)
                              .Transaction()
                              .Directory(context, server)
                              ->Version();
    AddSchemas(listed.directories.emplace_back(directory, directory, directory),
               &server, listed);
    return;
  }
  const auto& header = server.header;
  catalog::ListRemote(
    context, server, {},
    [&](const std::shared_ptr<const catalog::RemoteObject>& found) {
      listed.schemas.push_back({
        .database = header.name,
        .name = found->path.back(),
        .database_oid = header.oid,
        .server = &server,
        .temporary = catalog::IsSession(header.oid),
      });
    });
}

void AddRemoteObjects(ClientContext& context, const ListedSchema& schema,
                      std::span<const catalog::RemoteKind> kinds,
                      std::vector<ListedObject>& rows) {
  TryToList(
    context, [&] { return absl::StrCat("schema ", Quoted(schema)); },
    [&] {
      catalog::ListRemote(
        context, *schema.server, {schema.name},
        [&](std::shared_ptr<const catalog::RemoteObject> object) {
          if (absl::c_linear_search(kinds, object->kind)) {
            rows.push_back({.schema = &schema, .remote = std::move(object)});
          }
        });
    });
}

std::optional<std::string> CreateRemoteText(
  const ListedSchema& schema, const catalog::RemoteObject& object) {
  const auto name = absl::StrCat(SQLIdentifier::ToString(schema.name), ".",
                                 SQLIdentifier::ToString(object.path.back()));
  if (object.kind != catalog::RemoteKind::Table) {
    return object.kind != catalog::RemoteKind::View || object.text.empty()
             ? std::nullopt
             : std::optional{
                 absl::StrCat("CREATE VIEW ", name, " AS ", object.text, ";")};
  }
  if (object.columns.empty()) {
    return std::nullopt;
  }
  std::vector<std::string> elements;
  elements.reserve(object.columns.size() + object.keys.size());
  for (const auto& column : object.columns) {
    elements.push_back(absl::StrCat(SQLIdentifier::ToString(column.name), " ",
                                    column.type.ToString(),
                                    column.not_null ? " NOT NULL" : ""));
  }
  for (const auto& key : object.keys) {
    elements.push_back(absl::StrCat(
      object.primary_key && &key == &object.keys.front() ? "PRIMARY KEY("
                                                         : "UNIQUE(",
      absl::StrJoin(key, ", ",
                    [&](std::string* out, uint32_t column) {
                      absl::StrAppend(out, SQLIdentifier::ToString(
                                             object.columns[column].name));
                    }),
      ")"));
  }
  return absl::StrCat("CREATE TABLE ", name, "(", absl::StrJoin(elements, ", "),
                      ");");
}

}  // namespace

std::unique_ptr<FunctionData> CatalogListingBindData::Bind(
  ClientContext&, TableFunctionBindInput&) {
  return std::make_unique<CatalogListingBindData>();
}

std::unique_ptr<FunctionData> CatalogListingBindData::Copy() const {
  auto copy = std::make_unique<CatalogListingBindData>();
  copy->database_filters.reserve(database_filters.size());
  for (const auto& filter : database_filters) {
    copy->database_filters.push_back(filter->Copy());
  }
  copy->database_column = database_column;
  return copy;
}

bool CatalogListingBindData::Equals(const FunctionData& data) const {
  const auto& other = downCast<CatalogListingBindData>(data);
  return database_column == other.database_column &&
         Expression::ListEquals(database_filters, other.database_filters);
}

void CatalogListingBindData::PushFilters(
  ClientContext&, LogicalGet& get, FunctionData* bind_data,
  std::vector<std::unique_ptr<Expression>>& filters) {
  const auto& columns = get.GetColumnIds();
  const auto it = absl::c_find_if(columns, [&](const ColumnIndex& column) {
    return !column.IsVirtualColumn() &&
           get.names[column.GetPrimaryIndex()] == "database_name";
  });
  if (it == columns.end()) {
    return;
  }
  auto& data = downCast<CatalogListingBindData>(*bind_data);
  data.database_column = {
    get.table_index, ProjectionIndex{static_cast<idx_t>(it - columns.begin())}};
  for (const auto& filter : filters) {
    if (IsDatabaseFilter(*filter, data.database_column)) {
      data.database_filters.push_back(filter->Copy());
    }
  }
}

bool CatalogListingBindData::Reads(ClientContext& context,
                                   std::string_view database) const {
  const Value name{std::string{database}};
  return absl::c_all_of(database_filters, [&](const auto& filter) {
    auto replaced = filter->Copy();
    ReplaceDatabase(replaced, database_column, name);
    Value result;
    return !ExpressionExecutor::TryEvaluateFoldable(context, *replaced,
                                                    result) ||
           (!result.IsNull() && result.GetValue<bool>());
  });
}

bool CatalogListingBindData::Names(ClientContext& context,
                                   std::string_view database) const {
  return !database_filters.empty() && Reads(context, database) &&
         !Reads(context, "");
}

ListedCatalog ListCatalog(ClientContext& context,
                          const TableFunctionInitInput& input) {
  const auto& filter = downCast<CatalogListingBindData>(*input.bind_data);
  const auto& view = sdb::ConnectionContext::Get(context).View();
  ListedCatalog listed{.role = &catalog::RunRole(context, input.scope)};

  const auto current = sdb::ConnectionContext::Get(context).Session().Place();
  const auto* const current_place =
    current ? view.Find(current).get() : nullptr;
  const std::string_view current_name =
    current_place ? current_place->header.name : std::string_view{};
  if (filter.Reads(context, current_name)) {
    AddSchemas(view, nullptr, listed);
    for (auto& schema : listed.schemas) {
      schema.database = current_name;
      schema.database_oid = current;
    }
  }

  const auto temporary = view.TemporarySchema();
  if (temporary && filter.Reads(context, catalog::kTemporarySchema)) {
    listed.schemas.push_back({
      .database = catalog::kTemporarySchema,
      .name = std::string{catalog::kTemporarySchema},
      .database_oid = temporary,
      .oid = temporary,
      .view = &view,
      .temporary = true,
    });
  }

  catalog::Observer observer{view, *listed.role};
  const auto add_place = [&](std::string_view name,
                             const catalog::ObjectPtr& place) {
    if (!observer.Sees(*place) || !filter.Reads(context, name)) {
      return;
    }
    if (place->header.kind == catalog::Kind::Database) {
      AddSchemas(view, place.get(), listed);
    } else if (place->header.oid == current || filter.Names(context, name)) {
      TryToList(
        context,
        [&] {
          return absl::StrCat("server ", SQLQuotedIdentifier::ToString(name));
        },
        [&] { AddServer(context, *place, listed); });
    }
  };
  view.Stored().ForEachIn(0, catalog::NameSet::Places, add_place);
  view.Session().ForEachIn(0, catalog::NameSet::Places, add_place);
  SDB_PARK_ONCE_ON_FAILURE("catalog_all_schemas_listed");
  return listed;
}

std::vector<ListedObject> ListObjects(
  ClientContext& context, const ListedCatalog& listed, catalog::NameSet set,
  std::span<const catalog::Kind> kinds,
  std::span<const catalog::RemoteKind> remote_kinds) {
  std::vector<ListedObject> rows;
  for (const auto& schema : listed.schemas) {
    if (!schema.view) {
      if (!remote_kinds.empty()) {
        AddRemoteObjects(context, schema, remote_kinds, rows);
      }
      continue;
    }
    const auto& version = schema.view->VersionOf(schema.oid);
    catalog::Observer observer{*schema.view, *listed.role};
    version.ForEachOidIn(
      schema.oid, set, [&](catalog::Oid oid, catalog::Kind kind) {
        if (!absl::c_linear_search(kinds, kind)) {
          return;
        }
        if (const auto& object = version.Find(oid); observer.Sees(*object)) {
          rows.push_back({.schema = &schema, .object = object.get()});
        }
      });
  }
  return rows;
}

catalog::Relation RelationOf(const ListedObject& row) {
  if (row.remote) {
    return catalog::RemoteRelation{row.schema->server, row.remote};
  }
  if (row.object->header.kind == catalog::Kind::SystemTable) {
    return catalog::SystemRelation{row.object, row.schema->database_oid};
  }
  return catalog::LocalRelation{
    &row.schema->view->VersionOf(row.object->header.oid), row.object};
}

catalog::Printer PrinterOf(const ListedSchema& schema,
                           const catalog::Object& object) {
  return {*schema.view, schema.view->PlaceOf(object)};
}

std::optional<std::string> CreateText(const ListedObject& row) {
  if (row.remote) {
    return CreateRemoteText(*row.schema, *row.remote);
  }
  if (row.object->header.kind == catalog::Kind::SystemTable) {
    return std::nullopt;
  }
  return absl::StrCat(PrinterOf(*row.schema, *row.object).Create(*row.object),
                      ";");
}

const std::string* CommentOfPart(const catalog::Object& object,
                                 catalog::Oid part) {
  const auto* found = catalog::FindPart(object.header, part);
  return found ? NonEmptyText(found->comment) : nullptr;
}

}  // namespace duckdb
