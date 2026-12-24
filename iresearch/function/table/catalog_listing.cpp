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

#include "iresearch/function/table/catalog_listing.hpp"

#include <absl/algorithm/container.h>
#include <absl/functional/function_ref.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "catalog/builtin.h"
#include "catalog/search_path.h"
#include "catalog/session.h"
#include "iresearch/common/error_data.hpp"
#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/operator/logical_get.hpp"

namespace duckdb {
namespace {

namespace catalog = sdb::catalog;

bool ReplaceDatabase(std::unique_ptr<Expression>& expression,
                     const ColumnBinding& column, const Value& name) {
  if (expression->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
    if (expression->Cast<BoundColumnRefExpression>().Binding() != column) {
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

void AddSchemas(const catalog::CatalogView& view, const catalog::Object& place,
                ListedCatalog& listed) {
  const auto& header = place.header;
  view.ForEachIn(header.oid, catalog::NameSet::Schemas,
                 [&](std::string_view, const catalog::ObjectPtr& schema) {
                   listed.schemas.push_back({
                     .database = header.name,
                     .name = schema->header.name,
                     .database_oid = header.oid,
                     .oid = schema->header.oid,
                     .view = &view,
                     .temporary = catalog::IsSession(header.oid),
                   });
                 });
}

void AddServer(ClientContext& context, const catalog::ObjectPtr& server,
               ListedCatalog& listed) {
  if (!catalog::SourceKindOf(*server).make) {
    const auto& directory = server->RunningAs<catalog::RunningServer>()
                              .DirectoryOf(context, *server)
                              ->Version();
    AddSchemas(listed.views.emplace_back(directory, directory, directory),
               *server, listed);
    return;
  }
  const auto& header = server->header;
  catalog::ListRemote(context, server, {}, [&](catalog::RemoteObject found) {
    listed.schemas.push_back({
      .database = header.name,
      .name = std::move(found.path.back()),
      .database_oid = header.oid,
      .server = server,
      .temporary = catalog::IsSession(header.oid),
    });
  });
}

void AddRemoteObjects(ClientContext& context, const ListedSchema& schema,
                      catalog::NameSet set,
                      std::initializer_list<catalog::RemoteKind> kinds,
                      std::vector<ListedObject>& rows) {
  std::vector<catalog::RemotePath> paths;
  TryToList(
    context, [&] { return absl::StrCat("schema ", Quoted(schema)); },
    [&] {
      catalog::ListRemote(context, schema.server, {schema.name},
                          [&](catalog::RemoteObject found) {
                            if (absl::c_linear_search(kinds, found.kind)) {
                              paths.push_back(std::move(found.path));
                            }
                          });
    });
  for (const auto& path : paths) {
    TryToList(
      context,
      [&] {
        return absl::StrCat("entry ", Quoted(schema), ".",
                            SQLQuotedIdentifier::ToString(path.back()));
      },
      [&] {
        if (auto found = catalog::DescribeRemote(context, schema.server, path,
                                                 nullptr, set)) {
          rows.push_back({.schema = &schema, .remote = std::move(found)});
        }
      });
  }
}

std::optional<std::string> CreateRemoteText(
  const ListedSchema& schema, const catalog::RemoteObject& object) {
  const auto name =
    absl::StrCat(SQLIdentifier::ToString(schema.name), ".",
                 SQLIdentifier::ToString(object.path.back()));
  if (object.kind != catalog::RemoteKind::Table) {
    return object.kind != catalog::RemoteKind::View || object.text.empty()
             ? std::nullopt
             : std::optional{absl::StrCat("CREATE VIEW ", name, " AS ",
                                          object.text, ";")};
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
      &key == &object.keys.front() ? "PRIMARY KEY(" : "UNIQUE(",
      absl::StrJoin(key, ", ",
                    [&](std::string* out, uint32_t column) {
                      absl::StrAppend(out, SQLIdentifier::ToString(
                                             object.columns[column].name));
                    }),
      ")"));
  }
  return absl::StrCat("CREATE TABLE ", name, "(",
                      absl::StrJoin(elements, ", "), ");");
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
  const auto& other = data.Cast<CatalogListingBindData>();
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
  auto& data = bind_data->Cast<CatalogListingBindData>();
  data.database_column = {
    get.table_index,
    ProjectionIndex{static_cast<idx_t>(it - columns.begin())}};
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

std::shared_ptr<const ListedCatalog> ListCatalog(
  ClientContext& context, const TableFunctionInitInput& input) {
  const auto& filter = input.bind_data->Cast<CatalogListingBindData>();
  auto listed = std::make_shared<ListedCatalog>();
  const auto& view = listed->views.emplace_back(context.View());
  const auto current = context.Session().Place();

  const auto* const current_place = current ? view.Find(current).get() : nullptr;
  const auto current_name =
    current_place ? current_place->header.name : std::string{};
  if (filter.Reads(context, current_name)) {
    view.ForEachIn(0, catalog::NameSet::Schemas,
                   [&](std::string_view, const catalog::ObjectPtr& schema) {
                     listed->schemas.push_back({
                       .database = current_name,
                       .name = schema->header.name,
                       .database_oid = current,
                       .oid = schema->header.oid,
                       .view = &view,
                     });
                   });
  }

  const auto temporary = view.TemporarySchema();
  if (temporary && filter.Reads(context, catalog::kTemporarySchema)) {
    listed->schemas.push_back({
      .database = std::string{catalog::kTemporarySchema},
      .name = std::string{catalog::kTemporarySchema},
      .database_oid = temporary,
      .oid = temporary,
      .view = &view,
      .temporary = true,
    });
  }

  const auto add_place = [&](std::string_view name,
                             const catalog::ObjectPtr& place) {
    if (!filter.Reads(context, name)) {
      return;
    }
    if (place->header.kind == catalog::Kind::Database) {
      AddSchemas(view, *place, *listed);
    } else if (place->header.oid == current || filter.Names(context, name)) {
      TryToList(
        context,
        [&] {
          return absl::StrCat("server ", SQLQuotedIdentifier::ToString(name));
        },
        [&] { AddServer(context, place, *listed); });
    }
  };
  view.Stored().ForEachIn(0, catalog::NameSet::Places, add_place);
  view.Session().ForEachIn(0, catalog::NameSet::Places, add_place);
  return listed;
}

std::vector<ListedObject> ListObjects(
  ClientContext& context, const ListedCatalog& listed, catalog::NameSet set,
  std::initializer_list<catalog::Kind> kinds,
  std::initializer_list<catalog::RemoteKind> remote_kinds) {
  std::vector<ListedObject> rows;
  for (const auto& schema : listed.schemas) {
    if (!schema.view) {
      if (remote_kinds.size() != 0) {
        AddRemoteObjects(context, schema, set, remote_kinds, rows);
      }
      continue;
    }
    schema.view->ForEachIn(
      schema.oid, set, [&](std::string_view, const catalog::ObjectPtr& object) {
        if (absl::c_linear_search(kinds, object->header.kind)) {
          rows.push_back({.schema = &schema, .object = object});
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

std::optional<std::string> CreateText(const ListedObject& row) {
  if (row.remote) {
    return CreateRemoteText(*row.schema, *row.remote);
  }
  if (row.object->header.kind == catalog::Kind::SystemTable) {
    return std::nullopt;
  }
  const auto& view = *row.schema->view;
  const catalog::Printer printer{view, view.PlaceOf(*row.object)};
  return absl::StrCat(printer.Create(*row.object), ";");
}

const std::string* CommentOfPart(const catalog::Object& object,
                                 catalog::Oid part) {
  const auto& parts = object.header.parts;
  const auto it = absl::c_find_if(
    parts, [&](const catalog::Part& each) { return each.oid == part; });
  return it == parts.end() ? nullptr : NonEmptyText(it->comment);
}

}  // namespace duckdb
