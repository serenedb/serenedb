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

#include <algorithm>
#include <memory>
#include <string>
#include <utility>

#include "iresearch/planner/binder/statement/ddl.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {

using sdb::catalog::Change;
using sdb::catalog::Kind;
using sdb::catalog::NewObject;
using sdb::catalog::Object;
using sdb::catalog::ViewDefinition;

namespace {

void RequireReadOnly(const QueryNode& query) {
  for (const auto& [name, cte] : query.cte_map.map) {
    if (!cte->query_node) {
      continue;
    }
    switch (cte->query_node->type) {
      case QueryNodeType::INSERT_QUERY_NODE:
      case QueryNodeType::UPDATE_QUERY_NODE:
      case QueryNodeType::DELETE_QUERY_NODE:
      case QueryNodeType::MERGE_QUERY_NODE:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("views must not contain data-modifying "
                                "statements in WITH"));
      case QueryNodeType::COPY_QUERY_NODE:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("COPY statements are not allowed as CTE "
                                "bodies inside a VIEW"));
      default:
        break;
    }
  }
}

NewObject MakeView(Binder& binder, const CreateViewInfo& info,
                   NewPlace& place) {
  Change change{binder.context, binder.GetRunScope().get()};
  MakeTemporarySchema(change, place.in.schema);
  const auto new_oid = [&] { return change.NewOid(place.in.temporary); };
  auto definition = std::make_shared<ViewDefinition>();
  Object view{
    .header = NewHeader(change, Kind::View, new_oid(), place.in.schema,
                        std::string{info.name.name}),
    .definition = definition,
  };
  const auto* old =
    info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT
      ? ReplacedBy(change, view)
      : nullptr;
  const auto* before = old ? &old->As<ViewDefinition>() : nullptr;
  if (old) {
    view.header.oid = old->header.oid;
  }
  auto stored =
    StoreTree(binder, {.place = StoredPlace::ViewQuery, .holder = view},
              *info.query, place.session_object);
  if (info.columns.size() > stored.names.size()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("CREATE VIEW specifies more column names than columns"));
  }
  std::ranges::copy(info.columns, stored.names.begin());
  CheckColumnNames(stored.names);
  definition->query = std::move(stored.tree);
  definition->names = IdentifiersToStrings(info.columns);
  definition->columns.reserve(stored.names.size());
  for (size_t i = 0; i != stored.names.size(); ++i) {
    definition->columns.push_back({
      .oid = before && i < before->columns.size() ? before->columns[i].oid
                                                  : new_oid(),
      .name = std::string{stored.names[i]},
      .type = std::move(stored.types[i]),
    });
  }
  definition->rule = new_oid();
  definition->row_type = before ? before->row_type : new_oid();
  definition->array_type = before ? before->array_type : new_oid();
  definition->has_star = stored.has_star;
  definition->security_invoker = info.security_invoker;
  definition->secure = info.secure;
  return {
    .object = std::move(view),
    .before = old ? old->definition : nullptr,
    .on_conflict = info.on_conflict,
  };
}

}  // namespace

BoundStatement BindCreateView(Binder& binder, CreateViewInfo& info) {
  constexpr std::string_view kCommand = "CREATE_VIEW";
  auto place = WhereToCreate(binder, info);
  if (place.in.server) {
    return SendCreate(binder, kCommand, info, place);
  }
  if (auto skipped = SkipExisting(binder, kCommand, info, place.in.schema)) {
    return *std::move(skipped);
  }
  RequireReadOnly(*info.query);
  auto created = MakeIn(binder, place, "view", info.name.name,
                        [&] { return MakeView(binder, info, place); });
  created.notice = std::move(place.notice);
  return BindCreate(binder, kCommand, std::move(created));
}

}  // namespace duckdb
