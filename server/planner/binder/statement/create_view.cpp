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

#include <absl/algorithm/container.h>

#include <memory>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/definition/print.hpp"
#include "server/parser/expression/star.hpp"
#include "server/parser/query_node/query_outputs.hpp"
#include "server/parser/query_node/set_operation.hpp"
#include "server/planner/bind_context.hpp"
#include "server/planner/binder/statement/ddl.hpp"

namespace duckdb {

using sdb::catalog::Change;
using sdb::catalog::Kind;
using sdb::catalog::NewObject;
using sdb::catalog::Object;
using sdb::catalog::ViewColumn;
using sdb::catalog::ViewDefinition;

namespace {

bool HasNames(const QueryNode& tree, std::span<const Identifier> names) {
  const auto* node = &tree;
  while (node->type == QueryNodeType::SET_OPERATION_NODE) {
    node = downCast<SetOperationNode>(*node).children.front().get();
  }
  const auto* outputs = OutputsOf(*node);
  return !outputs || outputs->size() != names.size() ||
         absl::c_equal(*outputs, names,
                       [](const auto& output, const Identifier& name) {
                         return StarExpression::IsIn(*output) ||
                                output->GetColumnName() == name;
                       });
}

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

std::string_view CollationName(const LogicalType& type) {
  std::string_view name;
  static_cast<void>(TypeVisitor::Contains(type, [&](const LogicalType& part) {
    if (part.id() == LogicalTypeId::VARCHAR) {
      name = StringType::GetCollation(part);
    }
    return !name.empty();
  }));
  return name.empty() ? "default" : name;
}

void RequireOldColumns(Binder& binder, std::span<const ViewColumn> before,
                       std::span<const ViewColumn> after) {
  if (after.size() < before.size()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TABLE_DEFINITION),
                    ERR_MSG("cannot drop columns from view"));
  }
  const sdb::catalog::Printer printer{binder.View(),
                                      binder.GetLookup().Scope().place};
  for (const auto [old, now] : std::views::zip(before, after)) {
    if (old.name != now.name) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TABLE_DEFINITION),
                      ERR_MSG("cannot change name of view column \"", old.name,
                              "\" to \"", now.name, "\""));
    }
    if (old.type != now.type) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TABLE_DEFINITION),
                      ERR_MSG("cannot change data type of view column \"",
                              old.name, "\" from ", printer.SqlType(old.type),
                              " to ", printer.SqlType(now.type)));
    }
    if (!old.type.EqualsIncludingCollation(now.type)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TABLE_DEFINITION),
                      ERR_MSG("cannot change collation of view column \"",
                              old.name, "\" from \"", CollationName(old.type),
                              "\" to \"", CollationName(now.type), "\""));
    }
  }
}

NewObject MakeView(Binder& binder, const CreateViewInfo& info,
                   NewPlace& place) {
  Change change{binder.context, binder.GetRunScope().get()};
  MakeTemporarySchema(change, place.in.schema);
  const auto new_oid = [&] { return change.NewOid(place.in.temporary); };
  auto definition = std::make_shared<ViewDefinition>();
  definition->security_invoker = info.security_invoker;
  definition->secure = info.secure;
  Object view{
    .header = NewHeader(change, Kind::View, new_oid(), place.in.schema,
                        std::string{info.name.name}),
    .definition = definition,
  };
  const auto* old = info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT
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
  CheckColumnNames(info.columns);
  absl::c_copy(info.columns, stored.names.begin());
  const bool renamed =
    MakeDistinct(stored.names) || !HasNames(*stored.tree, stored.names);
  for (const auto& type : stored.types) {
    RequireUsage(binder, type);
  }
  definition->query = std::move(stored.tree);
  definition->names =
    IdentifiersToStrings(renamed ? stored.names : info.columns);
  const auto columns_before =
    before ? std::span{before->columns} : std::span<const ViewColumn>{};
  definition->columns.reserve(stored.names.size());
  for (size_t i = 0; i != stored.names.size(); ++i) {
    definition->columns.push_back({
      .oid = i < columns_before.size() ? columns_before[i].oid : new_oid(),
      .name = std::string{stored.names[i]},
      .type = std::move(stored.types[i]),
    });
  }
  RequireOldColumns(binder, columns_before, definition->columns);
  definition->query_number = new_oid();
  definition->rule = before ? before->rule : new_oid();
  definition->row_type = before ? before->row_type : new_oid();
  definition->array_type = before ? before->array_type : new_oid();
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
  if (auto done = SendOrSkip(binder, kCommand, info, place)) {
    return *std::move(done);
  }
  RequireReadOnly(*info.query);
  auto created = MakeIn(binder, place, "view", info.name.name,
                        [&] { return MakeView(binder, info, place); });
  created.notice = std::move(place.notice);
  return BindCreate(binder, kCommand, std::move(created));
}

}  // namespace duckdb
