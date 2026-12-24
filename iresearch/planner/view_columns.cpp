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
#include <span>
#include <utility>
#include <vector>

#include "catalog/current_names.h"
#include "catalog/definition.h"
#include "catalog/plan_uses.h"
#include "catalog/references.h"
#include "catalog/view.h"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/query_result.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/stored_definition.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

namespace duckdb {
namespace {

using sdb::catalog::CatalogView;
using sdb::catalog::ColumnsNow;
using sdb::catalog::Kind;
using sdb::catalog::Object;
using sdb::catalog::Oid;
using sdb::catalog::RoleAccess;
using sdb::catalog::ViewColumn;
using sdb::catalog::ViewDefinition;

void AddUsed(const CatalogView& catalog, const Object& view,
             ColumnsNow& columns) {
  irs::containers::FlatHashSet<Oid> seen{view.header.oid};
  std::vector<const Object*> pending{&view};
  while (!pending.empty()) {
    const auto& object = *pending.back();
    pending.pop_back();
    for (const auto& use : sdb::catalog::UsesOf(object)) {
      const auto* used = catalog.Holding(use.referenced).get();
      if (!used) {
        continue;
      }
      switch (used->header.kind) {
        case Kind::Server:
          columns.reads_outside = true;
          [[fallthrough]];
        case Kind::Table:
          if (seen.insert(used->header.oid).second) {
            columns.from.emplace_back(used->header.oid, used->definition);
          }
          break;
        case Kind::View:
        case Kind::Index:
        case Kind::Function:
        case Kind::Type:
          if (seen.insert(used->header.oid).second) {
            columns.from.emplace_back(used->header.oid, used->definition);
            pending.push_back(used);
          }
          break;
        default:
          break;
      }
    }
  }
}

}  // namespace

const std::vector<ViewColumn>& Binder::WorkOutColumns(ClientContext& context,
                                                      const Object& view) {
  const auto& catalog = context.View();
  const auto& definition = view.As<ViewDefinition>();
  const bool is_builtin = sdb::catalog::IsBuiltin(view.header.oid);
  const auto binder = CreateBinder(context);
  const auto& role =
    is_builtin ? RoleAccess::System() : binder->OwnerOf(view);
  auto& body =
    binder->ScopeOf(view,
                    is_builtin ? binder->GetLookup().Scope().place
                               : catalog.PlaceOf(view),
                    {
                      .lookups = &role,
                      .privileges = &role,
                      .current_user = &role,
                      .security_definer = true,
                    });
  body.unchecked = true;
  body.restricted = true;
  binder->TrackSources();
  const auto bound = binder->BindBody(view, body, nullptr);
  auto output = OutputOf(definition, bound);
  QueryResult::DeduplicateColumns(output.names);

  std::vector<ViewColumn> columns;
  columns.reserve(output.names.size());
  for (size_t i = 0; i != output.names.size(); ++i) {
    columns.push_back({
      .oid = output.oids[i],
      .source = i < bound.sources.size() ? bound.sources[i].column : Oid{0},
      .name = output.names[i].GetIdentifierName(),
      .type = WithoutRemoteName(bound.types[i]),
    });
  }
  const auto* newest = definition.now.Newest();
  ColumnsNow now{
    .columns = newest && *newest->value.columns == columns
                 ? newest->value.columns
                 : std::make_shared<const std::vector<ViewColumn>>(
                     std::move(columns)),
    .reads_outside = binder->GetStatementProperties().always_require_rebind,
  };
  if (!is_builtin) {
    AddUsed(catalog, view, now);
  }
  return *definition.now.Add(std::move(now)).columns;
}

std::span<const ViewColumn> Binder::ColumnsOfView(ClientContext& context,
                                                  const Object& view) {
  const auto& definition = view.As<ViewDefinition>();
  const auto& catalog = context.View();
  if (!sdb::catalog::IsBuiltin(view.header.oid)) {
    const auto& known = catalog.Find(view.header.oid);
    if (!known || known->definition != view.definition) {
      return definition.columns;
    }
    if (context.uses) {
      context.uses->NoteObject(view);
    }
  }
  const auto* known = sdb::catalog::KnownColumns(catalog, definition);
  if (!known) {
    return WorkOutColumns(context, view);
  }
  if (context.uses) {
    for (const auto& used : known->from) {
      context.uses->NoteObject(catalog.Get(used.oid));
    }
  }
  return *known->columns;
}

void Binder::RenewColumns(ClientContext& context, const Object& view,
                          std::span<const Identifier> names,
                          std::span<const LogicalType> types) {
  const auto* known =
    sdb::catalog::KnownColumns(context.View(), view.As<ViewDefinition>());
  if (!known || !known->reads_outside) {
    return;
  }
  const auto& columns = *known->columns;
  std::vector<Identifier> unique{names.begin(), names.end()};
  QueryResult::DeduplicateColumns(unique);
  const auto same = [](const ViewColumn& column, const Identifier& name) {
    return column.name == name.GetIdentifierName();
  };
  const auto same_type = [](const ViewColumn& column, const LogicalType& type) {
    return column.type == WithoutRemoteName(type);
  };
  if (!absl::c_equal(columns, unique, same) ||
      !absl::c_equal(columns, types, same_type)) {
    WorkOutColumns(context, view);
  }
}

}  // namespace duckdb
