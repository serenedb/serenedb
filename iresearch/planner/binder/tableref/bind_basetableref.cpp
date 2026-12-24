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
#include <absl/functional/overload.h>
#include <absl/strings/str_cat.h>

#include <memory>
#include <span>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "catalog/definition.h"
#include "catalog/plan_uses.h"
#include "catalog/search_path.h"
#include "connector/relation_plan.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/function/file_readers.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/parser/query_node/insert_query_node.hpp"
#include "iresearch/parser/tableref/at_clause.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/parser/tableref/file_ref.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/body_error.hpp"
#include "iresearch/planner/definition_recorder.hpp"
#include "iresearch/planner/expression_binder/constant_binder.hpp"
#include "iresearch/planner/operator/logical_cteref.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_secure_view.hpp"
#include "iresearch/planner/table_binding.hpp"
#include "iresearch/planner/tableref/bound_at_clause.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

using sdb::catalog::LocalRelation;
using sdb::catalog::Oid;
using sdb::catalog::Relation;
using sdb::catalog::RemoteRelation;
using sdb::catalog::RoleAccess;
using sdb::catalog::SystemRelation;
using sdb::catalog::ViewDefinition;
using sdb::connector::RelationColumn;

constexpr std::string_view kRecurring = "recurring";

QualifiedName AliasOf(const Identifier& given, const SeenRelation& name,
                      bool temporary) {
  if (!given.empty()) {
    return given;
  }
  QualifiedName alias{name.place, name.schema, name.name};
  alias.temporary = temporary;
  if (name.schema == sdb::catalog::kTemporarySchema) {
    alias.schema.clear();
  }
  return alias;
}

bool IsTemporary(const Relation& relation) {
  const auto* local = std::get_if<LocalRelation>(&relation);
  return local && !local->directory &&
         sdb::catalog::IsSession(local->object->header.oid);
}

}  // namespace

std::vector<LogicalType> TypesOf(std::span<const RelationColumn> columns) {
  std::vector<LogicalType> types;
  types.reserve(columns.size());
  for (const auto& column : columns) {
    types.push_back(*column.type);
  }
  return types;
}

ColumnNames NamesOfNow(std::span<const RelationColumn> columns) {
  ColumnNames names;
  names.bound.reserve(columns.size());
  for (const auto& column : columns) {
    names.bound.emplace_back(column.name);
  }
  return names;
}

ColumnNames ListedNames(const SeenRelation& seen,
                        std::span<const RelationColumn> columns,
                        const virtual_column_map_t& virtual_columns) {
  ColumnNames names;
  names.bound.reserve(columns.size());
  names.shown.reserve(columns.size());
  const auto count = seen.columns.size();
  std::vector<bool> found(count);
  size_t next = 0;
  for (const auto& column : columns) {
    size_t steps = 0;
    size_t place = next;
    for (; steps < count; ++steps, ++place) {
      place = place == count ? 0 : place;
      const auto& known = seen.columns[place];
      if (!found[place] && known.column == column.oid &&
          (column.oid != 0 || known.name == column.name)) {
        break;
      }
    }
    if (steps == count) {
      names.shown.emplace_back(column.name);
      names.bound.emplace_back(absl::StrCat(kHiddenColumn, column.name));
      continue;
    }
    found[place] = true;
    next = place + 1;
    const auto& known = seen.columns[place].name;
    names.shown.emplace_back(seen.complete ? std::string_view{known}
                                           : std::string_view{column.name});
    names.bound.emplace_back(known);
  }
  for (size_t i = 0; i < count; ++i) {
    const auto& known = seen.columns[i];
    if (!found[i] && absl::c_none_of(virtual_columns, [&](const auto& column) {
          return known.column == 0 && column.second.name == known.name;
        })) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                      ERR_MSG("column \"", known.name, "\" of relation \"",
                              seen.name, "\" does not exist"));
    }
  }
  return names;
}

SeenRelation Binder::FullNameOf(const Relation& relation) const {
  const auto name_of = [](const sdb::catalog::ObjectPtr& object) {
    return object ? object->header.name : std::string{};
  };
  return std::visit(
    absl::Overload{
      [&](const LocalRelation& local) {
        const auto& version = *local.version;
        const auto& object = *local.object;
        return SeenRelation{
          .place = name_of(View().Find(version.PlaceOf(object))),
          .schema = name_of(version.Find(version.SchemaOf(object))),
          .name = object.header.name,
        };
      },
      [&](const RemoteRelation& remote) {
        const auto& path = remote.object->path;
        return SeenRelation{
          .place = remote.server->header.name,
          .schema = path.size() > 1 ? path[path.size() - 2] : std::string{},
          .name = path.back(),
        };
      },
      [&](const SystemRelation& system) {
        const auto& header = system.object->header;
        return SeenRelation{
          .place = name_of(View().Find(system.place)),
          .schema = name_of(View().Find(header.parent)),
          .name = header.name,
        };
      },
    },
    relation);
}

void Binder::RecordRelation(uint32_t node, const Relation& relation,
                            SeenRelation name,
                            std::span<const RelationColumn> columns) {
  auto recorder = GetRecorder();
  if (!recorder) {
    return;
  }
  if (node == 0) {
    if (const auto* local = std::get_if<LocalRelation>(&relation)) {
      recorder->Uses(*local->object);
    }
    return;
  }
  auto reference = std::visit(
    absl::Overload{
      [&](const LocalRelation& local) {
        return local.directory
                 ? Reference{.oid = local.version->PlaceOf(*local.object),
                             .remote = {name.schema, name.name}}
                 : Reference{.oid = local.object->header.oid};
      },
      [](const RemoteRelation& remote) {
        return Reference{.oid = remote.server->header.oid,
                         .remote = remote.object->path};
      },
      [](const SystemRelation& system) {
        return Reference{.oid = system.place,
                         .builtin = system.object->header.kind};
      },
    },
    relation);
  ListColumns(name, columns);
  recorder->Found(node, std::move(reference), std::move(name));
}

void Binder::ListColumns(SeenRelation& seen,
                         std::span<const RelationColumn> columns) {
  seen.columns.reserve(columns.size());
  for (const auto& column : columns) {
    seen.columns.push_back({
      .name = std::string{column.name},
      .column = column.oid,
      .type = *column.type,
    });
  }
}

std::unique_ptr<BoundAtClause> Binder::BindAtClause(
  optional_ptr<AtClause> at_clause) {
  if (!at_clause) {
    return nullptr;
  }
  ConstantBinder binder{*this, context, "AT clause"};
  const auto expression = binder.Bind(at_clause->ExpressionMutable());
  return std::make_unique<BoundAtClause>(
    at_clause->Unit(), ExpressionExecutor::EvaluateScalar(context, *expression));
}

BoundStatement Binder::Bind(FileRef& ref) {
  auto reader = ReaderOf(context, ref.path);
  if (!reader) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_FILE),
      ERR_MSG("No reader can read the file \"", ref.path, "\""),
      ERR_HINT("If this file is a supported file format you can explicitly use "
               "the reader functions, such as read_csv, read_json or "
               "read_parquet"),
      CURSOR_POS(ref.query_location.CursorPosition()));
  }
  if (!ref.alias.empty()) {
    reader->alias = ref.alias;
  } else if (reader->alias.empty()) {
    reader->alias = ref.path;
  }
  reader->column_name_alias = ref.column_name_alias;
  reader->query_location = ref.query_location;
  reader->node = ref.node;
  if (auto recorder = GetRecorder(); recorder && ref.node != 0) {
    auto stored = reader->Copy();
    if (ref.sample) {
      stored->sample = ref.sample->Copy();
    }
    recorder->Replace(ref.node, std::move(stored));
  }
  TableRef& call = *reader;
  return Bind(call);
}

BoundStatement Binder::BindReference(BaseTableRef& ref, CTEBinding& cte) {
  cte.Reference();
  if (auto recorder = GetRecorder(); recorder && ref.node != 0) {
    recorder->FoundInTree(ref.node, cte.node);
  }
  const auto index = GenerateTableIndex();
  const auto& alias = ref.alias.empty() ? ref.Table() : ref.alias;
  auto binding = std::make_unique<Binding>(
    BindingType::BASE, alias, cte.GetColumnTypes(),
    AliasColumnNames(alias, cte.GetNames(), ref.column_name_alias), index);
  binding->sources = cte.sources;
  binding->node = cte.node;
  BoundStatement result{
    .types = cte.GetColumnTypes(),
    .names = binding->GetColumnDisplayNames(),
  };
  NotePositions(bind_context.AddBinding(std::move(binding)),
                ref.column_name_alias.size());
  result.plan = std::make_unique<LogicalCTERef>(
    index, cte.GetIndex(), result.types, result.names,
    ref.GetQualifiedName().schema == kRecurring);
  return result;
}

BoundStatement Binder::BindTable(BaseTableRef& ref, Relation relation,
                                 TableRefUse use, sdb::catalog::AclMode target,
                                 const BoundAtClause* at) {
  const auto index = GenerateTableIndex();
  const auto* local = std::get_if<LocalRelation>(&relation);
  if (context.uses && local && !local->directory) {
    context.uses->NoteData(context, *local->object, index);
  }
  auto columns = sdb::connector::ColumnsOf(context, relation);
  auto scan = [&] {
    const ClientContext::AccessScope scope{.catalog = true};
    const ClientContext::AccessScopeGuard guard{context, scope};
    return sdb::connector::ScanOf(context, relation, at);
  }();
  if (!scan.location.empty()) {
    auto location =
      irs::Runtime::Get().Config().SanitizeAllowedPath(scan.location);
    if (context.access_scope) {
      context.access_scope->storage_locations.push_back(location);
    }
    auto& locations = GetStatementProperties().storage_locations;
    if (!absl::c_linear_search(locations, location)) {
      locations.push_back(std::move(location));
    }
  }
  if (scan.bind_data && !scan.bind_data->SupportStatementCache()) {
    SetAlwaysRequireRebind();
  }
  auto virtual_columns =
    scan.function.get_virtual_columns
      ? scan.function.get_virtual_columns(context, scan.bind_data.get())
      : sdb::connector::VirtualColumnsOf(relation);

  auto types = TypesOf(columns);
  auto names = NamesOfNow(columns);
  auto get = std::make_unique<LogicalGet>(
    index, BoundTableFunction{std::move(scan.function)},
    std::move(scan.bind_data), types, names.bound, virtual_columns);
  if (at) {
    get->at_clause = std::make_unique<BoundAtClause>(*at);
  }
  get->relation = relation;
  get->bound_role = BoundRole();

  auto full_name =
    ref.reference ? SeenRelation{ref.seen.place, ref.seen.schema, ref.seen.name}
                  : FullNameOf(relation);
  auto alias = AliasOf(ref.alias, full_name, IsTemporary(relation));
  if (ref.reference) {
    names = ListedNames(ref.seen, columns, virtual_columns);
  }
  RecordRelation(ref.node, relation, std::move(full_name), columns);
  const auto checks = ReadChecks(relation, use, target);
  auto row_id = sdb::connector::RowIdOf(relation);
  auto binding = std::make_unique<TableBinding>(
    std::move(alias), types,
    AliasColumnNames(ref.Table(), std::move(names), ref.column_name_alias),
    index, get->GetMutableColumnIds(), std::move(relation), std::move(columns),
    std::move(virtual_columns), std::move(row_id));
  binding->checks = checks;
  binding->node = ref.node;
  binding->star_is_list = ref.seen.complete;
  BoundStatement result{
    .types = std::move(types),
    .names = binding->GetColumnDisplayNames(),
  };
  NotePositions(bind_context.AddBinding(std::move(binding)),
                ref.column_name_alias.size());
  result.plan = std::move(get);
  return result;
}

BoundStatement Binder::BindBody(const sdb::catalog::Object& view,
                                BodyScope& body, const BoundAtClause* at) {
  Enter(body);
  at_clause = at;
  AddBoundView(view);
  const auto query = view.As<ViewDefinition>().query->Copy();
  return InBody(view, [&] { return Bind(*query); });
}

ViewOutput Binder::OutputOf(const sdb::catalog::Object& view,
                            const BoundStatement& body) const {
  const auto& definition = view.As<ViewDefinition>();
  const std::vector<Identifier> aliases{definition.names.begin(),
                                        definition.names.end()};
  auto names = AliasColumnNames(view.header.name, NamesOf(body), aliases);
  ViewOutput output{.names = names.shown.empty() ? std::move(names.bound)
                                                 : std::move(names.shown)};

  std::vector<Oid> own;
  own.reserve(definition.columns.size());
  const auto& version = View().VersionOf(view.header.oid);
  for (const auto& column : definition.columns) {
    if (!definition.has_star ||
        version.ObjectOfPart(column.oid) == view.header.oid) {
      own.push_back(column.oid);
    }
  }
  output.oids.reserve(output.names.size());
  size_t next = 0;
  for (size_t i = 0; i < output.names.size(); ++i) {
    const auto source = definition.has_star && i < body.sources.size()
                          ? body.sources[i].column
                          : Oid{0};
    output.oids.push_back(source != 0         ? source
                          : next < own.size() ? own[next++]
                                              : Oid{0});
  }
  return output;
}

BoundStatement Binder::BindView(BaseTableRef& ref, Relation relation,
                                TableRefUse use, sdb::catalog::AclMode target,
                                const BoundAtClause* at) {
  const auto* local = std::get_if<LocalRelation>(&relation);
  const auto* system = std::get_if<SystemRelation>(&relation);
  const auto& view = local ? *local->object : *system->object;
  const auto& definition = view.As<ViewDefinition>();

  const auto checks = [&] {
    if (use == TableRefUse::UTILITY_TARGET || (local && local->directory)) {
      return ReadChecks(relation, use, target);
    }
    const auto read = ReadChecks(relation, NewRelationChecks());
    if (read.role) {
      CheckRight(*read.role, view, {}, sdb::catalog::AclMode::Select)
        .Require();
    }
    return read;
  }();

  auto acting = scope->lookup.ActsAs();
  const bool is_system = acting.privileges->IsSystem();
  const bool as_owner = use == TableRefUse::UTILITY_TARGET;
  if (system) {
    acting.lookups = &RoleAccess::System();
  } else if (local->directory) {
    acting.lookups = &RoleAccess::System();
    acting.privileges = &RoleAccess::System();
  } else if (!is_system) {
    const auto& role = !as_owner && definition.security_invoker
                         ? *acting.current_user
                         : OwnerOf(view);
    acting.lookups = &role;
    acting.privileges = &role;
    if (as_owner) {
      acting.current_user = &role;
      acting.security_definer = true;
    }
  }
  if (definition.has_star && (GetRecorder() || ref.reference || checks.role)) {
    TrackSources();
  }

  const auto binder = CreateBinder(context, this, BinderType::VIEW_BINDER);
  if (local && local->directory) {
    binder->EnterDirectory(local->directory);
  }
  auto& body = binder->ScopeOf(
    view, system ? system->place : local->version->PlaceOf(view), acting);
  body.restricted |= as_owner;
  auto bound = binder->BindBody(view, body, at);
  auto output = binder->OutputOf(view, bound);

  std::vector<RelationColumn> columns;
  columns.reserve(output.names.size());
  for (size_t i = 0; i < output.names.size(); ++i) {
    columns.push_back({
      .name = output.names[i],
      .type = &bound.types[i],
      .oid = output.oids[i],
    });
  }
  auto full_name =
    ref.reference ? SeenRelation{ref.seen.place, ref.seen.schema, ref.seen.name}
                  : FullNameOf(relation);
  auto alias = AliasOf(ref.alias, full_name, IsTemporary(relation));
  auto names = ref.reference ? ListedNames(ref.seen, columns, {})
                             : NamesOfNow(columns);
  if (definition.secure) {
    bound.plan = std::make_unique<LogicalSecureView>(
      view.header.name,
      QualifiedName{full_name.place, full_name.schema, full_name.name},
      bound.types, at, std::move(bound.plan));
  }
  RecordRelation(ref.node, relation, std::move(full_name), columns);
  const auto root = bound.plan->GetRootIndex();
  if (!local || !local->directory) {
    global_binder_state->bound_views.emplace(root, &view);
  }
  auto binding = std::make_unique<ViewBinding>(
    std::move(alias), bound.types,
    AliasColumnNames(ref.Table(), std::move(names), ref.column_name_alias),
    root, std::move(relation), std::move(output.oids));
  binding->checks = checks;
  binding->node = ref.node;
  binding->star_is_list = ref.seen.complete;
  bound.names = binding->GetColumnDisplayNames();
  bound.sources.clear();
  NotePositions(bind_context.AddBinding(std::move(binding)),
                ref.column_name_alias.size());
  return bound;
}

BoundStatement Binder::Bind(BaseTableRef& ref, TableRefUse use,
                            sdb::catalog::AclMode target) {
  optional_ptr<CTEBinding> cte;
  if (!ref.reference && use == TableRefUse::READ) {
    cte = GetCTEBinding(ref.GetQualifiedName());
    if (cte && cte->CanBeReferenced()) {
      return BindReference(ref, *cte);
    }
  }
  const auto bound_at = BindAtClause(ref.at_clause.get());
  const auto* at = bound_at ? bound_at.get() : at_clause;
  auto relation = [&] {
    if (!cte) {
      return GetRelation(ref.GetQualifiedName(), ref.reference, ref.seen,
                         ref.query_location, at);
    }
    auto found = scope->lookup.FindRelation({
      .name = ref.GetQualifiedName(),
      .location = ref.query_location,
      .at = at,
    });
    if (!found) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_TABLE),
        ERR_MSG("Circular reference to CTE \"", ref.Table().GetIdentifierName(),
                "\", use WITH RECURSIVE to use recursive CTEs."),
        CURSOR_POS(ref.query_location.CursorPosition()));
    }
    return std::move(*found);
  }();
  const auto kind = std::visit(
    absl::Overload{
      [](const LocalRelation& local) { return local.object->header.kind; },
      [](const RemoteRelation&) { return sdb::catalog::Kind::Table; },
      [](const SystemRelation& system) { return system.object->header.kind; },
    },
    relation);
  return kind == sdb::catalog::Kind::View
           ? BindView(ref, std::move(relation), use, target, at)
           : BindTable(ref, std::move(relation), use, target, at);
}

WriteTarget Binder::BindInsertTarget(InsertQueryNode& node) {
  auto relation =
    GetRelation(node.qualified_name, node.reference, node.seen, {});
  const auto* local = std::get_if<LocalRelation>(&relation);
  const auto* system = std::get_if<SystemRelation>(&relation);
  const auto* object = local ? local->object : system ? system->object : nullptr;
  if (object && object->header.kind != sdb::catalog::Kind::Table &&
      object->header.kind != sdb::catalog::Kind::SystemTable) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                    ERR_MSG(object->header.name, " is not an table"));
  }
  auto columns = sdb::connector::ColumnsOf(context, relation);
  auto full_name = node.reference ? SeenRelation{node.seen.place,
                                                 node.seen.schema,
                                                 node.seen.name}
                                  : FullNameOf(relation);
  auto alias = AliasOf(node.alias, full_name, IsTemporary(relation));
  auto names = node.reference ? ListedNames(node.seen, columns, {})
                              : NamesOfNow(columns);
  RecordRelation(node.node, relation, std::move(full_name), columns);
  NoteWrite(relation);
  WriteTarget target{std::move(relation), std::move(columns), std::move(names),
                     std::move(alias),    node.seen,          node.node};
  target.checks = NewRelationChecks();
  return target;
}

}  // namespace duckdb
