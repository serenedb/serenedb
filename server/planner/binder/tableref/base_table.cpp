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

#include "server/parser/tableref/base_table.hpp"

#include <absl/algorithm/container.h>
#include <absl/functional/overload.h>
#include <absl/strings/str_cat.h>

#include <memory>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/name/lookup.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/plan_uses.hpp"
#include "server/catalog/search_path.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/formats/file_readers.hpp"
#include "server/function/builtin/modules.hpp"
#include "server/parser/parser.hpp"
#include "server/parser/query_node/insert.hpp"
#include "server/parser/tableref/at_clause.hpp"
#include "server/parser/tableref/file_ref.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/body_error.hpp"
#include "server/planner/definition_recorder.hpp"
#include "server/planner/expression_binder/constant.hpp"
#include "server/planner/operator/cteref.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/secure_view.hpp"
#include "server/planner/relation/plan.hpp"
#include "server/planner/relation/sequence_scan.hpp"
#include "server/planner/stored_definition.hpp"
#include "server/planner/table_binding.hpp"
#include "server/planner/tableref/at_clause.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {
namespace {

using sdb::catalog::LocalRelation;
using sdb::catalog::Oid;
using sdb::catalog::Relation;
using sdb::catalog::RemoteRelation;
using sdb::catalog::RoleAccess;
using sdb::catalog::SystemRelation;
using sdb::catalog::ViewColumn;
using sdb::catalog::ViewDefinition;
using sdb::connector::RelationColumn;

constexpr std::string_view kRecurring = "recurring";

bool IsTemporary(const Relation& relation) {
  const auto* local = std::get_if<LocalRelation>(&relation);
  return local && !local->directory &&
         sdb::catalog::IsSession(local->object->header.oid);
}

SeenRelation KnownName(const Reference& reference, const SeenRelation& seen,
                       const sdb::catalog::CatalogView& view,
                       const Relation& relation) {
  return reference ? SeenRelation{seen.place, seen.schema, seen.name}
                   : FullNameOf(view, relation);
}

std::vector<idx_t> PlacesOf(std::span<const SeenColumn> listed,
                            std::span<const RelationColumn> columns) {
  if (listed.empty()) {
    return {};
  }
  if (listed.front().column == 0) {
    const auto names_in = [](const auto& of) {
      std::vector<std::string_view> names;
      names.reserve(of.size());
      for (const auto& column : of) {
        names.push_back(column.name);
      }
      return names;
    };
    return MatchNames(names_in(listed), names_in(columns));
  }
  std::vector<idx_t> places;
  places.reserve(listed.size());
  size_t next = 0;
  for (const auto& known : listed) {
    places.push_back(FindNext(columns.size(), next, [&](size_t at) {
      return columns[at].oid == known.column;
    }));
  }
  return places;
}

struct Listing {
  std::vector<const SeenColumn*> listed;
  std::vector<idx_t> places;
};

Listing MatchList(const SeenRelation& seen,
                  std::span<const RelationColumn> columns,
                  const virtual_column_map_t& virtual_columns) {
  const auto require = [&](const SeenColumn& known, bool is_there) {
    if (!is_there) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                      ERR_MSG("column \"", known.name, "\" of relation \"",
                              seen.name, "\" does not exist"));
    }
  };
  const auto virtuals = absl::c_find_if(
    seen.columns, [](const SeenColumn& column) { return column.is_virtual; });
  const std::span listed{seen.columns.begin(), virtuals};
  Listing result{
    .listed = std::vector<const SeenColumn*>(columns.size()),
    .places = PlacesOf(listed, columns),
  };
  for (size_t i = 0; i != listed.size(); ++i) {
    const auto place = result.places[i];
    require(listed[i], place != DConstants::INVALID_INDEX);
    result.listed[place] = &listed[i];
  }
  for (const auto& known : std::span{virtuals, seen.columns.end()}) {
    require(known, absl::c_any_of(virtual_columns, [&](const auto& column) {
              return column.second.name == known.name;
            }));
  }
  return result;
}

void AddName(ColumnNames& names, const SeenColumn* listed,
             std::string_view now) {
  if (listed) {
    names.shown.emplace_back(listed->name);
    names.bound.emplace_back(listed->name);
  } else {
    names.shown.emplace_back(now);
    names.bound.emplace_back(absl::StrCat(kHiddenColumn, now));
  }
}

bool IsSameType(const LogicalType& kept, const LogicalType& now) {
  return kept == now || kept == WithoutRemoteName(now);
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
  const auto listed = MatchList(seen, columns, virtual_columns).listed;
  ColumnNames names;
  names.bound.reserve(columns.size());
  names.shown.reserve(columns.size());
  for (size_t i = 0; i != columns.size(); ++i) {
    AddName(names, listed[i], columns[i].name);
  }
  return names;
}

void ShownColumns::Append(const Identifier& name, const LogicalType& type) {
  if (!given.empty()) {
    given.emplace_back(names.bound.size(), type);
  }
  if (!names.shown.empty()) {
    names.shown.push_back(name);
  }
  names.bound.push_back(name);
  types.push_back(type);
}

bool RowFollows(const Relation& relation) {
  const auto* local = std::get_if<LocalRelation>(&relation);
  return local && !local->directory;
}

ShownColumns ColumnsOfNow(std::vector<RelationColumn> columns) {
  return {
    .names = NamesOfNow(columns),
    .types = TypesOf(columns),
    .columns = std::move(columns),
  };
}

ShownColumns ListedColumns(const SeenRelation& seen,
                           std::vector<RelationColumn> columns,
                           const virtual_column_map_t& virtual_columns,
                           bool keeps_order) {
  auto [listed, places] = MatchList(seen, columns, virtual_columns);
  const bool is_moved = !keeps_order && !absl::c_is_sorted(places);
  if (is_moved) {
    for (size_t i = 0; i != listed.size(); ++i) {
      if (!listed[i]) {
        places.push_back(i);
      }
    }
  }
  const auto place_of = [&](size_t i) { return is_moved ? places[i] : i; };
  const bool by_name = !seen.columns.empty() && seen.columns[0].column == 0;
  ShownColumns shown;
  shown.names.bound.reserve(columns.size());
  shown.names.shown.reserve(columns.size());
  shown.types.reserve(columns.size());
  bool is_converted = false;
  for (size_t i = 0; i != columns.size(); ++i) {
    const auto place = place_of(i);
    const auto* known = listed[place];
    const auto& now = *columns[place].type;
    const bool converts = known && by_name && !IsSameType(known->type, now);
    AddName(shown.names, known, columns[place].name);
    if (known && known->name != columns[place].name) {
      shown.renamed.emplace_back(i, Identifier{columns[place].name});
    }
    shown.types.push_back(converts ? known->type : now);
    is_converted |= converts;
  }
  if (is_moved || is_converted) {
    shown.given.reserve(columns.size());
    for (size_t i = 0; i != columns.size(); ++i) {
      const auto place = place_of(i);
      shown.given.emplace_back(place, *columns[place].type);
    }
  }
  if (!is_moved) {
    shown.columns = std::move(columns);
    return shown;
  }
  shown.columns.reserve(columns.size());
  for (const auto place : places) {
    shown.columns.push_back(columns[place]);
  }
  return shown;
}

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

SeenRelation FullNameOf(const sdb::catalog::CatalogView& view,
                        const Relation& relation) {
  const auto name_of = [](const sdb::catalog::ObjectPtr& object) {
    return object ? object->header.name : std::string{};
  };
  return std::visit(
    absl::Overload{
      [&](const LocalRelation& local) {
        const auto& version = *local.version;
        const auto& object = *local.object;
        return SeenRelation{
          .place = name_of(view.Find(version.PlaceOf(object))),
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
          .place = name_of(view.Find(system.place)),
          .schema = name_of(view.Find(header.parent)),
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
  if (!reference.remote.empty()) {
    for (auto& column : name.columns) {
      column.column = 0;
    }
  }
  recorder->Found(node, std::move(reference), std::move(name));
}

void Binder::ListColumns(SeenRelation& seen,
                         std::span<const RelationColumn> columns) {
  seen.columns.reserve(columns.size());
  for (const auto& column : columns) {
    seen.columns.push_back({
      .name = std::string{column.name},
      .column = sdb::catalog::IsBuiltin(column.oid) ? Oid{0} : column.oid,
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
  const auto expression = binder.Bind(at_clause->GetExpression());
  if (expression->HasParameter()) {
    throw irs::ParameterNotResolved{};
  }
  return std::make_unique<BoundAtClause>(
    at_clause->Unit(),
    ExpressionExecutor::EvaluateScalar(context, *expression));
}

std::unique_ptr<TableRef> Binder::ReaderFor(const FileRef& file) {
  auto reader = ReaderOf(context, file.path);
  if (!reader) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_FILE),
      ERR_MSG("No reader can read the file \"", file.path, "\""),
      ERR_HINT("If this file is a supported file format you can explicitly use "
               "the reader functions, such as read_csv, read_json or "
               "read_parquet"),
      CURSOR_POS(file.query_location));
  }
  if (!file.alias.empty()) {
    reader->alias = file.alias;
  } else if (reader->alias.empty()) {
    reader->alias = file.path;
  }
  reader->column_name_alias = file.column_name_alias;
  reader->query_location = file.query_location;
  reader->node = file.node;
  if (auto recorder = GetRecorder(); recorder && file.node != 0) {
    auto stored = reader->Copy();
    if (file.sample) {
      stored->sample = file.sample->Copy();
    }
    recorder->Replace(file.node, std::move(stored));
  }
  return reader;
}

BoundStatement Binder::BindReference(BaseTableRef& ref, CTEBinding& cte) {
  cte.Reference();
  const auto& name = cte.GetAlias();
  if (auto recorder = GetRecorder(); recorder && ref.node != 0) {
    recorder->FoundInTree(ref.node, cte.node);
    recorder->Name(ref.node, 0, name);
  }
  const auto index = GenerateTableIndex();
  const auto& alias = ref.alias.empty() ? name : ref.alias;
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
  auto columns = sdb::connector::ColumnsOf(context, relation);
  const auto index = GenerateTableIndex();
  const auto* local = std::get_if<LocalRelation>(&relation);
  if (auto* uses = sdb::ConnectionContext::Get(context).Uses();
      uses && local && !local->directory) {
    uses->NoteData(context, *local->object, index);
  }
  auto scan = [&] {
    const sdb::ConnectionContext::AccessScope scope{.catalog = true};
    const sdb::ConnectionContext::AccessScopeGuard guard{context, scope};
    return sdb::connector::ScanOf(context, relation, at);
  }();
  if (!scan.files_of_view.empty()) {
    AllowFilesOfView(*local, scan.files_of_view);
  }
  if (!scan.location.empty()) {
    AllowLocation(scan.location);
  }
  auto virtual_columns =
    scan.function.get_virtual_columns
      ? scan.function.get_virtual_columns(context, scan.bind_data.get())
      : sdb::connector::VirtualColumnsOf(relation);

  auto types = TypesOf(columns);
  auto get = std::make_unique<LogicalGet>(
    index,
    BoundTableFunction{
      std::make_shared<const TableFunction>(std::move(scan.function))},
    std::move(scan.bind_data), types, NamesOfNow(columns).bound,
    virtual_columns);
  if (at) {
    get->at_clause = std::make_unique<BoundAtClause>(*at);
  }
  get->relation = relation;
  get->scope = GetRunScope();

  auto full_name = KnownName(ref.reference, ref.seen, View(), relation);
  auto alias = AliasOf(ref.alias, full_name, IsTemporary(relation));
  RecordRelation(ref.node, relation, std::move(full_name), columns);
  const auto checks = ReadChecks(relation, use, target);
  auto row_id = sdb::connector::RowIdOf(relation);
  auto shown = ref.reference
                 ? ListedColumns(ref.seen, std::move(columns), virtual_columns,
                                 use != TableRefUse::READ)
                 : ColumnsOfNow(std::move(columns));
  auto names =
    AliasColumnNames(alias.name, std::move(shown.names), ref.column_name_alias);
  const bool row_follows = RowFollows(relation);
  auto binding = std::make_unique<TableBinding>(
    std::move(alias), std::move(shown.types), std::move(names), index,
    get->GetMutableColumnIds(), std::move(relation), std::move(shown.columns),
    std::move(virtual_columns), std::move(row_id));
  binding->given = std::move(shown.given);
  binding->row_follows = row_follows;
  binding->renamed = std::move(shown.renamed);
  std::erase_if(binding->renamed, [&](const RenamedColumn& renamed) {
    return renamed.column < ref.column_name_alias.size();
  });
  binding->checks = checks;
  binding->node = ref.node;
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

std::vector<RelationColumn> Binder::OutputOf(const sdb::catalog::Object& view,
                                             BoundStatement& body) {
  std::vector<RelationColumn> output;
  output.reserve(body.types.size());
  if (sdb::catalog::IsBuiltin(view.header.oid)) {
    MakeDistinct(body.names);
    for (size_t i = 0; i != body.types.size(); ++i) {
      output.push_back({.name = body.names[i], .type = &body.types[i]});
    }
    return output;
  }
  const auto& columns = view.As<ViewDefinition>().columns;
  if (columns.size() != body.types.size()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
      ERR_MSG("view \"", view.header.name, "\" has ", columns.size(),
              " columns, but its query gives ", body.types.size()),
      ERR_HINT("Write the view again with CREATE OR REPLACE "
               "VIEW."));
  }
  if (!global_binder_state->follows_types &&
      !absl::c_equal(columns, body.types,
                     [](const auto& column, const LogicalType& now) {
                       return IsSameType(column.type, now);
                     })) {
    auto types = body.types;
    for (size_t i = 0; i != types.size(); ++i) {
      if (!IsSameType(columns[i].type, types[i])) {
        types[i] = columns[i].type;
      }
    }
    body.plan =
      CastLogicalOperatorToTypes(body.types, types, std::move(body.plan));
    body.types = std::move(types);
  }
  for (size_t i = 0; i != columns.size(); ++i) {
    output.push_back({
      .name = columns[i].name,
      .type = &body.types[i],
      .oid = columns[i].oid,
    });
  }
  return output;
}

std::span<const ViewColumn> Binder::ColumnsOfView(
  ClientContext& context, const sdb::catalog::Object& view) {
  const auto& definition = view.As<ViewDefinition>();
  if (!sdb::catalog::IsBuiltin(view.header.oid)) {
    if (auto* uses = sdb::ConnectionContext::Get(context).Uses()) {
      uses->NoteObject(view);
    }
    return definition.columns;
  }
  return definition.text_columns.Get([&] {
    const auto binder = CreateBinder(context);
    const auto& system = RoleAccess::System();
    auto& body = binder->ScopeOf(view, binder->GetLookup().Scope().place,
                                 {
                                   .lookups = &system,
                                   .privileges = &system,
                                   .current_user = &system,
                                   .security_definer = true,
                                 },
                                 true);
    body.unchecked = true;
    auto bound = binder->BindBody(view, body, nullptr);
    std::vector<ViewColumn> columns;
    columns.reserve(bound.types.size());
    for (const auto& column : binder->OutputOf(view, bound)) {
      columns.push_back({
        .name = std::string{column.name},
        .type = *column.type,
      });
    }
    return columns;
  });
}

std::vector<LogicalType> Binder::TypesOfView(const sdb::catalog::Object& view) {
  const auto& owner = OwnerOf(view);
  auto acting = scope->lookup.ActsAs();
  acting.lookups = &owner;
  acting.privileges = &owner;
  const auto binder = CreateBinder(context, this, BinderType::VIEW_BINDER);
  auto& body = binder->ScopeOf(
    view, View().VersionOf(view.header.oid).PlaceOf(view), acting);
  auto bound = binder->BindBody(view, body, nullptr);
  binder->OutputOf(view, bound);
  return std::move(bound.types);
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
      CheckRight(*read.role, view, {}, sdb::catalog::AclMode::Select).Require();
    }
    return read;
  }();

  auto acting = scope->lookup.ActsAs();
  const bool is_system = acting.privileges->IsSystem();
  const bool as_owner = use == TableRefUse::UTILITY_TARGET;
  if (system || local->directory) {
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

  const auto binder = CreateBinder(context, this, BinderType::VIEW_BINDER);
  if (local && local->directory) {
    binder->EnterDirectory(local->directory);
  }
  auto& body = binder->ScopeOf(
    view, system ? system->place : local->version->PlaceOf(view), acting,
    as_owner);
  auto bound = binder->BindBody(view, body, at);
  auto columns = binder->OutputOf(view, bound);
  if (definition.secure) {
    auto name = KnownName(ref.reference, ref.seen, View(), relation);
    bound.plan = std::make_unique<LogicalSecureView>(
      view.header.name,
      QualifiedName{std::move(name.place), std::move(name.schema),
                    std::move(name.name)},
      bound.types, at, std::move(bound.plan));
  }
  if (!local || !local->directory) {
    global_binder_state->bound_views.emplace(bound.plan->GetRootIndex(), &view);
  }
  return AddViewBinding(ref, std::move(relation), std::move(columns), checks,
                        std::move(bound));
}

BoundStatement Binder::BindSequence(BaseTableRef& ref, Relation relation) {
  if (ref.of_copy) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                    ERR_MSG("cannot copy from sequence \"",
                            sdb::connector::NameOf(relation), "\""));
  }
  const auto checks =
    ReadChecks(relation, TableRefUse::READ, sdb::catalog::AclMode::NoRights);
  auto rows = sdb::connector::ScanSequence(std::get<LocalRelation>(relation),
                                           GenerateTableIndex());
  std::vector<RelationColumn> columns;
  columns.reserve(rows->names.size());
  for (size_t i = 0; i != rows->names.size(); ++i) {
    columns.push_back({
      .name = rows->names[i],
      .type = &rows->returned_types[i],
      .not_null = true,
    });
  }
  BoundStatement bound{.types = rows->returned_types, .names = rows->names};
  bound.plan = std::move(rows);
  return AddViewBinding(ref, std::move(relation), std::move(columns), checks,
                        std::move(bound));
}

BoundStatement Binder::AddViewBinding(BaseTableRef& ref, Relation relation,
                                      std::vector<RelationColumn> columns,
                                      RelationChecks checks,
                                      BoundStatement body) {
  auto full_name = KnownName(ref.reference, ref.seen, View(), relation);
  auto alias = AliasOf(ref.alias, full_name, IsTemporary(relation));
  RecordRelation(ref.node, relation, std::move(full_name), columns);
  auto shown = ref.reference
                 ? ListedColumns(ref.seen, std::move(columns), {}, false)
                 : ColumnsOfNow(std::move(columns));
  auto names =
    AliasColumnNames(alias.name, std::move(shown.names), ref.column_name_alias);
  const bool row_follows = RowFollows(relation);
  std::vector<Oid> oids;
  oids.reserve(shown.columns.size());
  for (const auto& column : shown.columns) {
    oids.push_back(column.oid);
  }
  auto binding = std::make_unique<ViewBinding>(
    std::move(alias), std::move(shown.types), std::move(names),
    body.plan->GetRootIndex(), std::move(relation), std::move(oids));
  binding->given = std::move(shown.given);
  binding->row_follows = row_follows;
  binding->renamed = std::move(shown.renamed);
  std::erase_if(binding->renamed, [&](const RenamedColumn& renamed) {
    return renamed.column < ref.column_name_alias.size();
  });
  binding->checks = checks;
  binding->node = ref.node;
  body.names = binding->GetColumnDisplayNames();
  body.sources.clear();
  NotePositions(bind_context.AddBinding(std::move(binding)),
                ref.column_name_alias.size());
  return body;
}

BoundStatement Binder::BindRemoteView(const sdb::catalog::Object& server,
                                      const sdb::catalog::RemoteObject& view,
                                      const BoundAtClause* at) {
  const auto binder = CreateBinder(context, this, BinderType::VIEW_BINDER);
  auto path = std::make_shared<sdb::catalog::SearchPath>();
  path->entries.push_back({.schema = view.path.front()});
  auto& body = NewBodyScope({context,
                             View(),
                             {
                               .place = server.header.oid,
                               .path = std::move(path),
                               .session_objects = false,
                             },
                             scope->lookup.ActsAs()});
  body.server = &server;
  binder->Enter(body);
  binder->at_clause = at;
  return InBody(BodyName{"view", view.path.back()}, [&] {
    const auto query = Parser::GetBuiltinParser().ParseSelectNode(view.text);
    ForgetText(*query);
    auto bound = binder->Bind(*query);
    const auto named = std::min(bound.names.size(), view.columns.size());
    for (size_t i = 0; i < named; ++i) {
      bound.names[i] = view.columns[i].name;
    }
    return bound;
  });
}

BoundStatement Binder::Bind(BaseTableRef& ref, TableRefUse use,
                            sdb::catalog::AclMode target) {
  if (ref.in_text != 0) {
    auto& found = global_binder_state->relations_in_texts[ref.in_text - 1];
    if (found.cte) {
      return BindReference(ref, *found.cte);
    }
  }
  const bool may_be_cte =
    !ref.reference && ref.in_text == 0 && use == TableRefUse::READ;
  optional_ptr<CTEBinding> cte;
  if (may_be_cte) {
    cte = GetCTEBinding(ref.GetQualifiedName());
    if (cte && cte->CanBeReferenced()) {
      return BindReference(ref, *cte);
    }
  }
  const auto bound_at = BindAtClause(ref.at_clause.get());
  const auto* at = bound_at ? bound_at.get() : at_clause;
  const auto& name = ref.GetQualifiedName();
  auto found = [&] -> std::optional<Relation> {
    if (ref.in_text != 0) {
      return global_binder_state->relations_in_texts[ref.in_text - 1].relation;
    }
    if (ref.reference) {
      return std::nullopt;
    }
    return FindRelation({
      .name = name,
      .location = ref.query_location,
      .at = at,
    });
  }();
  if (!found && cte) {
    if (cte->IsOutsideRecursiveTerm()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_RECURSION),
        ERR_MSG("recursive query \"", ref.Table().GetIdentifierName(),
                "\" does not have the form non-recursive-term UNION [ALL] "
                "recursive-term"),
        CURSOR_POS(ref.query_location));
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_TABLE),
      ERR_MSG("Circular reference to CTE \"", ref.Table().GetIdentifierName(),
              "\", use WITH RECURSIVE to use recursive CTEs."),
      CURSOR_POS(ref.query_location));
  }
  if (!found && !ref.reference && use == TableRefUse::READ &&
      !name.IsQualified() && !GetRecorder()) {
    if (const auto last = ShellScanLastResult(context, name.name)) {
      SetAlwaysRequireRebind();
      last->alias = ref.alias.empty() ? name.name : ref.alias;
      last->column_name_alias = std::move(ref.column_name_alias);
      return Bind(*last);
    }
  }
  if (!found && may_be_cte) {
    cte = GetCTEBinding(name, true);
    if (cte && cte->CanBeReferenced()) {
      return BindReference(ref, *cte);
    }
  }
  auto relation =
    found ? std::move(*found)
          : GetRelation(name, ref.reference, ref.seen, ref.query_location, at);

  if (const auto* remote = std::get_if<RemoteRelation>(&relation)) {
    if (remote->object->text.empty()) {
      return BindTable(ref, std::move(relation), use, target, at);
    }
    auto bound = BindRemoteView(*remote->server, *remote->object, at);
    std::vector<RelationColumn> columns;
    columns.reserve(bound.types.size());
    for (size_t i = 0; i != bound.types.size(); ++i) {
      columns.push_back({.name = bound.names[i], .type = &bound.types[i]});
    }
    return AddViewBinding(ref, std::move(relation), std::move(columns), {},
                          std::move(bound));
  }
  const auto* local = std::get_if<LocalRelation>(&relation);
  const auto& object =
    local ? *local->object : *std::get<SystemRelation>(relation).object;
  if (object.header.kind == sdb::catalog::Kind::View) {
    return BindView(ref, std::move(relation), use, target, at);
  }
  if (object.header.kind == sdb::catalog::Kind::Sequence &&
      use == TableRefUse::READ) {
    return BindSequence(ref, std::move(relation));
  }
  return BindTable(ref, std::move(relation), use, target, at);
}

WriteTarget Binder::BindInsertTarget(InsertQueryNode& node) {
  auto relation =
    GetRelation(node.qualified_name, node.reference, node.seen, {});
  CheckWritable("insert into", relation);
  auto columns = sdb::connector::ColumnsOf(context, relation);
  auto full_name = KnownName(node.reference, node.seen, View(), relation);
  auto alias = AliasOf(node.alias, full_name, IsTemporary(relation));
  auto names =
    node.reference ? ListedNames(node.seen, columns, {}) : NamesOfNow(columns);
  RecordRelation(node.node, relation, std::move(full_name), columns);
  NoteWrite(relation);
  WriteTarget target{std::move(relation), std::move(columns), std::move(names),
                     std::move(alias),    node.seen,          node.node};
  target.checks = NewRelationChecks();
  return target;
}

}  // namespace duckdb
