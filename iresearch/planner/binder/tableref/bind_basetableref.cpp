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
#include <optional>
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
#include "iresearch/main/builtins.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parser/parser.hpp"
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

class InOrder final {
 public:
  explicit InOrder(size_t count) : _found(count) {}

  template<typename Is>
  std::optional<size_t> Find(const Is& is) {
    for (size_t i = 0; i != _found.size(); ++i, ++_next) {
      _next = _next == _found.size() ? 0 : _next;
      if (!_found[_next] && is(_next)) {
        _found[_next] = true;
        return _next++;
      }
    }
    return std::nullopt;
  }
  bool Found(size_t place) const { return _found[place]; }

 private:
  std::vector<bool> _found;
  size_t _next = 0;
};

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
  InOrder list{seen.columns.size()};
  for (const auto& column : columns) {
    const auto place = list.Find([&](size_t at) {
      const auto& known = seen.columns[at];
      return known.column == column.oid &&
             (column.oid != 0 || known.name == column.name);
    });
    if (!place) {
      names.shown.emplace_back(column.name);
      names.bound.emplace_back(absl::StrCat(kHiddenColumn, column.name));
      continue;
    }
    const auto& known = seen.columns[*place].name;
    names.shown.emplace_back(seen.complete ? std::string_view{known}
                                           : std::string_view{column.name});
    names.bound.emplace_back(known);
  }
  for (size_t i = 0; i < seen.columns.size(); ++i) {
    const auto& known = seen.columns[i];
    if (!list.Found(i) &&
        absl::c_none_of(virtual_columns, [&](const auto& column) {
          return known.column == 0 && column.second.name == known.name;
        })) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                      ERR_MSG("column \"", known.name, "\" of relation \"",
                              seen.name, "\" does not exist"));
    }
  }
  return names;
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
  const auto expression = binder.Bind(at_clause->GetExpression());
  return std::make_unique<BoundAtClause>(
    at_clause->Unit(), ExpressionExecutor::EvaluateScalar(context, *expression));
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
      CURSOR_POS(file.query_location.CursorPosition()));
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

BoundStatement Binder::Bind(FileRef& ref) { return Bind(*ReaderFor(ref)); }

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
  auto columns = sdb::connector::ColumnsOf(context, relation);
  const auto index = GenerateTableIndex();
  const auto* local = std::get_if<LocalRelation>(&relation);
  if (context.uses && local && !local->directory) {
    context.uses->NoteData(context, *local->object, index);
  }
  auto scan = [&] {
    const ClientContext::AccessScope scope{.catalog = true};
    const ClientContext::AccessScopeGuard guard{context, scope};
    return sdb::connector::ScanOf(context, relation, at);
  }();
  if (!scan.location.empty()) {
    AllowLocation(scan.location);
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
  get->scope = GetRunScope();

  auto full_name = KnownName(ref.reference, ref.seen, View(), relation);
  auto alias = AliasOf(ref.alias, full_name, IsTemporary(relation));
  if (ref.reference) {
    names = ListedNames(ref.seen, columns, virtual_columns);
  }
  RecordRelation(ref.node, relation, std::move(full_name), columns);
  const auto checks = ReadChecks(relation, use, target);
  auto row_id = sdb::connector::RowIdOf(relation);
  names = AliasColumnNames(alias.name, std::move(names), ref.column_name_alias);
  auto binding = std::make_unique<TableBinding>(
    std::move(alias), types, std::move(names), index,
    get->GetMutableColumnIds(), std::move(relation), std::move(columns),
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

ViewOutput Binder::OutputOf(const ViewDefinition& view,
                            const BoundStatement& body) {
  const auto& columns = view.columns;
  const auto listed = view.names.size();
  ViewOutput output{.renamed = listed != 0};
  if (!view.has_star && columns.size() == body.types.size()) {
    output.names.reserve(columns.size());
    output.oids.reserve(columns.size());
    for (const auto& column : columns) {
      output.names.emplace_back(column.name);
      output.oids.push_back(column.oid);
    }
    return output;
  }
  auto names = NamesOf(body);
  output.names =
    names.shown.empty() ? std::move(names.bound) : std::move(names.shown);
  const auto count = output.names.size();
  output.oids.resize(count);
  const auto source_of = [&](size_t i) {
    return i < body.sources.size() ? body.sources[i].column : Oid{0};
  };
  InOrder named{listed};
  for (size_t i = 0, left = listed; left != 0 && i != count; ++i) {
    const auto place = named.Find(
      [&](size_t at) { return columns[at].source == source_of(i); });
    if (place) {
      output.names[i] = Identifier{columns[*place].name};
      output.oids[i] = columns[*place].oid;
      --left;
    }
  }
  output.renamed |= MakeDistinct(output.names);
  const bool any_without_source = absl::c_any_of(
    columns, [](const auto& column) { return column.source == 0; });
  InOrder others{columns.size()};
  for (size_t i = 0; i != count; ++i) {
    const auto source = source_of(i);
    if (output.oids[i] != 0 || (source == 0 && !any_without_source)) {
      continue;
    }
    const auto place = others.Find([&](size_t at) {
      return at >= listed && columns[at].source == source &&
             (source != 0 || output.names[i] == columns[at].name);
    });
    output.oids[i] = place ? columns[*place].oid : source;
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
  if (definition.has_star && (GetRecorder() || ref.reference || checks.role ||
                              !definition.names.empty())) {
    TrackSources();
  }

  const auto binder = CreateBinder(context, this, BinderType::VIEW_BINDER);
  if (local && local->directory) {
    binder->EnterDirectory(local->directory);
  }
  auto& body = binder->ScopeOf(
    view, system ? system->place : local->version->PlaceOf(view), acting,
    as_owner);
  auto bound = binder->BindBody(view, body, at);
  auto output = OutputOf(definition, bound);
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
    if (!at) {
      RenewColumns(context, view, output.names, bound.types);
    }
  }
  return AddViewBinding(ref, std::move(relation), std::move(output), checks,
                        std::move(bound));
}

BoundStatement Binder::AddViewBinding(BaseTableRef& ref, Relation relation,
                                      ViewOutput output, RelationChecks checks,
                                      BoundStatement body) {
  std::vector<RelationColumn> columns;
  columns.reserve(output.names.size());
  for (size_t i = 0; i < output.names.size(); ++i) {
    columns.push_back({
      .name = output.names[i],
      .type = &body.types[i],
      .oid = output.oids[i],
    });
  }
  auto full_name = KnownName(ref.reference, ref.seen, View(), relation);
  auto alias = AliasOf(ref.alias, full_name, IsTemporary(relation));
  auto names = ref.reference ? ListedNames(ref.seen, columns, {})
                             : NamesOfNow(columns);
  RecordRelation(ref.node, relation, std::move(full_name), columns);
  names = AliasColumnNames(alias.name, std::move(names), ref.column_name_alias);
  auto binding = std::make_unique<ViewBinding>(
    std::move(alias), body.types, std::move(names), body.plan->GetRootIndex(),
    std::move(relation), std::move(output.oids));
  binding->checks = checks;
  binding->node = ref.node;
  binding->star_is_list = ref.seen.complete;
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
  optional_ptr<CTEBinding> cte;
  if (!ref.reference && ref.of_caller == 0 && use == TableRefUse::READ) {
    cte = GetCTEBinding(ref.GetQualifiedName());
    if (cte && cte->CanBeReferenced()) {
      return BindReference(ref, *cte);
    }
  }
  const auto bound_at = BindAtClause(ref.at_clause.get());
  const auto* at = bound_at ? bound_at.get() : at_clause;
  const auto& name = ref.GetQualifiedName();
  auto found = [&] -> std::optional<Relation> {
    if (ref.of_caller != 0) {
      return global_binder_state->relations_of_callers[ref.of_caller - 1];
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
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_TABLE),
      ERR_MSG("Circular reference to CTE \"", ref.Table().GetIdentifierName(),
              "\", use WITH RECURSIVE to use recursive CTEs."),
      CURSOR_POS(ref.query_location.CursorPosition()));
  }
  if (!found && !ref.reference && use == TableRefUse::READ &&
      !name.IsQualified() && !GetRecorder()) {
    if (const auto last = ShellScanLastResult(context, name.name)) {
      last->alias = ref.alias.empty() ? name.name : ref.alias;
      last->column_name_alias = std::move(ref.column_name_alias);
      return Bind(*last);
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
    ViewOutput output{
      .names = bound.names,
      .oids = std::vector<Oid>(bound.names.size()),
    };
    return AddViewBinding(ref, std::move(relation), std::move(output), {},
                          std::move(bound));
  }
  const auto* local = std::get_if<LocalRelation>(&relation);
  const auto& object =
    local ? *local->object : *std::get<SystemRelation>(relation).object;
  return object.header.kind == sdb::catalog::Kind::View
           ? BindView(ref, std::move(relation), use, target, at)
           : BindTable(ref, std::move(relation), use, target, at);
}

WriteTarget Binder::BindInsertTarget(InsertQueryNode& node) {
  auto relation =
    GetRelation(node.qualified_name, node.reference, node.seen, {});
  CheckWritable("insert into", relation);
  auto columns = sdb::connector::ColumnsOf(context, relation);
  auto full_name = KnownName(node.reference, node.seen, View(), relation);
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
