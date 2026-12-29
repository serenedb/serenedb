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
#include <absl/strings/str_cat.h>

#include <memory>
#include <span>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/definition/references.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/plan_uses.hpp"
#include "server/catalog/search_path.hpp"
#include "server/catalog/session.hpp"
#include "server/catalog/transaction.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/binder/statement/ddl.hpp"
#include "server/planner/definition_recorder.hpp"
#include "server/planner/table_binding.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {
namespace {

using sdb::catalog::AclMode;
using sdb::catalog::Kind;
using sdb::catalog::Object;
using sdb::catalog::Oid;
using sdb::catalog::PathEntry;
using sdb::catalog::PrivilegeCheck;
using sdb::catalog::RoleAccess;

const Object* GrantedOn(const sdb::catalog::CatalogView& view,
                        const sdb::catalog::Relation& relation) {
  if (const auto* local = std::get_if<sdb::catalog::LocalRelation>(&relation)) {
    if (local->directory) {
      return nullptr;
    }
    const auto& object = *local->object;
    return object.header.kind == Kind::Index ? &view.Get(object.header.parent)
                                             : &object;
  }
  const auto* system = std::get_if<sdb::catalog::SystemRelation>(&relation);
  return system ? system->object : nullptr;
}

template<typename Matches>
bool ReadsAny(const sdb::catalog::IndexDefinition& index,
              const Matches& matches) {
  return absl::c_any_of(index.keys,
                        [&](const auto& key) { return matches(key.column); }) ||
         absl::c_any_of(
           index.included,
           [&](const auto& column) { return matches(column.column); }) ||
         absl::c_any_of(index.seen.columns, [&](const SeenColumn& column) {
           return matches(column.column);
         });
}

bool IsForEverybody(const Object& function) {
  return sdb::catalog::IsBuiltinFunction(function.header.kind) &&
         irs::Resolve<sdb::catalog::BuiltinFunctionAxis>(
           function.header.kind, [&]<typename D> {
             return function.As<D>().required == RoleCapability::None;
           });
}

bool OnlyComputes(const Object& function) {
  if (!sdb::catalog::IsBuiltinFunction(function.header.kind)) {
    return sdb::catalog::IsBuiltin(function.header.oid);
  }
  return irs::Resolve<sdb::catalog::BuiltinFunctionAxis>(
    function.header.kind, [&]<typename D> {
      const auto& definition = function.As<D>();
      if (definition.required != RoleCapability::None) {
        return false;
      }
      const auto& overloads = definition.functions.functions;
      if constexpr (D::kKind == Kind::TableFunction) {
        return absl::c_any_of(overloads, [](const auto& overload) {
          return !!overload->in_out_function;
        });
      } else if constexpr (D::kKind == Kind::ScalarFunction) {
        return absl::c_all_of(overloads, [](const auto& overload) {
          const auto stability = overload->GetStability();
          return stability == FunctionStability::CONSISTENT ||
                 (stability == FunctionStability::CONSISTENT_WITHIN_QUERY &&
                  overload->GetSignature().GetParameterCount() == 0);
        });
      } else {
        return D::kKind != Kind::PragmaFunction;
      }
    });
}

sdb::catalog::SearchPathPtr PathIn(const sdb::catalog::CatalogView& view,
                                   const sdb::catalog::SearchPath& caller,
                                   Oid database) {
  const auto& name = view.Get(database).header.name;
  auto path = std::make_shared<sdb::catalog::SearchPath>();
  path->entries.reserve(caller.entries.size());
  for (const auto& entry : caller.entries) {
    if (entry.place.empty() || entry.place == name) {
      path->entries.push_back({.schema = entry.schema, .type = entry.type});
    }
  }
  return path;
}

}  // namespace

BodyScope& RunsIn(Binder& binder, Oid place) {
  auto& running = *binder.Scope().runs_in;
  const auto& caller = running.lookup.Scope();
  if (place == 0 || place == caller.place) {
    return running;
  }
  auto*& known = running.bodies[place];
  if (known) {
    return *known;
  }
  auto names = caller;
  names.place = place;
  if (caller.path) {
    names.path = PathIn(binder.View(), *caller.path, place);
  }
  const auto inside = binder.Inside(running);
  known = &binder.NewScope(
    {binder.context, binder.View(), std::move(names), running.lookup.ActsAs()});
  return *known;
}

const RoleAccess& Binder::CheckAs() const {
  return scope->unchecked ? RoleAccess::System() : ActsAs();
}

const RoleAccess& Binder::ActsAs() const {
  return *scope->lookup.ActsAs().privileges;
}

const RoleAccess& Binder::Role() const {
  return *scope->lookup.ActsAs().current_user;
}

const RoleAccess& Binder::OwnerOf(const Object& object) {
  if (auto* uses = sdb::ConnectionContext::Get(context).Uses()) {
    uses->NoteOwner(View(), object);
  }
  const auto database =
    sdb::catalog::IsSession(object.header.oid)
      ? sdb::ConnectionContext::Get(context).Session().LoggedIn().database
      : View().PlaceOf(object);
  const auto* role = View().Role(View().OwnerOf(object), database);
  SDB_ASSERT(role);
  return *role;
}

BodyScope& Binder::NewScope(sdb::catalog::Lookup lookup) {
  const auto& acting = lookup.ActsAs();
  const auto& role = *acting.current_user;
  const bool is_session =
    &role == &sdb::ConnectionContext::Get(context).Role() || role.IsSystem();
  auto run = std::make_shared<const sdb::catalog::RunScope>(
    CastScope{}, lookup.Scope(), is_session ? Oid{0} : role.role, role.database,
    acting.security_definer);
  auto& created = NewBodyScope(std::move(lookup));
  created.runs_in = &created;
  created.run = std::move(run);
  return created;
}

BodyScope& Binder::NewBodyScope(sdb::catalog::Lookup lookup) {
  auto& created = global_binder_state->AddScope(std::move(lookup));
  created.runs_in = scope->runs_in;
  created.directory = scope->directory;
  created.server = scope->server;
  created.secrets = scope->secrets;
  created.unchecked = scope->unchecked;
  created.trusted = scope->trusted;
  created.restricted = scope->restricted;
  created.trigger_body = scope->trigger_body;
  return created;
}

BodyScope& Binder::ScopeAs(const RoleAccess& role) {
  auto names = scope->lookup.Scope();
  names.user_schema_role = role.role;
  return NewScope(
    {context,
     View(),
     std::move(names),
     {
       .lookups = &role,
       .privileges = &role,
       .current_user = &role,
       .security_definer = scope->lookup.ActsAs().security_definer,
     }});
}

BodyScope& Binder::ScopeOf(const Object& function) {
  if (sdb::catalog::IsBuiltin(function.header.oid)) {
    return *scope;
  }
  if (!scope->directory) {
    if (auto directory =
          sdb::ConnectionContext::Get(context).Transaction().DirectoryHolding(
            function)) {
      auto*& known = scope->bodies[function.header.oid];
      if (!known) {
        const auto inside = Inside(*scope);
        EnterDirectory(std::move(directory));
        known = &ScopeOf(function);
      }
      return *known;
    }
  }
  const auto place = View().PlaceOf(function);
  const auto inside = Inside(RunsIn(*this, place));
  auto*& known = scope->bodies[function.header.oid];
  if (known) {
    return *known;
  }
  const auto& definition = function.As<sdb::catalog::FunctionDefinition>();
  const auto& caller = scope->lookup.Scope();
  const bool elsewhere =
    place != 0 && caller.path &&
    absl::c_any_of(caller.path->entries,
                   [](const PathEntry& entry) { return !entry.place.empty(); });
  if (!definition.security_definer && !definition.search_path && !elsewhere) {
    known = scope;
    return *known;
  }

  auto names = caller;
  if (definition.search_path) {
    names.path = std::make_shared<const sdb::catalog::SearchPath>(
      sdb::catalog::ParseSearchPath(*definition.search_path));
  } else if (elsewhere) {
    names.path = PathIn(View(), *caller.path, place);
  }
  auto acting = scope->lookup.ActsAs();
  if (definition.security_definer) {
    names.session_objects = false;
    if (!acting.privileges->IsSystem()) {
      const auto& owner = OwnerOf(function);
      names.user_schema_role = owner.role;
      acting = {
        .lookups = &owner,
        .privileges = &owner,
        .current_user = &owner,
        .security_definer = true,
      };
    }
  }
  auto& created = NewScope({context, View(), std::move(names), acting});
  if (definition.security_definer) {
    created.secrets = sdb::catalog::SecretsOf::InstanceOnly;
  }
  known = &created;
  return created;
}

BodyScope& Binder::ScopeOf(const Object& body, Oid place,
                           const sdb::catalog::Acting& acting,
                           bool restricted) {
  auto names = scope->lookup.Scope();
  const bool is_builtin = sdb::catalog::IsBuiltin(body.header.oid);
  const bool is_session = sdb::catalog::IsSession(body.header.oid);
  if (!is_session) {
    const auto& schema = View().Get(View().SchemaOf(body)).header.name;
    auto path = std::make_shared<sdb::catalog::SearchPath>();
    path->entries.push_back({.schema = schema});
    if (!is_builtin && schema != sdb::catalog::kPublicSchema) {
      path->entries.push_back(
        {.schema = std::string{sdb::catalog::kPublicSchema}});
    }
    names.path = std::move(path);
    names.place = place;
    names.session_objects = false;
  }
  sdb::catalog::Lookup lookup{context, View(), std::move(names), acting};
  auto& created =
    restricted ? NewScope(std::move(lookup)) : NewBodyScope(std::move(lookup));
  if (!restricted) {
    created.runs_in = &RunsIn(*this, place);
  }
  created.restricted |= restricted;
  const auto* view = body.If<sdb::catalog::ViewDefinition>();
  if (!is_session && !is_builtin &&
      (view ? !view->security_invoker
            : acting.privileges != acting.current_user)) {
    created.secrets = sdb::catalog::SecretsOf::InstanceOnly;
  }
  return created;
}

void Binder::EnterTrigger(const Object& trigger) {
  cte_barrier = true;
  Enter(IsCreated(trigger)
          ? NewBodyScope(scope->lookup)
          : ScopeOf(trigger, View().PlaceOf(trigger), scope->lookup.ActsAs()));
  scope->trigger_body = true;
}

void Binder::EnterDirectory(
  std::shared_ptr<const sdb::catalog::InstanceDirectory> directory) {
  const auto& version = directory->Version();
  const auto& view =
    global_binder_state->views.emplace_back(version, version, version);
  const auto& outside = scope->runs_in->lookup;
  auto acting = outside.ActsAs();
  acting.lookups = &RoleAccess::System();
  acting.privileges = &RoleAccess::System();
  auto& created = NewScope({context, view, outside.Scope(), acting});
  created.directory = std::move(directory);
  Enter(created);
}

PrivilegeCheck Binder::CheckRight(const RoleAccess& role, const Object& object,
                                  AclMode use) {
  auto check = sdb::catalog::Check(View(), role, object, use);
  if (auto* uses =
        check ? sdb::ConnectionContext::Get(context).Uses() : nullptr) {
    uses->NoteRight(role, object, use);
  }
  return check;
}

PrivilegeCheck Binder::CheckRight(const RoleAccess& role,
                                  const Object& relation,
                                  std::span<const Oid> columns, AclMode use) {
  auto check = sdb::catalog::Check(View(), role, relation, columns, use);
  if (auto* uses =
        check ? sdb::ConnectionContext::Get(context).Uses() : nullptr) {
    uses->NoteRight(role, relation, columns, use);
  }
  return check;
}

void Binder::RefuseInRemoteView(std::string_view what) const {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
    ERR_MSG("a view of server \"", scope->server->header.name, "\" cannot ",
            what),
    ERR_DETAIL("Its text may read relations of its server and call builtin "
               "functions that read and change nothing."));
}

void Binder::Execute(const Object& function) {
  if (scope->server && !OnlyComputes(function)) {
    RefuseInRemoteView(
      absl::StrCat("call function \"", function.header.name, "\""));
  }
  if (scope->trusted || IsForEverybody(function) ||
      (scope->unchecked && !sdb::catalog::IsBuiltin(function.header.oid))) {
    return;
  }
  CheckRight(Role(), function, AclMode::Execute).Require();
}

void Binder::Call(const Object& routine, uint32_t node) {
  Execute(routine);
  if (auto recorder = GetRecorder()) {
    recorder->Found(node, routine);
  }
  if (IsCreated(routine) &&
      routine.As<sdb::catalog::FunctionDefinition>().result.empty()) {
    throw irs::ParameterNotResolved{};
  }
}

RelationChecks Binder::NewRelationChecks() {
  const auto& role = CheckAs();
  if (role.IsSystem() ||
      (role.superuser && !sdb::ConnectionContext::Get(context).Uses())) {
    return {};
  }
  return {&role, global_binder_state->relation_references++};
}

RelationChecks Binder::ReadChecks(const sdb::catalog::Relation& relation,
                                  RelationChecks checks) {
  if (!checks.role) {
    return {};
  }
  const auto* object = GrantedOn(View(), relation);
  if (!object || CheckRight(*checks.role, *object, AclMode::Select)) {
    return {};
  }
  return checks;
}

RelationChecks Binder::ReadChecks(const sdb::catalog::Relation& relation,
                                  TableRefUse use, AclMode target) {
  const auto* object = GrantedOn(View(), relation);
  if (!object) {
    return {};
  }
  if (use == TableRefUse::UTILITY_TARGET) {
    if (target != AclMode::NoRights) {
      CheckRight(ActsAs(), *object, target).Require();
    }
    return {};
  }
  const auto written = NewRelationChecks();
  if (!written.role) {
    return {};
  }
  if (target != AclMode::NoRights) {
    Deny(CheckRight(*written.role, *object, target), written);
  }
  const auto read = ReadChecks(relation, written);
  if (read.role && use == TableRefUse::READ) {
    const auto check =
      sdb::catalog::Check(View(), *read.role, *object, {}, AclMode::Select);
    if (!check) {
      Deny(check, read);
      return {};
    }
  }
  return read;
}

void Binder::Deny(const PrivilegeCheck& check, const RelationChecks& checks) {
  auto& state = *global_binder_state;
  if (!check &&
      (state.relation_check || checks.reference < state.denied_reference)) {
    state.relation_check = check;
    state.denied_reference = checks.reference;
  }
}

void Binder::RequireColumns(const WriteTarget& target, AclMode use,
                            std::span<const uint32_t> columns) {
  if (!target.checks.role) {
    return;
  }
  const auto* object = GrantedOn(View(), target.relation);
  if (!object) {
    return;
  }
  std::vector<Oid> oids;
  oids.reserve(columns.size());
  for (const auto column : columns) {
    oids.push_back(target.columns[column].oid);
  }
  Deny(CheckRight(*target.checks.role, *object, oids, use), target.checks);
}

void Binder::RequireIndexCalls(
  const WriteTarget& target,
  optional_ptr<const std::vector<PhysicalIndex>> changed) {
  const auto* local =
    std::get_if<sdb::catalog::LocalRelation>(&target.relation);
  if (!target.checks.role || !local || local->directory) {
    return;
  }
  const auto is_changed = [&](Oid column) {
    return absl::c_any_of(*changed, [&](PhysicalIndex index) {
      return target.columns[target.rows[index.index]].oid == column;
    });
  };
  local->version->ForEachIndex(
    local->object->header.oid, [&](const Object& object) {
      const auto& index = object.As<sdb::catalog::IndexDefinition>();
      if (changed && !ReadsAny(index, is_changed)) {
        return;
      }
      for (const auto oid : index.used) {
        const auto& used = View().Find(oid);
        if (used && used->header.kind == Kind::Function) {
          Deny(CheckRight(*target.checks.role, *used, AclMode::Execute),
               target.checks);
        }
      }
    });
}

void Binder::CheckRowRead(const Binding& binding) {
  if (!binding.checks.role) {
    return;
  }
  std::vector<Oid> columns;
  columns.reserve(binding.GetColumnCount());
  for (column_t i = 0; i < binding.GetColumnCount(); ++i) {
    if (!binding.IsHidden(i)) {
      columns.push_back(binding.SourceOf(i).column);
    }
  }
  Deny(
    CheckRight(*binding.checks.role, *GrantedOn(View(), *binding.GetRelation()),
               columns, AclMode::Select),
    binding.checks);
}

void Binder::CheckColumnRead(const Binding& binding, column_t column,
                             const ColumnRefExpression& written) {
  NoteRead(binding, column, written, written.fields);
  if (!binding.checks.role || written.asks_presence) {
    return;
  }
  const auto& relation = *GrantedOn(View(), *binding.GetRelation());
  if (column >= VIRTUAL_COLUMN_START) {
    Deny(CheckRight(*binding.checks.role, relation, AclMode::Select),
         binding.checks);
    return;
  }
  const auto oid = binding.SourceOf(column).column;
  Deny(CheckRight(*binding.checks.role, relation, {&oid, 1}, AclMode::Select),
       binding.checks);
}

void Binder::NoteRead(const Binding& binding, column_t column) {
  auto recorder = GetRecorder();
  if (!recorder) {
    return;
  }
  if (column >= VIRTUAL_COLUMN_START) {
    const auto& virtual_column =
      downCast<TableBinding>(binding).virtual_columns.at(column);
    recorder->ReadVirtual(binding.node, virtual_column.name,
                          virtual_column.type);
    return;
  }
  const auto read = [&](column_t position) {
    if (const auto source = binding.SourceOf(position); source.node != 0) {
      recorder->Read(source.node, source.position);
    }
  };
  read(column);
  if (binding.IsRepeated(column)) {
    const auto name = binding.NameInTree(column);
    for (column_t i = 0; i < column; ++i) {
      if (binding.NameInTree(i) == name) {
        read(i);
      }
    }
  }
}

void Binder::NoteRead(const Binding& binding, column_t column,
                      const ColumnRefExpression& written, uint32_t fields) {
  auto recorder = GetRecorder();
  if (!recorder || written.node == 0) {
    return;
  }
  NoteRead(binding, column);
  const auto* relation = binding.GetRelation();
  if (!relation || column >= VIRTUAL_COLUMN_START) {
    return;
  }
  const auto* local = std::get_if<sdb::catalog::LocalRelation>(relation);
  recorder->Column(
    written.node,
    local && !local->directory ? binding.SourceOf(column).column : 0, fields);
}

void Binder::NotePositions(const Binding& binding, idx_t count) {
  if (!GetRecorder()) {
    return;
  }
  for (idx_t i = 0; count != 0 && i < binding.GetColumnCount(); ++i) {
    if (!binding.IsHidden(i)) {
      NoteRead(binding, i);
      --count;
    }
  }
}

void Binder::NotePositions(std::span<const ColumnSource> sources, idx_t count) {
  auto recorder = GetRecorder();
  if (!recorder) {
    return;
  }
  for (const auto& source : sources) {
    if (count == 0) {
      return;
    }
    if (!source.key.StartsWith(kHiddenColumn)) {
      if (source.node != 0) {
        recorder->Read(source.node, source.position);
      }
      --count;
    }
  }
}

void Binder::NoteStar(const Binding& binding) {
  if (auto recorder = GetRecorder()) {
    recorder->Star(binding.node);
  }
}

void Binder::NoteStar(const ParsedExpression& star, const LogicalType& value) {
  auto recorder = GetRecorder();
  if (recorder && star.node != 0 && value.id() == LogicalTypeId::STRUCT) {
    recorder->StarOfValue(star.node, value,
                          sdb::catalog::ColumnsOfRow(View(), value));
  }
}

void Binder::CheckPrivileges() {
  global_binder_state->relation_check.Require();
}

}  // namespace duckdb
