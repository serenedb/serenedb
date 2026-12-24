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
#include <variant>
#include <vector>

#include "catalog/builtin.h"
#include "catalog/definition.h"
#include "catalog/plan_uses.h"
#include "catalog/references.h"
#include "catalog/search_path.h"
#include "iresearch/main/client_context.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/definition_recorder.hpp"
#include "iresearch/planner/table_binding.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/dispatch.hpp"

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

const RoleAccess& Binder::CheckAs() const {
  return scope->unchecked ? RoleAccess::System() : ActsAs();
}

const RoleAccess& Binder::ActsAs() const {
  return *scope->lookup.ActsAs().privileges;
}

const RoleAccess& Binder::Role() const {
  return *scope->lookup.ActsAs().current_user;
}

Oid Binder::BoundRole() const { return scope->run ? scope->run->role : 0; }

const RoleAccess& Binder::OwnerOf(const Object& object) {
  if (context.uses) {
    context.uses->NoteOwner(View(), object);
  }
  const auto* role =
    View().Role(View().OwnerOf(object), View().PlaceOf(object));
  SDB_ASSERT(role);
  return *role;
}

BodyScope& Binder::NewScope(sdb::catalog::Lookup lookup) {
  const auto& acting = lookup.ActsAs();
  const auto& role = *acting.current_user;
  auto run = std::make_shared<const sdb::catalog::RunScope>(
    lookup.Scope(),
    &role == &context.Role() || role.IsSystem() ? Oid{0} : role.role,
    acting.security_definer);
  auto& created = global_binder_state->scopes.emplace_back(std::move(lookup));
  created.run = std::move(run);
  created.directory = scope->directory;
  created.secrets = scope->secrets;
  created.unchecked = scope->unchecked;
  created.restricted = scope->restricted;
  created.trigger_body = scope->trigger_body;
  return created;
}

BodyScope& Binder::ScopeAs(const RoleAccess& role) {
  auto names = scope->lookup.Scope();
  names.user_schema_role = role.role;
  return NewScope({context,
                   View(),
                   std::move(names),
                   {
                     .lookups = &role,
                     .privileges = &role,
                     .current_user = &role,
                     .security_definer =
                       scope->lookup.ActsAs().security_definer,
                   }});
}

BodyScope& Binder::ScopeOf(const Object& function) {
  const auto& acting = scope->lookup.ActsAs();
  if (sdb::catalog::IsBuiltin(function.header.oid) ||
      acting.privileges->IsSystem()) {
    return *scope;
  }
  auto*& known = scope->bodies[function.header.oid];
  if (known) {
    return *known;
  }
  const auto& definition = function.As<sdb::catalog::FunctionDefinition>();
  const auto& caller = scope->lookup.Scope();
  const auto place = View().PlaceOf(function);
  const bool here = place == 0 || place == caller.place;
  const auto elsewhere = [&] {
    return caller.path &&
           absl::c_any_of(caller.path->entries, [](const PathEntry& entry) {
             return !entry.place.empty();
           });
  };
  if (!definition.security_definer && !definition.search_path && here &&
      acting.privileges == acting.current_user &&
      acting.lookups == acting.current_user && !elsewhere()) {
    known = scope;
    return *known;
  }

  const auto& role =
    definition.security_definer ? OwnerOf(function) : *acting.current_user;
  auto names = caller;
  names.user_schema_role = role.role;
  if (place != 0) {
    names.place = place;
  }
  if (definition.search_path) {
    names.path = std::make_shared<const sdb::catalog::SearchPath>(
      sdb::catalog::ParseSearchPath(*definition.search_path));
  } else if (caller.path && place != 0) {
    names.path = PathIn(View(), *caller.path, place);
  }
  if (definition.security_definer) {
    names.session_objects = false;
  }
  auto& created = NewScope({context,
                            View(),
                            std::move(names),
                            {
                              .lookups = &role,
                              .privileges = &role,
                              .current_user = &role,
                              .security_definer = acting.security_definer ||
                                                  definition.security_definer,
                            }});
  if (definition.security_definer) {
    created.secrets = sdb::catalog::SecretsOf::InstanceOnly;
  }
  known = &created;
  return created;
}

BodyScope& Binder::ScopeOf(const Object& body, Oid place,
                           const sdb::catalog::Acting& acting) {
  auto names = scope->lookup.Scope();
  if (!sdb::catalog::IsSession(body.header.oid)) {
    auto path = std::make_shared<sdb::catalog::SearchPath>();
    if (!sdb::catalog::IsBuiltin(body.header.oid)) {
      const auto& schema = View().Get(View().SchemaOf(body)).header.name;
      path->entries.push_back({.schema = schema});
      if (schema != sdb::catalog::kPublicSchema) {
        path->entries.push_back(
          {.schema = std::string{sdb::catalog::kPublicSchema}});
      }
    }
    names.path = std::move(path);
    names.place = place;
    names.session_objects = false;
  }
  auto& created = NewScope({context, View(), std::move(names), acting});
  if (acting.privileges != acting.current_user &&
      !sdb::catalog::IsSession(body.header.oid)) {
    created.secrets = sdb::catalog::SecretsOf::InstanceOnly;
  }
  return created;
}

void Binder::EnterTrigger(const Object& trigger) {
  auto& body =
    ScopeOf(trigger, View().PlaceOf(trigger), scope->lookup.ActsAs());
  body.trigger_body = true;
  cte_barrier = true;
  Enter(body);
}

void Binder::EnterDirectory(
  std::shared_ptr<const sdb::catalog::InstanceDirectory> directory) {
  const auto& version = directory->Version();
  const auto& view =
    global_binder_state->views.emplace_back(version, version, version);
  const auto& outside = scope->lookup;
  auto& created =
    NewScope({context, view, outside.Scope(), outside.ActsAs()});
  created.directory = std::move(directory);
  Enter(created);
}

PrivilegeCheck Binder::CheckRight(const RoleAccess& role, const Object& object,
                                  AclMode use) {
  auto check = sdb::catalog::Check(View(), role, object, use);
  if (check && context.uses) {
    context.uses->NoteRight(role, object, use);
  }
  return check;
}

PrivilegeCheck Binder::CheckRight(const RoleAccess& role,
                                  const Object& relation,
                                  std::span<const Oid> columns, AclMode use) {
  auto check = sdb::catalog::Check(View(), role, relation, columns, use);
  if (check && context.uses) {
    context.uses->NoteRight(role, relation, columns, use);
  }
  return check;
}

void Binder::Execute(const Object& function) {
  if (IsForEverybody(function) ||
      (scope->unchecked && !sdb::catalog::IsBuiltin(function.header.oid))) {
    return;
  }
  CheckRight(Role(), function, AclMode::Execute).Require();
}

RelationChecks Binder::NewRelationChecks() {
  const auto& role = CheckAs();
  if (role.IsSystem() || (role.superuser && !context.uses)) {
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

void Binder::RequireCalls(
  const WriteTarget& target,
  optional_ptr<const std::vector<PhysicalIndex>> changed) {
  const auto* local =
    std::get_if<sdb::catalog::LocalRelation>(&target.relation);
  if (!target.checks.role || !local || local->directory) {
    return;
  }
  const auto require = [&](std::span<const Oid> used) {
    for (const auto oid : used) {
      const auto& object = View().Find(oid);
      if (object && object->header.kind == Kind::Function) {
        Deny(CheckRight(*target.checks.role, *object, AclMode::Execute),
             target.checks);
      }
    }
  };
  const auto& table = *target.Definition();
  for (const auto& column : table.columns) {
    if (column.content == sdb::catalog::Column::Content::Virtual) {
      require(sdb::catalog::UsesOf(*column.value));
    }
  }
  for (const auto& constraint : table.constraints) {
    if (constraint.check) {
      require(sdb::catalog::UsesOf(*constraint.check));
    }
  }
  const auto is_changed = [&](Oid column) {
    return absl::c_any_of(*changed, [&](PhysicalIndex index) {
      return target.columns[target.rows[index.index]].oid == column;
    });
  };
  local->version->ForEachIndex(
    local->object->header.oid, [&](const Object& object) {
      const auto& index = object.As<sdb::catalog::IndexDefinition>();
      if (!changed || ReadsAny(index, is_changed)) {
        require(index.used);
      }
    });
}

void Binder::CheckColumnRead(const Binding& binding, column_t column,
                             const ColumnRefExpression& written) {
  NoteRead(binding, column, written, written.column_part);
  if (!binding.checks.role) {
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
      binding.Cast<TableBinding>().virtual_columns.at(column);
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
                      const ColumnRefExpression& written, uint32_t part) {
  auto recorder = GetRecorder();
  if (!recorder || written.node == 0) {
    return;
  }
  NoteRead(binding, column);
  if (binding.GetRelation() && column < VIRTUAL_COLUMN_START) {
    recorder->Column(written.node, binding.SourceOf(column).column, part);
  }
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

void Binder::NotePositions(std::span<const ColumnSource> sources,
                           idx_t count) {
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

void Binder::CheckPrivileges() {
  global_binder_state->relation_check.Require();
}

}  // namespace duckdb
