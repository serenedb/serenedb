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

#include "catalog/statement/create.h"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <iresearch/common/types.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <ranges>
#include <utility>

#include "catalog/builtin.h"
#include "catalog/definition.h"
#include "catalog/dependents.h"
#include "catalog/names.h"
#include "catalog/references.h"
#include "catalog/rights.h"
#include "catalog/search_path.h"
#include "catalog/session.h"
#include "catalog/statement/describe.h"
#include "catalog/statement/drop.h"
#include "catalog/statement/role.h"
#include "catalog/statement/table.h"

namespace sdb::catalog {
namespace {

const Object* PlaceOver(const Change& change, Oid parent) {
  const auto* holder = change.Find(parent);
  while (holder && !IsPlace(holder->header.kind)) {
    holder = change.Find(holder->header.parent);
  }
  return holder;
}

void CheckOwner(const Change& change, const Header& header, bool given) {
  if (!given) {
    const auto& role = change.Role();
    if (role.IsNobody()) {
      ThrowRoleDropped(change.Context().Session().CurrentRole());
    }
    const auto* place =
      PlaceOver(change, IsOfInstance(header) ? change.Names().Scope().place
                                             : header.parent);
    if (place && change.View().Roles().In(role, place->header.oid).IsNobody()) {
      PrivilegeCheck{PrivilegeCheck::Denial::Privilege, place}.Require();
    }
  }
  RequireMayOwn(header.owner, header);
}

const Object* UserOf(const CatalogView& view, const Object& old,
                     const Broken& broken) {
  const Object* user = nullptr;
  view.ForEachReference(broken.referenced, [&](const ReferenceKey& key) {
    if (user || key.object == old.header.oid) {
      return;
    }
    if (const auto& object = view.Get(key.object);
        Breaks(broken, object, key.part)) {
      user = &object;
    }
  });
  return user;
}

void CheckFunction(Change& change, const Object& old, const Object& created) {
  using How = Broken::How;
  const auto& before = old.As<FunctionDefinition>();
  if (before.type != created.As<FunctionDefinition>().type) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
      ERR_MSG("cannot change routine kind"),
      ERR_DETAIL("\"", old.header.name, "\" is a ", NounOf(old), "."));
  }
  for (const auto& broken : BrokenBy(old, created)) {
    const auto* user = UserOf(change.View(), old, broken);
    if (!user) {
      continue;
    }
    if (broken.how == How::IndexedResult) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
        ERR_MSG("cannot replace ", Describe(change.Names(), old),
                " because other objects depend on it"),
        ERR_DETAIL(DescribeDependent(change.Names(), *user), " depends on ",
                   Describe(change.Names(), old)));
    }
    if (broken.how == How::Macro) {
      change.BindUsersAgain(
        old, absl::StrCat("cannot replace ", Describe(change.Names(), old)));
      continue;
    }
    const auto refused = [&] -> std::string {
      switch (broken.how) {
        case How::ParameterName:
          return absl::StrCat("cannot change name of input parameter \"",
                              before.parameters[broken.parameter].name, "\"");
        case How::ParameterDefault:
          return "cannot remove parameter defaults from existing function";
        default:
          return "cannot change return type of existing function";
      }
    }();
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
                    ERR_MSG(refused),
                    ERR_HINT("Use DROP ", absl::AsciiStrToUpper(NounOf(old)),
                             " ", SignatureOf(change.Names(), old), " first."));
  }
}

void DropFormerParts(Change& change, const Object& old,
                     const TableDefinition& after) {
  const auto& view = change.View();
  const auto& before = old.As<TableDefinition>();
  const auto oid = old.header.oid;
  std::vector<Dropped> targets;
  for (const auto& column : before.columns) {
    if (!ColumnOf(after, column.oid)) {
      targets.emplace_back(&old, column.oid);
    }
  }
  for (const auto& constraint : before.constraints) {
    targets.emplace_back(&old, constraint.oid);
  }
  view.ForEachReference(oid, [&](const ReferenceKey& key) {
    const auto& user = view.Get(key.object);
    const auto* sequence = user.If<SequenceDefinition>();
    if (sequence ? sequence->table == oid
                 : user.header.parent == oid &&
                     (key.kind == Kind::Index || key.kind == Kind::Trigger)) {
      targets.emplace_back(&user);
    }
  });
  DropReplaced(change, old, targets);
}

Header ReplaceTable(Change& change, const Object& old,
                    const TableDefinition& after) {
  DropFormerParts(change, old, after);
  auto header = old.header;
  header.comment.clear();
  std::erase_if(header.parts, [&](const Part& part) {
    return part.grants.empty() || !ColumnOf(after, part.oid);
  });
  for (auto& part : header.parts) {
    part.comment.clear();
  }
  change.ReplaceRows(old.header.oid);
  change.BindUsersAgain(
    old, absl::StrCat("cannot replace ", Describe(change.Names(), old)));
  return header;
}

Header InPlaceOf(Change& change, const Object& old, const Object& created) {
  if (absl::c_any_of(UsesOf(created), [&](const Use& use) {
        return use.referenced == old.header.oid;
      })) {
    ThrowMemberOfItself(change.Names(), old);
  }
  const Dropped target{&old};
  DropReplaced(change, old, {&target, 1});
  auto header = created.header;
  if (header.kind != Kind::Schema) {
    if (header.owner != 0) {
      header.owner = change.View().OwnerOf(old);
    }
    header.grants = old.header.grants;
    header.grants_given = old.header.grants_given;
  }
  return header;
}

Oid HolderOf(const Change& change, const Object& created) {
  const auto& view = change.View();
  const auto names = NamesOf(created, view.SchemaOf(created));
  return view.VersionOf(created.header.oid).Find(names.front().key);
}

void CheckRowType(const Change& change, const Object& old,
                  const Object& created) {
  if (absl::c_any_of(BrokenBy(old, created), [](const Broken& broken) {
        return broken.how == Broken::How::RowType;
      })) {
    RefuseUsedRowType(change, old);
  }
}

Object Replacement(Change& change, const Object& old, Object created) {
  switch (created.header.kind) {
    case Kind::Table:
      CheckRowType(change, old, created);
      created.header = ReplaceTable(change, old, created.As<TableDefinition>());
      break;
    case Kind::Function:
      CheckFunction(change, old, created);
      created.header = old.header;
      break;
    case Kind::View:
      CheckRowType(change, old, created);
      [[fallthrough]];
    case Kind::Server:
      created.header = old.header;
      break;
    case Kind::Secret:
      created.header = old.header;
      return created;
    default:
      created.header = InPlaceOf(change, old, created);
      return created;
  }
  created.running = old.running;
  return created;
}

}  // namespace

const Object* NameHolder(const Change& change, const Object& created) {
  const auto& header = created.header;
  const auto* holder = change.View().Holding(HolderOf(change, created)).get();
  return holder || header.kind != Kind::Schema
           ? holder
           : Builtins::Get().Find(NameSet::Schemas, header.name);
}

const Object* ReplacedBy(const Change& change, const Object& created) {
  const auto oid = HolderOf(change, created);
  const auto* old = change.View().Holding(oid).get();
  if (!old) {
    return nullptr;
  }
  const auto kind = created.header.kind;
  if (old->header.oid != oid || old->header.kind != kind) {
    const auto noun = RightsOf(kind).noun;
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                    ERR_MSG("\"", created.header.name, "\" is not ",
                            noun == "index" ? "an " : "a ", noun));
  }
  Check(change.View(), change.Role(), *old, AclMode::Own).Require();
  return old;
}

std::string AlreadyExists(const Object& holder, std::string_view name) {
  const auto kind = holder.header.kind;
  return absl::StrCat(IsRelation(kind) ? "relation" : NounOf(holder), " \"",
                      name, "\" already exists",
                      kind == Kind::Function ? " with same argument types" : "",
                      ", skipping");
}

const Object* Create(Change& change, NewObject created) {
  auto& object = created.object;
  MakeTemporarySchema(change, object.header.parent);
  switch (created.on_conflict) {
    case duckdb::OnCreateConflict::IGNORE_ON_CONFLICT:
      if (const auto* holder = NameHolder(change, object)) {
        change.Notice(AlreadyExists(*holder, object.header.name));
        return nullptr;
      }
      break;
    case duckdb::OnCreateConflict::REPLACE_ON_CONFLICT: {
      const auto* old = ReplacedBy(change, object);
      const auto kind = object.header.kind;
      if ((kind == Kind::Table || kind == Kind::View ||
           kind == Kind::Function) &&
          (old ? old->definition : nullptr) != created.before) {
        ThrowConcurrentUpdate(object.header.name);
      }
      if (old) {
        object = Replacement(change, *old, std::move(object));
      }
      break;
    }
    case duckdb::OnCreateConflict::ERROR_ON_CONFLICT:
      break;
  }
  const auto& put = change.PutNamed(std::move(object));
  for (auto& together : created.together) {
    MakeTemporarySchema(change, together.header.parent);
    change.PutNamed(std::move(together));
  }
  if (!created.notice.empty()) {
    change.Notice(created.notice);
  }
  return &put;
}

void MakeTemporarySchema(Change& change, Oid& schema) {
  if (!IsSession(schema) || change.Find(schema)) {
    return;
  }
  if (const auto existing = change.After().TemporarySchema()) {
    schema = existing;
    return;
  }
  auto definition = std::make_shared<SchemaDefinition>();
  definition->temporary_in = change.Context().Session().LoggedIn().database;
  change.Put({
    .header = {.oid = schema,
               .owner = kBootstrapRole,
               .kind = Kind::Schema,
               .name = std::string{kTemporarySchema}},
    .definition = std::move(definition),
  });
}

Header NewHeader(const Change& change, Kind kind, Oid oid, Oid parent,
                 std::string name, Oid owner) {
  Header header{
    .oid = oid,
    .parent = parent,
    .owner = owner != 0 ? owner : change.Role().role,
    .kind = kind,
    .name = std::move(name),
  };
  if (kind == Kind::Index || kind == Kind::Trigger || kind == Kind::Role) {
    header.owner = 0;
    return header;
  }
  CheckOwner(change, header, owner != 0);
  if (auto grants = DefaultGrants(change.View(), kind, header.owner, parent)) {
    header.grants = *std::move(grants);
    header.grants_given = true;
  }
  return header;
}

}  // namespace sdb::catalog
