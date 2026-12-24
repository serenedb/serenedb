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

#include "catalog/definition.h"
#include "catalog/names.h"
#include "catalog/print.h"
#include "catalog/references.h"
#include "catalog/rights.h"
#include "catalog/search_path.h"
#include "catalog/statement/describe.h"
#include "catalog/statement/drop.h"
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
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                      ERR_MSG("the current role does not exist"),
                      ERR_DETAIL("It seems to have just been dropped."));
    }
    const auto* place = PlaceOver(
      change,
      IsOfInstance(header) ? change.Names().Scope().place : header.parent);
    if (place && change.View().Roles().In(role, place->header.oid).IsNobody()) {
      PrivilegeCheck{PrivilegeCheck::Denial::Privilege, place}.Require();
    }
  }
  RequireMayOwn(header.owner, header);
}

void CheckView(const Lookup& names, const ViewDefinition& before,
               const ViewDefinition& after) {
  if (after.columns.size() < before.columns.size()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TABLE_DEFINITION),
                    ERR_MSG("cannot drop columns from view"));
  }
  const Printer printer{names.View(), names.Scope().place};
  for (const auto& [old, now] : std::views::zip(before.columns, after.columns)) {
    if (old.name != now.name) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_TABLE_DEFINITION),
        ERR_MSG("cannot change name of view column \"", old.name, "\" to \"",
                now.name, "\""));
    }
    if (old.type != now.type) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_TABLE_DEFINITION),
        ERR_MSG("cannot change data type of view column \"", old.name,
                "\" from ", printer.Type(old.type), " to ",
                printer.Type(now.type)));
    }
  }
}

bool SameTypes(const FunctionDefinition& a, const FunctionDefinition& b) {
  return a.returns_set == b.returns_set &&
         absl::c_equal(a.result, b.result,
                       [](const ResultColumn& x, const ResultColumn& y) {
                         return x.type == y.type && x.name == y.name;
                       });
}

void CheckFunction(Change& change, const Object& old,
                   const FunctionDefinition& after) {
  using Type = FunctionDefinition::Type;
  const auto& before = old.As<FunctionDefinition>();
  if (before.type != after.type) {
    const auto noun = before.type == Type::Function    ? "function"
                      : before.type == Type::Procedure ? "procedure"
                                                       : "macro";
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE), ERR_MSG("cannot change routine kind"),
      ERR_DETAIL("\"", old.header.name, "\" is a ", noun, "."));
  }
  const auto& view = change.View();
  bool used = false;
  view.ForEachReference(old.header.oid, [&](const ReferenceKey& key) {
    used = true;
    if (key.kind == Kind::Index) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
        ERR_MSG("cannot replace ", Describe(change.Names(), old),
                " because other objects depend on it"),
        ERR_DETAIL(Describe(change.Names(), view.Get(key.object)),
                   " depends on ", Describe(change.Names(), old)));
    }
  });
  if (!used) {
    return;
  }
  if (before.type == Type::ScalarMacro || before.type == Type::TableMacro) {
    change.BindUsersAgain(
      old, absl::StrCat("cannot replace ", Describe(change.Names(), old)));
    return;
  }
  const auto drop_first = absl::StrCat(
    "Use DROP ", absl::AsciiStrToUpper(NounOf(old)), " ",
    Printer{view, view.PlaceOf(old)}.Signature(old), " first.");
  if (!SameTypes(before, after)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
      ERR_MSG("cannot change return type of existing function"),
      ERR_HINT(drop_first));
  }
  for (const auto& [was, now] :
       std::views::zip(before.parameters, after.parameters)) {
    if (!was.name.empty() && was.name != now.name) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
        ERR_MSG("cannot change name of input parameter \"", was.name, "\""),
        ERR_HINT(drop_first));
    }
    if (was.default_value && !now.default_value) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
        ERR_MSG("cannot remove parameter defaults from existing function"),
        ERR_HINT(drop_first));
    }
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
                 : user.header.parent == oid && (key.kind == Kind::Index ||
                                                 key.kind == Kind::Trigger)) {
      targets.emplace_back(&user);
    }
  });
  DropReplaced(change, old, targets);
}

Header ReplaceTable(Change& change, const Object& old,
                    const TableDefinition& after) {
  RefuseUsedRowType(change, old);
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

Header InPlaceOf(Change& change, const Object& old, Header header) {
  const Dropped target{&old};
  DropReplaced(change, old, {&target, 1});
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

Object Replacement(Change& change, const Object& old, Object created) {
  switch (created.header.kind) {
    case Kind::Table:
      created.header =
        ReplaceTable(change, old, created.As<TableDefinition>());
      break;
    case Kind::View:
      CheckView(change.Names(), old.As<ViewDefinition>(),
                created.As<ViewDefinition>());
      created.header = old.header;
      break;
    case Kind::Function:
      CheckFunction(change, old, created.As<FunctionDefinition>());
      created.header = old.header;
      break;
    case Kind::Secret:
      created.header = old.header;
      return created;
    case Kind::Server:
      created.header = old.header;
      break;
    default:
      created.header = InPlaceOf(change, old, std::move(created.header));
      return created;
  }
  created.running = old.running;
  return created;
}

}  // namespace

const Object* NameHolder(const Change& change, const Object& created) {
  return change.View().Holding(HolderOf(change, created)).get();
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
      if ((kind == Kind::Table || kind == Kind::View) &&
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
  change.Put({
    .header = {.oid = schema,
               .owner = change.Role().role,
               .kind = Kind::Schema,
               .name = std::string{kTemporarySchema}},
    .definition = std::make_shared<const SchemaDefinition>(),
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
  if (auto grants =
        DefaultGrants(change.View(), kind, header.owner, parent)) {
    header.grants = *std::move(grants);
    header.grants_given = true;
  }
  return header;
}

}  // namespace sdb::catalog
