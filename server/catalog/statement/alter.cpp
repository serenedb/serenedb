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

#include "catalog/statement/alter.h"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <memory>
#include <utility>

#include "catalog/names.h"
#include "catalog/print.h"
#include "catalog/rights.h"
#include "catalog/source.h"
#include "catalog/statement/describe.h"

namespace sdb::catalog {
namespace {

const SequenceDefinition* AsOwnedSequence(const Object& object) {
  const auto* sequence = object.If<SequenceDefinition>();
  return sequence && sequence->table != 0 ? sequence : nullptr;
}

std::string LinkedToTable(const CatalogView& view, const Object& sequence) {
  const auto table = sequence.As<SequenceDefinition>().table;
  return absl::StrCat("Sequence \"", sequence.header.name,
                      "\" is linked to table \"", view.Get(table).header.name,
                      "\".");
}

[[noreturn]] void ThrowTakenInSchema(const CatalogView& view,
                                     const Object& object,
                                     const ObjectName& name,
                                     const Object& schema) {
  const auto in = absl::StrCat(" already exists in schema \"",
                               schema.header.name, "\"");
  switch (name.key.set) {
    case NameSet::Relations:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_TABLE),
                      ERR_MSG("relation \"", name.key.name, "\"", in));
    case NameSet::Functions:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DUPLICATE_FUNCTION),
        ERR_MSG("function ", object.header.name, "(",
                Printer{view, view.PlaceOf(object)}.ArgumentTypes(object), ")",
                in));
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DUPLICATE_OBJECT),
        ERR_MSG(name.key.set == NameSet::Types ? "type" : NounOf(object), " \"",
                name.key.name, "\"", in));
  }
}

void CheckNamesIn(const Change& change, const Object& object,
                  const Object& schema) {
  const auto& view = change.View();
  auto moved = object;
  if (object.header.parent == view.SchemaOf(object)) {
    moved.header.parent = schema.header.oid;
  }
  const auto& version = view.VersionOf(schema.header.oid);
  for (const auto& name : NamesOf(moved, schema.header.oid)) {
    if (version.Find(name.key) != 0) {
      ThrowTakenInSchema(view, object, name, schema);
    }
  }
}

void RefuseOwnName(const CatalogView& view, Object another) {
  another.header.oid ^= 1;
  CheckNewNames(view, another);
}

void Reown(Header& header, Oid before, Oid after) {
  ReplaceOwner(header.grants, before, after);
  for (auto& part : header.parts) {
    ReplaceOwner(part.grants, before, after);
  }
}

}  // namespace

std::vector<const Object*> OwnedSequences(const Change& change,
                                          const Object& table) {
  std::vector<const Object*> sequences;
  const auto oid = table.header.oid;
  change.View().VersionOf(oid).ForEachReference(
    oid, Kind::Sequence, [&](const ReferenceKey& key) {
      const auto* sequence = change.Find(key.object);
      if (sequence && sequence->As<SequenceDefinition>().table == oid &&
          !absl::c_linear_search(sequences, sequence)) {
        sequences.push_back(sequence);
      }
    });
  return sequences;
}

const Object* RefreshJobOf(const Change& change, const Object& index) {
  const Object* job = nullptr;
  const auto oid = index.header.oid;
  change.View().VersionOf(oid).ForEachReference(
    oid, Kind::Job,
    [&](const ReferenceKey& key) { job = change.Find(key.object); });
  return job;
}

void Rename(Change& change, const Object& object, std::string new_name) {
  const auto& view = change.View();
  const auto set = SetOf(object.header.kind);
  auto renamed = object;
  renamed.header.name = std::move(new_name);
  if (set == NameSet::Functions || set == NameSet::Dictionaries) {
    CheckNamesIn(change, renamed, view.Get(view.SchemaOf(object)));
  } else if (renamed.header.name == object.header.name) {
    RefuseOwnName(view, object);
  }
  change.PutNamed(std::move(renamed));
}

void SetSchema(Change& change, const Object& object, const Object& schema) {
  const auto& view = change.View();
  const auto from = view.SchemaOf(object);
  const auto to = schema.header.oid;
  if (from == to) {
    return;
  }
  if (AsOwnedSequence(object)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("cannot move an owned sequence into another schema"),
      ERR_DETAIL(LinkedToTable(view, object)));
  }
  SDB_ASSERT(view.Get(from).header.parent == schema.header.parent);
  std::vector<const Object*> moving;
  if (object.header.kind == Kind::Table || object.header.kind == Kind::View) {
    const auto oid = object.header.oid;
    moving = OwnedSequences(change, object);
    view.VersionOf(oid).ForEachIndex(oid, [&](const Object& index) {
      CheckNamesIn(change, index, schema);
      if (const auto* job = RefreshJobOf(change, index)) {
        moving.push_back(job);
      }
    });
  }
  moving.push_back(&object);
  for (const auto* moved : moving) {
    CheckNamesIn(change, *moved, schema);
  }
  for (const auto* moved : moving) {
    auto header = moved->header;
    header.parent = to;
    change.Put(*moved, std::move(header));
  }
}

void RequirePassword(const RoleAccess& role, bool password_required) {
  if (!password_required && !role.superuser) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
      ERR_MSG("password_required=false is superuser-only"),
      ERR_HINT("Subscriptions with the password_required option set to false "
               "may only be created or modified by the superuser."));
  }
}

void CheckNewOwner(const Change& change, const Object& object,
                   const Object& owner) {
  const auto& view = change.View();
  const auto& role = view.Roles().In(change.Role(), view.PlaceOf(object));
  RequireMayOwn(owner.header.oid, object.header);
  if (object.header.kind == Kind::Server) {
    CheckServer(object, *view.Role(owner.header.oid, 0));
  }
  if (role.superuser) {
    return;
  }
  if (const auto* subscription = object.If<SubscriptionDefinition>()) {
    RequirePassword(role, subscription->password_required);
  }
  Check(view, role, owner, AclMode::SetRole).Require();
  const auto new_owner = [&](Oid place) -> const RoleAccess& {
    return *view.Role(owner.header.oid, place);
  };
  switch (object.header.kind) {
    case Kind::Database:
      Check(role, StatementRule::AlterDatabaseOwner).Require();
      return;
    case Kind::Server:
      Check(view, new_owner(0),
            view.Get(object.As<ServerDefinition>().wrapper), AclMode::Usage)
        .Require();
      return;
    case Kind::Schema:
    case Kind::Subscription:
      Check(view, role, view.Get(object.header.parent), AclMode::Create)
        .Require();
      return;
    case Kind::Tablespace:
    case Kind::Secret:
      return;
    default: {
      const auto& schema = view.Get(view.SchemaOf(object));
      Check(view, new_owner(schema.header.parent), schema, AclMode::Create)
        .Require();
    }
  }
}

void SetOwner(Change& change, const Object& object, const Object& owner) {
  if (object.header.kind == Kind::Index) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
      ERR_MSG("cannot change owner of index \"", object.header.name, "\""),
      ERR_HINT("Change the ownership of the index's table instead."));
  }
  if (change.View().OwnerOf(object) == owner.header.oid) {
    return;
  }
  if (AsOwnedSequence(object)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("cannot change owner of sequence \"", object.header.name, "\""),
      ERR_DETAIL(LinkedToTable(change.View(), object)));
  }
  CheckNewOwner(change, object, owner);
  GiveTo(change, object, owner.header.oid);
}

void GiveTo(Change& change, const Object& object, Oid owner) {
  const auto before = object.header.owner;
  auto header = object.header;
  header.owner = owner;
  Reown(header, before, owner);
  change.Put(object, std::move(header));
  if (object.header.kind != Kind::Table) {
    return;
  }
  for (const auto* sequence : OwnedSequences(change, object)) {
    if (sequence->header.grants_given) {
      auto owned = sequence->header;
      Reown(owned, before, owner);
      change.Put(*sequence, std::move(owned));
    }
  }
}

Oid ConstraintNamed(const Domain& domain, std::string_view name) noexcept {
  if (domain.not_null && domain.not_null_name == name) {
    return domain.not_null_oid;
  }
  const auto it = absl::c_find_if(
    domain.checks, [&](const DomainCheck& check) { return check.name == name; });
  return it == domain.checks.end() ? 0 : it->oid;
}

void DropEmptyParts(Header& header) {
  std::erase_if(header.parts, [](const Part& part) {
    return part.comment.empty() && part.grants.empty();
  });
}

void SetComment(Change& change, const Object& object, Oid part,
                std::string comment) {
  auto header = object.header;
  (part == 0 ? header.comment : PartOf(header, part).comment) =
    std::move(comment);
  DropEmptyParts(header);
  change.Put(object, std::move(header));
}

}  // namespace sdb::catalog
