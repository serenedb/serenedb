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

#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <memory>
#include <utility>

#include "catalog/definition.h"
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
        ERR_MSG(NounOf(object), " ",
                Printer{view, view.PlaceOf(object)}.Signature(object), in));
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

std::vector<ObjectPtr> OwnedSequences(const Change& change,
                                      const Object& table) {
  std::vector<ObjectPtr> sequences;
  change.View().ForEachReference(
    table.header.oid, [&](const ReferenceKey& key) {
      if (key.kind != Kind::Sequence ||
          (!sequences.empty() &&
           sequences.back()->header.oid == key.object)) {
        return;
      }
      const auto& sequence = change.Find(key.object);
      if (sequence &&
          sequence->As<SequenceDefinition>().table == table.header.oid) {
        sequences.push_back(sequence);
      }
    });
  return sequences;
}

void Rename(Change& change, const Object& object, std::string new_name) {
  if (new_name == object.header.name) {
    RefuseOwnName(change.View(), object);
  }
  auto renamed = std::make_shared<Object>(object);
  renamed->header.name = std::move(new_name);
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
  if (IsSession(from) != IsSession(to) ||
      (IsSession(from) && view.Get(from).header.parent !=
                            schema.header.parent)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("cannot move objects into or out of temporary schemas"));
  }
  if (view.Get(from).header.parent != schema.header.parent) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("cannot move ", Describe(change.Names(), object),
              " into a schema of another database"));
  }
  std::vector<ObjectPtr> moving;
  if (object.header.kind == Kind::Table || object.header.kind == Kind::View) {
    view.ForEachReference(object.header.oid, [&](const ReferenceKey& key) {
      if (key.kind != Kind::Index) {
        return;
      }
      if (const auto& index = change.Find(key.object);
          index && index->header.parent == object.header.oid) {
        CheckNamesIn(change, *index, schema);
      }
    });
    moving = OwnedSequences(change, object);
  }
  moving.push_back(std::make_shared<Object>(object));
  for (const auto& moved : moving) {
    CheckNamesIn(change, *moved, schema);
  }
  for (const auto& moved : moving) {
    auto header = moved->header;
    header.parent = to;
    change.Put(*moved, std::move(header));
  }
}

void CheckNewOwner(const Change& change, const Object& object,
                   const Object& owner) {
  const auto& view = change.View();
  const auto& role = change.Role();
  if (object.header.kind == Kind::Server) {
    CheckServer(object, *view.Role(owner.header.oid, 0));
  }
  if (role.superuser) {
    return;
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
  for (const auto& sequence : OwnedSequences(change, object)) {
    if (sequence->header.grants_given) {
      auto owned = sequence->header;
      Reown(owned, before, owner);
      change.Put(*sequence, std::move(owned));
    }
  }
}

Part& PartOf(Header& header, Oid oid) {
  const auto it = absl::c_find_if(
    header.parts, [&](const Part& part) { return part.oid == oid; });
  return it == header.parts.end() ? header.parts.emplace_back(oid) : *it;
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
