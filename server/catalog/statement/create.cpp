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
#include "connector/table_columns.h"

namespace sdb::catalog {
namespace {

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

void DropFormerParts(Change& change, const ObjectPtr& old,
                     const TableDefinition& after) {
  const auto& view = change.View();
  const auto& before = old->As<TableDefinition>();
  std::vector<Dropped> targets;
  for (const auto& column : before.columns) {
    if (!connector::ColumnOf(after, column.oid)) {
      targets.emplace_back(old, column.oid);
    }
  }
  for (const auto& constraint : before.constraints) {
    targets.emplace_back(old, constraint.oid);
  }
  view.ForEachReference(old->header.oid, [&](const ReferenceKey& key) {
    const auto& user = view.Find(key.object);
    const auto* sequence = user->If<SequenceDefinition>();
    if ((key.kind == Kind::Index || key.kind == Kind::Trigger ||
         (sequence && sequence->table == old->header.oid)) &&
        (sequence || user->header.parent == old->header.oid)) {
      targets.emplace_back(user);
    }
  });
  DropReplaced(change, *old, targets);
}

ObjectPtr ReplaceTable(Change& change, const ObjectPtr& old,
                       const NewObject& created) {
  const auto& definition =
    static_cast<const TableDefinition&>(*created.definition);
  RefuseUsedRowType(change, *old);
  DropFormerParts(change, old, definition);
  auto table = std::make_shared<Object>(old->header, created.definition);
  table->header.comment.clear();
  std::erase_if(table->header.parts, [&](const Part& part) {
    return part.grants.empty() || !connector::ColumnOf(definition, part.oid);
  });
  for (auto& part : table->header.parts) {
    part.comment.clear();
  }
  change.BindUsersAgain(
    *old, absl::StrCat("cannot replace ", Describe(change.Names(), *old)));
  return table;
}

ObjectPtr NewVersion(const Object& old, const NewObject& created) {
  auto object = std::make_shared<Object>(old);
  object->definition = created.definition;
  return object;
}

ObjectPtr InPlaceOf(Change& change, const ObjectPtr& old,
                    const NewObject& created) {
  const Dropped target{old};
  DropReplaced(change, *old, {&target, 1});
  auto object = std::make_shared<Object>(created.header, created.definition);
  if (created.header.kind != Kind::Schema) {
    if (object->header.owner != 0) {
      object->header.owner = change.View().OwnerOf(*old);
    }
    object->header.grants = old->header.grants;
    object->header.grants_given = old->header.grants_given;
  }
  return object;
}

Oid HolderOf(const Change& change, const Object& created) {
  const auto& view = change.View();
  const auto names = NamesOf(created, view.SchemaOf(created));
  return view.VersionOf(created.header.oid).Find(names.front().key);
}

ObjectPtr Replacement(Change& change, const ObjectPtr& old,
                      const NewObject& created) {
  switch (created.header.kind) {
    case Kind::Table:
      return ReplaceTable(change, old, created);
    case Kind::View:
      CheckView(change.Names(), old->As<ViewDefinition>(),
                static_cast<const ViewDefinition&>(*created.definition));
      return NewVersion(*old, created);
    case Kind::Function:
      CheckFunction(change, *old,
                    static_cast<const FunctionDefinition&>(*created.definition));
      return NewVersion(*old, created);
    case Kind::Secret:
    case Kind::Server:
      return NewVersion(*old, created);
    default:
      return InPlaceOf(change, old, created);
  }
}

}  // namespace

ObjectPtr NameHolder(const Change& change, const Object& created) {
  return change.View().Holding(HolderOf(change, created));
}

ObjectPtr ReplacedBy(const Change& change, const Object& created) {
  const auto oid = HolderOf(change, created);
  auto old = change.View().Holding(oid);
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

ObjectPtr Create(Change& change, const NewObject& created) {
  auto object = std::make_shared<Object>(created.header, created.definition);
  MakeTemporarySchema(change, object->header.parent);
  ObjectPtr put = std::move(object);
  switch (created.on_conflict) {
    case duckdb::OnCreateConflict::IGNORE_ON_CONFLICT:
      if (const auto holder = NameHolder(change, *put)) {
        change.Notice(AlreadyExists(*holder, created.header.name));
        return nullptr;
      }
      break;
    case duckdb::OnCreateConflict::REPLACE_ON_CONFLICT:
      if (const auto old = ReplacedBy(change, *put)) {
        put = Replacement(change, old, created);
      }
      break;
    case duckdb::OnCreateConflict::ERROR_ON_CONFLICT:
      break;
  }
  change.PutNamed(put);
  for (const auto& together : created.together) {
    auto other = std::make_shared<Object>(*together);
    MakeTemporarySchema(change, other->header.parent);
    change.PutNamed(std::move(other));
  }
  if (!created.notice.empty()) {
    change.Notice(created.notice);
  }
  return put;
}

void MakeTemporarySchema(Change& change, Oid& schema) {
  if (!IsSession(schema) || change.Find(schema)) {
    return;
  }
  if (const auto existing = change.After().TemporarySchema()) {
    schema = existing;
    return;
  }
  change.Put(std::make_shared<const Object>(Object{
    .header = {.oid = schema,
               .owner = change.Role().role,
               .kind = Kind::Schema,
               .name = std::string{kTemporarySchema}},
    .definition = std::make_shared<const SchemaDefinition>(),
  }));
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
  if (kind == Kind::Index || kind == Kind::Trigger) {
    header.owner = 0;
    return header;
  }
  if (auto grants =
        DefaultGrants(change.View(), kind, header.owner, parent)) {
    header.grants = *std::move(grants);
    header.grants_given = true;
  }
  return header;
}

}  // namespace sdb::catalog
