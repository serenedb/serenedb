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

#include "pg/catalog/utils/lookup.h"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>
#include <fast_float/fast_float.h>

#include <iresearch/pg/types/mapping.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/static_strings.hpp>
#include <limits>
#include <system_error>
#include <utility>

#include "catalog/builtin.h"
#include "catalog/instance_directory.h"
#include "catalog/names.h"
#include "catalog/search_path.h"
#include "catalog/session.h"
#include "catalog/source.h"
#include "catalog/transaction.h"
#include "catalog/transactions.h"
#include "pg/catalog/engine/scan_function.h"
#include "pg/catalog/tables/tables.h"

using sdb::catalog::Kind;
using sdb::catalog::NameSet;
using sdb::catalog::NameView;
using sdb::catalog::Object;
using sdb::catalog::ObjectPtr;
using sdb::catalog::Oid;

namespace sdb::pg {

std::optional<catalog::CatalogView> DirectoryView(
  duckdb::ClientContext& context, Oid place) {
  const auto& object = context.View().Find(place);
  if (!object || object->header.kind != Kind::Server ||
      catalog::SourceKindOf(*object).make) {
    return std::nullopt;
  }
  const auto& version =
    context.Transaction().Directory(context, *object)->Version();
  return catalog::CatalogView{version, version, version};
}

const Object* FindRole(const catalog::CatalogView& view,
                       std::string_view name) {
  const auto& stored = catalog::FindRole(view.Stored(), name);
  return stored
           ? stored.get()
           : catalog::FindRole(catalog::Builtins::Get().Version(), name).get();
}

std::string_view RoleName(const catalog::CatalogView& view, uint64_t role) {
  if (!std::in_range<Oid>(role)) {
    return {};
  }
  const auto& object = view.Find(static_cast<Oid>(role));
  return object && object->header.kind == Kind::Role
           ? std::string_view{object->header.name}
           : std::string_view{};
}

duckdb::idx_t TablespaceOf(const catalog::DatabaseDefinition& database) {
  return database.tablespace != 0 ? database.tablespace : kPgDefaultTablespace;
}

const std::vector<OtherSession>& OtherSessions(const Session& session) {
  auto& others = session.other_sessions;
  if (!others) {
    others.emplace();
    auto& transactions = catalog::Transactions::Get();
    for (const auto& other : transactions.Sessions()) {
      if (other.objects) {
        others->push_back(
          {.number = other.number,
           .objects = other.objects->chain.Latest(transactions.SharedWalks())});
      }
    }
  }
  return *others;
}

const Object* FindOfOtherSession(const Session& session, uint64_t oid) {
  if (!std::in_range<Oid>(oid) || !catalog::IsSession(static_cast<Oid>(oid)) ||
      session.View().Session().Holding(static_cast<Oid>(oid))) {
    return nullptr;
  }
  for (const auto& other : OtherSessions(session)) {
    if (const auto& object = other.objects->Holding(static_cast<Oid>(oid))) {
      return object.get();
    }
  }
  return nullptr;
}

const Object* FindTemporarySchema(const Session& session,
                                  std::string_view name) {
  uint64_t number = 0;
  if (!absl::ConsumePrefix(&name, kTemporarySchemaPrefix) ||
      fast_float::from_chars(name.data(), name.data() + name.size(), number)
          .ec != std::errc{} ||
      name != absl::AlphaNum(number).Piece()) {
    return nullptr;
  }
  const auto schema_in = [](const catalog::CatalogVersion& objects) {
    return objects
      .Find(
        objects.Find(NameView{0, NameSet::Schemas, catalog::kTemporarySchema}))
      .get();
  };
  if (number == session.context->Session().Number()) {
    return schema_in(session.View().Session());
  }
  const auto& others = OtherSessions(session);
  const auto other = absl::c_find_if(
    others, [&](const OtherSession& each) { return each.number == number; });
  return other == others.end() ? nullptr : schema_in(*other->objects);
}

bool IsOtherTemporarySchema(const Session& session, uint64_t oid) {
  const auto* object = FindOfOtherSession(session, oid);
  return object && object->header.kind == Kind::Schema &&
         object->header.parent == 0;
}

bool IsListed(const Object& object) {
  static const auto* const kDocs = catalog::Builtins::Get().Find(
    NameSet::Schemas, irs::StaticStrings::kDocsSchema);
  const auto& header = object.header;
  return !kDocs || (header.oid != kDocs->header.oid &&
                    header.parent != kDocs->header.oid);
}

const Object* FindShown(const Session& session, uint64_t oid) {
  if (!std::in_range<Oid>(oid)) {
    return nullptr;
  }
  const auto& object = session.View().Find(static_cast<Oid>(oid));
  return object && session.Sees(*object) ? object.get() : nullptr;
}

const Object* FindShown(const Session& session, uint64_t oid, Kind kind) {
  const auto* object = FindShown(session, oid);
  return object && object->header.kind == kind ? object : nullptr;
}

const Object* FindShownOwner(const Session& session, uint64_t oid) {
  if (!std::in_range<Oid>(oid)) {
    return nullptr;
  }
  const auto& object = session.View().Holding(static_cast<Oid>(oid));
  return object && session.Sees(*object) ? object.get() : nullptr;
}

Relation FindRelation(const Session& session, uint64_t oid) {
  const auto* object = FindShownOwner(session, oid);
  if (!object) {
    return {};
  }
  if (object->header.oid != oid) {
    const auto* key = KeyOfIndex(*object, static_cast<Oid>(oid));
    return key ? Relation{.object = object, .key = key} : Relation{};
  }
  return catalog::IsRelation(object->header.kind) || IsComposite(*object)
           ? Relation{.object = object}
           : Relation{};
}

const Object* TablesOfColumns::Find(const catalog::CatalogView& view,
                                    uint64_t column) {
  if (!_tables) {
    _tables.emplace();
    const auto add = [&](const ObjectPtr& object) {
      if (const auto* table = object->If<catalog::TableDefinition>()) {
        for (const auto& known : table->columns) {
          _tables->emplace(known.oid, object.get());
        }
      }
    };
    view.Stored().ForEach(add);
    view.Session().ForEach(add);
  }
  const auto it = _tables->find(column);
  return it == _tables->end() ? nullptr : it->second;
}

const Object* FindTableOfColumn(const Session& session, uint64_t oid) {
  const auto* table = session.tables_of_columns.Find(session.View(), oid);
  return table && session.Sees(*table) ? table : nullptr;
}

const ObjectPtr& SystemTableOfRule(Oid rule) {
  const auto it = absl::c_find_if(
    kGeneratedTables,
    [&](const SystemSql* table) { return table->rule == rule; });
  return catalog::Builtins::Get().Version().Find(
    it == std::end(kGeneratedTables) ? 0 : static_cast<Oid>((*it)->oid));
}

const Object* FindViewOfRule(const Session& session, uint64_t oid) {
  if (oid == 0 || !std::in_range<Oid>(oid)) {
    return nullptr;
  }
  if (const auto* owner = FindShownOwner(session, oid)) {
    const auto* view = owner->If<catalog::ViewDefinition>();
    return view && view->rule == oid ? owner : nullptr;
  }
  return SystemTableOfRule(static_cast<Oid>(oid)).get();
}

const SystemTable* SystemTableOf(const Object& object) {
  const auto* definition = object.If<catalog::SystemTableDefinition>();
  return definition ? &TableOf(*definition) : nullptr;
}

const catalog::Constraint* KeyOfIndex(const Object& object, Oid index) {
  const auto* table = object.If<catalog::TableDefinition>();
  if (!table || index == 0) {
    return nullptr;
  }
  const auto it = absl::c_find_if(table->constraints,
                                  [&](const catalog::Constraint& constraint) {
                                    return constraint.index == index;
                                  });
  return it == table->constraints.end() ? nullptr : &*it;
}

Oid RowTypeOf(const Object& relation) {
  if (const auto* table = relation.If<catalog::TableDefinition>()) {
    return table->row_type;
  }
  if (const auto* view = relation.If<catalog::ViewDefinition>()) {
    return view->row_type;
  }
  const auto* system = SystemTableOf(relation);
  return system ? static_cast<Oid>(system->Sql().row_type) : 0;
}

Oid TypeOidOf(const Object& object) {
  return object.header.kind == Kind::Type ? object.header.oid
                                          : RowTypeOf(object);
}

Oid TypeOidOf(const catalog::Parameter& parameter) {
  return parameter.type ? irs::pg::CatalogTypeOid(*parameter.type)
                        : static_cast<Oid>(irs::pg::kUnknown);
}

Oid ArrayTypeOf(const Object& object) {
  if (const auto* type = object.If<catalog::TypeDefinition>()) {
    return type->array_type;
  }
  if (const auto* table = object.If<catalog::TableDefinition>()) {
    return table->array_type;
  }
  const auto* view = object.If<catalog::ViewDefinition>();
  return view ? view->array_type : 0;
}

OwnType FindOwnType(const Session& session, uint64_t oid) {
  if (oid < irs::pg::kMaxSystem) {
    return {};
  }
  const auto* object = FindShownOwner(session, oid);
  if (!object) {
    return {};
  }
  if (TypeOidOf(*object) == oid) {
    return {.object = object};
  }
  return ArrayTypeOf(*object) == oid ? OwnType{.object = object, .array = true}
                                     : OwnType{};
}

std::string ArrayTypeName(const catalog::CatalogVersion& version,
                          const Object& element) {
  const std::string_view name = element.header.name;
  const auto schema = version.SchemaOf(element);
  const auto find = [&](std::string_view text) {
    return version.Find(NameView{schema, NameSet::Types, text});
  };
  auto array = absl::StrCat("_", name);
  if (!name.starts_with('_') && find(array) == 0) {
    return array;
  }
  const auto stem = [](std::string_view text) {
    const auto first = text.find_first_not_of('_');
    return first == std::string_view::npos ? std::string_view{}
                                           : text.substr(first);
  };
  struct Member {
    Oid oid = 0;
    std::string_view name;
  };
  std::vector<Member> family;
  if (const auto oid = find(stem(name))) {
    family.emplace_back(oid, stem(name));
  }
  version.ForEachStartingWith(schema, NameSet::Types, "_", [&](Oid oid) {
    const auto& own = version.Find(oid);
    const std::string_view other =
      (own ? own : version.Find(version.ObjectOfPart(oid)))->header.name;
    if (stem(other) == stem(name)) {
      family.emplace_back(oid, other);
    }
  });
  absl::c_sort(family, [](const Member& left, const Member& right) {
    return left.oid < right.oid;
  });
  irs::containers::FlatHashSet<std::string> names;
  names.reserve(2 * family.size());
  for (const auto& member : family) {
    names.emplace(member.name);
  }
  for (const auto& member : family) {
    auto candidate = absl::StrCat("_", member.name);
    while (names.contains(candidate)) {
      candidate.insert(0, "_");
    }
    names.insert(candidate);
    if (member.oid == TypeOidOf(element)) {
      return candidate;
    }
  }
  return array;
}

SystemText ArrayTypeNames::Of(const catalog::CatalogVersion& version,
                              const Object& element) {
  const auto schema = version.SchemaOf(element);
  if (schema != _schema || &version != _version) {
    _schema = schema;
    _version = &version;
    _unprefixed = true;
    version.ForEachStartingWith(schema, NameSet::Types, "_",
                                [&](Oid) { _unprefixed = false; });
  }
  const std::string_view name = element.header.name;
  if (_unprefixed) {
    return SystemConcatText{{"_", name}};
  }
  return ArrayTypeName(version, element);
}

catalog::ProgressValue ProgressOf(duckdb::ClientContext& context,
                                  const Object& object) {
  return object.running ? context.Transaction().ProgressOf(object)
                        : catalog::ProgressValue{};
}

std::vector<ReplicationOrigin> ReplicationOrigins(
  duckdb::ClientContext& context) {
  std::vector<ReplicationOrigin> origins;
  const auto& stored = context.View().Stored();
  const auto position = [&](const Object& object) {
    return ProgressOf(context, object).position;
  };
  stored.ForEachIn(
    0, NameSet::Places, [&](std::string_view, const ObjectPtr& place) {
      stored.ForEachIn(place->header.oid, NameSet::Subscriptions,
                       [&](std::string_view, const ObjectPtr& subscription) {
                         const auto oid = subscription->header.oid;
                         origins.emplace_back(oid, absl::StrCat("pg_", oid),
                                              position(*subscription));
                       });
    });
  stored.ForEachIn(0, NameSet::Origins,
                   [&](std::string_view name, const ObjectPtr& origin) {
                     origins.emplace_back(origin->header.oid, std::string{name},
                                          position(*origin));
                   });
  return origins;
}

}  // namespace sdb::pg
