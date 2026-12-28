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

#include "server/catalog/system/lookup.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>
#include <fast_float/fast_float.h>

#include <limits>
#include <system_error>
#include <utility>

#include "server/catalog/builtin.hpp"
#include "server/catalog/instance_directory.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/search_path.hpp"
#include "server/catalog/session.hpp"
#include "server/catalog/static_strings.hpp"
#include "server/catalog/system/array_table.hpp"
#include "server/catalog/system/scan_function.hpp"
#include "server/catalog/transaction.hpp"
#include "server/catalog/transactions.hpp"
#include "server/catalog/types/mapping.hpp"
#include "server/remote/source.hpp"
#include "server/session/connection_context.hpp"

using sdb::catalog::Kind;
using sdb::catalog::NameSet;
using sdb::catalog::NameView;
using sdb::catalog::Object;
using sdb::catalog::ObjectPtr;
using sdb::catalog::Oid;

namespace sdb::pg {

std::optional<catalog::CatalogView> DirectoryView(
  duckdb::ClientContext& context, Oid place) {
  const auto& object = ConnectionContext::Get(context).View().Find(place);
  if (!object || object->header.kind != Kind::Server ||
      catalog::SourceKindOf(*object).make) {
    return std::nullopt;
  }
  const auto& version = ConnectionContext::Get(context)
                          .Transaction()
                          .Directory(context, *object)
                          ->Version();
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
  if (number == ConnectionContext::Get(*session.context).Session().Number()) {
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

const Object* FindTableOfColumn(const Session& session, uint64_t oid) {
  const auto& relation = session.View().HoldingColumn(static_cast<Oid>(oid));
  return relation && relation->header.kind == Kind::Table &&
             session.Sees(*relation)
           ? relation.get()
           : nullptr;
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

Oid TypeOidOf(const Object& object) {
  const auto* system = SystemTableOf(object);
  return system ? static_cast<Oid>(system->Sql().row_type)
                : catalog::OwnTypesOf(object).type;
}

Oid ArrayTypeOf(const Object& object) {
  return catalog::OwnTypesOf(object).array;
}

Oid ParameterTypeOid(const catalog::Parameter& parameter) {
  return parameter.type ? irs::pg::CatalogTypeOid(*parameter.type)
                        : static_cast<Oid>(irs::pg::kUnknown);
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

SystemText ArrayTypeNames::Of(const catalog::CatalogVersion& version,
                              const Object& element) {
  const auto schema = version.SchemaOf(element);
  if (schema != _schema || &version != _version) {
    _schema = schema;
    _version = &version;
    _known.clear();
    _unprefixed = true;
    version.ForEachStartingWith(schema, NameSet::Types, "_",
                                [&](Oid) { _unprefixed = false; });
  }
  const std::string_view name = element.header.name;
  if (_unprefixed) {
    return SystemConcatText{{"_", name}};
  }
  return catalog::ArrayTypeName(version, element, _known);
}

catalog::ProgressValue ProgressOf(duckdb::ClientContext& context,
                                  const Object& object) {
  return object.running
           ? ConnectionContext::Get(context).Transaction().ProgressOf(object)
           : catalog::ProgressValue{};
}

std::vector<ReplicationOrigin> ReplicationOrigins(
  duckdb::ClientContext& context) {
  std::vector<ReplicationOrigin> origins;
  const auto& stored = ConnectionContext::Get(context).View().Stored();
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
