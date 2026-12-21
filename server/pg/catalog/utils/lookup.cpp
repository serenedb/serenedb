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

#include <iresearch/catalog/catalog.hpp>
#include <iresearch/catalog/catalog_entry/schema_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/table_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/type_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/view_catalog_entry.hpp>
#include <iresearch/catalog/entry_lookup_info.hpp>
#include <iresearch/catalog/permissions.hpp>
#include <iresearch/main/attached_database.hpp>
#include <iresearch/main/client_data.hpp>
#include <iresearch/main/database_manager.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/static_strings.hpp>
#include <vector>

#include "catalog/catalog.h"
#include "catalog/cluster.h"
#include "catalog/entry/subscription.h"
#include "pg/catalog/builtin/builtin.h"
#include "pg/catalog/engine/registry.h"
#include "pg/catalog/engine/system_table.h"
#include "pg/catalog/utils/columns.h"

using irs::pg::kInvalidOid;

namespace sdb::pg {

bool Shown(const Session& session, duckdb::CatalogEntry& entry) {
  if (!session.context) {
    return true;
  }
  const duckdb::CatalogEntryRetriever retriever{*session.context, session.role};
  const auto schema = entry.ParentSchemaOid();
  if (!schema || entry.type == duckdb::CatalogType::SCHEMA_ENTRY) {
    return retriever.Shows(entry);
  }
  const auto [view, added] = session.schema_views.try_emplace(schema);
  if (added) {
    view->second = retriever.View(entry.ParentSchema(*session.context));
  }
  return retriever.Shows(entry, view->second);
}

bool Shown(const Session& session, const duckdb::MacroCatalogEntry& macro,
           const duckdb::MacroFunction& overload) {
  return !session.context ||
         duckdb::CatalogEntryRetriever{*session.context, session.role}
           .ShowsOverload(macro, overload);
}

duckdb::optional_ptr<duckdb::CatalogEntry> InternalEntryByOid(
  const Session& session, uint64_t oid) {
  if (!session.database || oid == kInvalidOid) {
    return nullptr;
  }
  auto entry = session.database->LookupOid(*session.transaction, oid);
  if (!entry || entry->internal) {
    return nullptr;
  }
  return entry;
}

duckdb::optional_ptr<duckdb::CatalogEntry> EntryByOid(const Session& session,
                                                      uint64_t oid) {
  auto entry = InternalEntryByOid(session, oid);
  return entry && Shown(session, *entry) ? entry : nullptr;
}

duckdb::optional_ptr<duckdb::CatalogEntry> TemporaryEntryByOid(
  const Session& session, uint64_t oid) {
  if (!session.context || oid == kInvalidOid) {
    return nullptr;
  }
  auto& temporary = duckdb::ClientData::Get(*session.context)
                      .temporary_objects->GetCatalog()
                      .Cast<catalog::BaseCatalog>();
  auto entry =
    temporary.LookupOid(temporary.GetCatalogTransaction(*session.context), oid);
  return entry && !entry->internal && Shown(session, *entry) ? entry : nullptr;
}

duckdb::optional_ptr<duckdb::SchemaCatalogEntry> SchemaByOid(
  const Session& session, uint64_t oid) {
  if (!session.database) {
    return nullptr;
  }
  auto entry = session.database->LookupOid(*session.transaction, oid);
  if (!entry || entry->type != duckdb::CatalogType::SCHEMA_ENTRY ||
      !Shown(session, *entry)) {
    return nullptr;
  }
  return entry->Cast<duckdb::SchemaCatalogEntry>();
}

namespace {

duckdb::optional_ptr<duckdb::CatalogEntry> OwnerByOid(const Session& session,
                                                      uint64_t oid) {
  if (!session.database || oid == kInvalidOid) {
    return nullptr;
  }
  auto owner = session.database->LookupOwner(*session.transaction, oid);
  return owner && !owner->internal ? owner : nullptr;
}

}  // namespace

duckdb::optional_ptr<duckdb::CatalogEntry> ShownOwner(const Session& session,
                                                      uint64_t oid) {
  auto owner = OwnerByOid(session, oid);
  return owner && Shown(session, *owner) ? owner : nullptr;
}

duckdb::optional_ptr<duckdb::TableCatalogEntry> OwnerTable(
  const Session& session, uint64_t oid) {
  auto owner = ShownOwner(session, oid);
  if (!owner || owner->type != duckdb::CatalogType::TABLE_ENTRY) {
    return nullptr;
  }
  return owner->Cast<duckdb::TableCatalogEntry>();
}

duckdb::optional_ptr<duckdb::PropertyGraphCatalogEntry> OwnerGraph(
  const Session& session, uint64_t oid) {
  auto owner = OwnerByOid(session, oid);
  if (!owner || owner->type != duckdb::CatalogType::PROPERTY_GRAPH_ENTRY ||
      !Shown(session, *owner)) {
    return nullptr;
  }
  return owner->Cast<duckdb::PropertyGraphCatalogEntry>();
}

uint64_t RowTypeOid(const duckdb::CatalogEntry& relation) {
  switch (relation.type) {
    case duckdb::CatalogType::TABLE_ENTRY:
      return relation.Cast<duckdb::TableCatalogEntry>().row_type_oid;
    case duckdb::CatalogType::VIEW_ENTRY:
      return relation.Cast<duckdb::ViewCatalogEntry>().row_type_oid;
    default:
      return kInvalidOid;
  }
}

uint64_t RuleRelation(const Session& session, uint64_t rule) {
  if (const auto relation = SystemRuleRelation(rule)) {
    return relation;
  }
  auto owner = OwnerByOid(session, rule);
  return owner && owner->type == duckdb::CatalogType::VIEW_ENTRY &&
             owner->Cast<duckdb::ViewCatalogEntry>().rule_oid == rule &&
             Shown(session, *owner)
           ? owner->oid
           : kInvalidOid;
}

duckdb::optional_ptr<duckdb::CatalogEntry> FindDatabase(
  duckdb::ClientContext& context, std::string_view name) {
  auto& cluster = catalog::ClusterOf(context);
  return cluster.Set(duckdb::CatalogType::DATABASE_ENTRY)
    .Get(cluster.GetCatalogTransaction(context), duckdb::Identifier{name});
}

duckdb::optional_ptr<duckdb::CatalogEntry> FindDatabaseById(
  duckdb::ClientContext& context, duckdb::idx_t id) {
  auto& cluster = catalog::ClusterOf(context);
  const auto entry =
    cluster.LookupOid(cluster.GetCatalogTransaction(context), id);
  if (!entry || entry->type != duckdb::CatalogType::DATABASE_ENTRY) {
    return nullptr;
  }
  return entry;
}

std::vector<std::reference_wrapper<duckdb::CatalogEntry>> Databases(
  duckdb::ClientContext& context) {
  auto& cluster = catalog::ClusterOf(context);
  std::vector<std::reference_wrapper<duckdb::CatalogEntry>> databases;
  cluster.Set(duckdb::CatalogType::DATABASE_ENTRY)
    .Scan(cluster.GetCatalogTransaction(context),
          [&](duckdb::CatalogEntry& entry) { databases.emplace_back(entry); });
  return databases;
}

namespace {

std::optional<Relation> FindRelation(
  const Session& session, uint64_t oid,
  duckdb::optional_ptr<duckdb::CatalogEntry> entry) {
  if (entry) {
    if (duckdb::ObjectKindOf(entry->type).pg_class != kPgClassTable &&
        (entry->type != duckdb::CatalogType::TYPE_ENTRY ||
         !duckdb::StructType::IsStruct(
           entry->Cast<duckdb::TypeCatalogEntry>().user_type))) {
      return std::nullopt;
    }
    return Relation{entry, nullptr, nullptr, nullptr};
  }
  if (const auto* system = FindSystemTable(oid)) {
    return Relation{nullptr, nullptr, system, nullptr};
  }
  if (const auto* view = FindSystemView(oid)) {
    return Relation{nullptr, nullptr, nullptr, view};
  }
  if (const auto key = FindKeyIndex(session, oid); key.table) {
    return Relation{key.table, key.constraint, nullptr, nullptr};
  }
  if (const auto entry = TemporaryEntryByOid(session, oid);
      entry && duckdb::ObjectKindOf(entry->type).pg_class == kPgClassTable) {
    return Relation{entry, nullptr, nullptr, nullptr};
  }
  return std::nullopt;
}

}  // namespace

std::optional<Relation> FindRelation(const Session& session, uint64_t oid) {
  return FindRelation(session, oid, EntryByOid(session, oid));
}

std::optional<Relation> RowTypeOwner(const Session& session, uint64_t oid) {
  auto owner = OwnerByOid(session, oid);
  if (!owner || RowTypeOid(*owner) != oid || !Shown(session, *owner)) {
    return std::nullopt;
  }
  return Relation{owner, nullptr, nullptr, nullptr};
}

ObjectName NameOf(duckdb::CatalogTransaction transaction,
                  const Relation& relation) {
  if (relation.key) {
    return {
      .schema =
        relation.entry->ParentSchema(transaction).name.GetIdentifierName(),
      .name = relation.key->constraint_name};
  }
  if (IsTemporary(relation)) {
    return {.schema = irs::StaticStrings::kPgTempSchema,
            .name = relation.entry->name.GetIdentifierName()};
  }
  if (relation.entry) {
    return NameOf(transaction, *relation.entry);
  }
  if (relation.system) {
    return {.schema = relation.system->Sql().schema,
            .name = relation.system->Sql().name};
  }
  return {.schema = relation.view->schema, .name = relation.view->name};
}

const duckdb::ColumnList* TableColumns(const Relation& relation) {
  if (relation.system) {
    return &relation.system->Columns();
  }
  if (relation.key || !relation.entry ||
      relation.entry->type != duckdb::CatalogType::TABLE_ENTRY) {
    return nullptr;
  }
  return &relation.entry->Cast<duckdb::TableCatalogEntry>().GetColumns();
}

std::optional<RelationAccess> RelationByOid(const Session& session,
                                            uint64_t oid) {
  return RelationByOid(session, oid, EntryByOid(session, oid));
}

std::optional<RelationAccess> RelationByOid(
  const Session& session, uint64_t oid,
  duckdb::optional_ptr<duckdb::CatalogEntry> entry) {
  auto relation = FindRelation(session, oid, entry);
  if (!relation) {
    return std::nullopt;
  }
  if (relation->system) {
    return RelationAccess{
      {*relation}, &SystemPermissions(relation->system->SuperuserOnly())};
  }
  if (relation->view) {
    auto schema =
      session.database
        ? session.database->GetSchema(
            *session.transaction, duckdb::Identifier{relation->view->schema},
            duckdb::OnEntryNotFound::RETURN_NULL)
        : nullptr;
    const auto entry = schema
                         ? FindMember(*session.transaction, *schema,
                                      duckdb::CatalogType::VIEW_ENTRY,
                                      duckdb::Identifier{relation->view->name})
                         : nullptr;
    if (!entry) {
      return std::nullopt;
    }
    relation->entry = entry;
    return RelationAccess{{*relation}, &duckdb::PermissionsOf(*entry)};
  }
  return RelationAccess{{*relation}, &duckdb::PermissionsOf(*relation->entry)};
}

std::string ArrayTypeName(duckdb::CatalogTransaction transaction,
                          const duckdb::CatalogEntry& element) {
  using enum duckdb::CatalogType;
  const auto& name = element.name.GetIdentifierName();
  auto& schema = element.ParentSchema(transaction);
  auto array = absl::StrCat("_", name);
  const auto taken = [&](std::string_view candidate) {
    return absl::c_any_of(std::array{TYPE_ENTRY, TABLE_ENTRY}, [&](auto type) {
      return static_cast<bool>(schema.LookupEntry(
        transaction,
        duckdb::EntryLookupInfo{type, duckdb::Identifier{candidate}}));
    });
  };
  if (!name.starts_with('_') && !taken(array)) {
    return array;
  }
  const auto stem = [](std::string_view text) {
    const auto first = text.find_first_not_of('_');
    return first == std::string_view::npos ? std::string_view{}
                                           : text.substr(first);
  };
  std::vector<std::pair<duckdb::idx_t, std::string_view>> family;
  for (const auto type : {TYPE_ENTRY, TABLE_ENTRY}) {
    schema.Scan(transaction, type, [&](duckdb::CatalogEntry& entry) {
      if (!entry.internal &&
          stem(entry.name.GetIdentifierName()) == stem(name)) {
        family.emplace_back(entry.oid, entry.name.GetIdentifierName());
      }
    });
  }
  absl::c_sort(family);
  irs::containers::FlatHashSet<std::string> names;
  for (const auto& member : family) {
    names.emplace(member.second);
  }
  for (const auto& [oid, member] : family) {
    auto candidate = absl::StrCat("_", member);
    while (names.contains(candidate)) {
      candidate.insert(0, "_");
    }
    names.insert(candidate);
    if (oid == element.oid) {
      return candidate;
    }
  }
  return array;
}

SystemText ArrayTypeNames::Of(const duckdb::CatalogEntry& element) {
  if (element.ParentSchemaOid() != _schema) {
    static const SystemPrefix kUnderscored{
      .lower = duckdb::Identifier{std::string_view{"_"}},
      .upper = duckdb::Identifier{std::string_view{"_\xff", 2}}};
    auto& schema = element.ParentSchema(_scan.Transaction());
    _schema = element.ParentSchemaOid();
    _unprefixed = absl::c_none_of(
      std::array{duckdb::CatalogType::TYPE_ENTRY,
                 duckdb::CatalogType::TABLE_ENTRY},
      [&](duckdb::CatalogType type) {
        return !_scan.MemberSet(schema, type, &kUnderscored).entries.empty();
      });
  }
  const auto& name = element.name.GetIdentifierName();
  if (!name.starts_with('_') && _unprefixed) {
    return SystemConcatText{{"_", name}};
  }
  return ArrayTypeName(_scan.Transaction(), element);
}

std::optional<ObjectName> TypeObject(const Session& session, uint64_t oid) {
  if (oid < irs::pg::kMaxSystem) {
    if (const auto* builtin = FindBuiltinType(oid)) {
      return ObjectName{
        FindSystemObject(irs::pg::kSystemNamespaces, builtin->nsp)->name,
        builtin->name};
    }
  }
  if (auto entry = EntryByOid(session, oid);
      entry && entry->type == duckdb::CatalogType::TYPE_ENTRY) {
    return NameOf(*session.transaction, *entry);
  }
  if (const auto relation = RowTypeOwner(session, oid)) {
    return NameOf(*session.transaction, *relation);
  }
  return std::nullopt;
}

duckdb::optional_ptr<duckdb::CatalogEntry> ArrayElementEntry(
  const Session& session, uint64_t oid) {
  const auto element = irs::pg::TypeElementOid(oid);
  if (const auto entry = EntryByOid(session, element);
      entry && entry->type == duckdb::CatalogType::TYPE_ENTRY) {
    return entry;
  }
  const auto relation = RowTypeOwner(session, element);
  return relation ? relation->entry : nullptr;
}

uint64_t ArrayElementOid(const Session& session, uint64_t oid) {
  const auto element = irs::pg::TypeElementOid(oid);
  if (const auto entry = InternalEntryByOid(session, element);
      entry && entry->type == duckdb::CatalogType::TYPE_ENTRY) {
    return element;
  }
  const auto owner = OwnerByOid(session, element);
  return owner && RowTypeOid(*owner) == element ? element : kInvalidOid;
}

std::vector<ReplicationOrigin> ReplicationOrigins(
  duckdb::ClientContext& context) {
  std::vector<ReplicationOrigin> origins;
  for (const auto& database :
       catalog::SereneDBDatabases(duckdb::DatabaseManager::Get(context))) {
    auto& catalog = database->GetCatalog().Cast<catalog::SereneDBCatalog>();
    catalog.Subscriptions().Scan(
      catalog.GetCatalogTransaction(context), [&](duckdb::CatalogEntry& entry) {
        origins.emplace_back(
          entry.oid, absl::StrCat("pg_", entry.oid),
          entry.Cast<catalog::SubscriptionCatalogEntry>().RemoteLsn());
      });
  }
  auto& cluster = catalog::ClusterOf(context);
  cluster.Set(duckdb::CatalogType::REPLICATION_ORIGIN_ENTRY)
    .Scan(cluster.GetCatalogTransaction(context),
          [&](duckdb::CatalogEntry& entry) {
            origins.emplace_back(
              entry.oid, entry.name.GetIdentifierName(),
              entry.Cast<catalog::ReplicationLsnEntry>().RemoteLsn());
          });
  return origins;
}

catalog::CatalogKey FindKeyIndex(const Session& session, uint64_t oid) {
  if (auto table = OwnerTable(session, oid)) {
    for (const auto& key : KeyIndexes(*table)) {
      if (key.index_oid == oid) {
        return {.table = table.get(), .constraint = &key};
      }
    }
  }
  return {};
}

catalog::CatalogKey FindKeyIndex(duckdb::ClientContext& context,
                                 duckdb::SchemaCatalogEntry& schema,
                                 std::string_view name) {
  catalog::CatalogKey found;
  const auto match = [&](duckdb::CatalogEntry& entry) {
    if (found.table || entry.type != duckdb::CatalogType::TABLE_ENTRY) {
      return;
    }
    auto& table = entry.Cast<duckdb::TableCatalogEntry>();
    for (const auto& key : KeyIndexes(table)) {
      if (key.constraint_name == name) {
        found = {.table = &table, .constraint = &key};
        return;
      }
    }
  };
  const auto transaction =
    schema.ParentCatalog().GetCatalogTransaction(context);
  for (auto end = name.rfind('_'); end != 0 && end != std::string_view::npos;
       end = name.rfind('_', end - 1)) {
    if (auto entry =
          FindMember(transaction, schema, duckdb::CatalogType::TABLE_ENTRY,
                     duckdb::Identifier{name.substr(0, end)})) {
      match(*entry);
      if (found.table) {
        return found;
      }
    }
  }
  auto& catalog = schema.ParentCatalog();
  const auto snapshot =
    catalog::IsSereneDB(catalog)
      ? catalog.Cast<catalog::SereneDBCatalog>().Snapshots().Get(
          context,
          schema.Cast<catalog::Schema>().Set(duckdb::CatalogType::TABLE_ENTRY))
      : nullptr;
  if (!snapshot) {
    schema.Scan(context, duckdb::CatalogType::TABLE_ENTRY, match);
    return found;
  }
  const auto& keys = snapshot->keys.Get([&](auto& keys) {
    for (auto* entry : snapshot->entries) {
      if (entry->type != duckdb::CatalogType::TABLE_ENTRY) {
        continue;
      }
      auto& table = entry->Cast<duckdb::TableCatalogEntry>();
      for (const auto& key : KeyIndexes(table)) {
        keys.try_emplace(key.constraint_name, &table, &key);
      }
    }
  });
  if (const auto it = keys.find(name); it != keys.end()) {
    found = it->second;
  }
  return found;
}

}  // namespace sdb::pg
